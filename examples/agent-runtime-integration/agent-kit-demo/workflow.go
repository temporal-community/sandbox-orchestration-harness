// Package agentkit runs caller-supplied native skills in harness-owned local compute.
package agentkit

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"time"

	nativesupport "github.com/temporal-community/sandbox-orchestration-harness/examples/native-runtime-support"
	sandbox "github.com/temporal-community/sandbox-orchestration-harness/sdk"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// TaskQueue routes compute ownership and artifact collection to the outside Worker.
const TaskQueue = "agent-kit-go"

// JobRequest contains caller-selected nonsecret native options and output paths.
type JobRequest struct {
	Skill          string   `json:"skill"`
	Prompts        []string `json:"prompts"`
	Model          string   `json:"model"`
	Tools          []string `json:"tools"`
	AllowedTools   []string `json:"allowed_tools"`
	MaxTurns       int      `json:"max_turns"`
	TimeoutSeconds int      `json:"timeout_seconds"`
	Artifacts      []string `json:"artifacts"`
}

// WorkflowInput supplies an admitted prepared directory and its native request.
type WorkflowInput struct {
	Config  map[string]string `json:"config"`
	Request JobRequest        `json:"request"`
}

// Artifact identifies one bounded declared output.
type Artifact = nativesupport.Artifact

// Report binds native completion and actual files to the admitted job and inputs.
type Report struct {
	JobID            string     `json:"job_id"`
	InputSHA256      string     `json:"input_sha256"`
	JobPackageSHA256 string     `json:"job_package_sha256"`
	SessionID        string     `json:"session_id"`
	Result           string     `json:"result"`
	Artifacts        []Artifact `json:"artifacts"`
}

type runtimeBinding = nativesupport.JobBinding

// ArtifactInput selects only declared files in the prepared job workspace.
type ArtifactInput struct {
	JobRoot string   `json:"job_root"`
	Paths   []string `json:"paths"`
}

// ValidatePrepared binds caller options to the immutable package before allocation.
func ValidatePrepared(ctx context.Context, input WorkflowInput) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	encoded, err := json.Marshal(input)
	if err != nil || len(encoded) > 512*1024 {
		return fmt.Errorf("control input exceeds the inline JSON bound")
	}
	file, err := os.Open(filepath.Join(input.Config["job_root"], "package", "manifest.json"))
	if err != nil {
		return err
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, 512*1024+1))
	if err != nil || len(raw) > 512*1024 {
		return fmt.Errorf("caller manifest exceeds its bound")
	}
	digest := sha256.Sum256(raw)
	if hex.EncodeToString(digest[:]) != input.Config["job_package"] {
		return fmt.Errorf("caller manifest identity differs")
	}
	var manifest struct {
		Request JobRequest `json:"request"`
	}
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return err
	}
	if !reflect.DeepEqual(manifest.Request, input.Request) {
		return fmt.Errorf("caller options differ from the admitted package")
	}
	return nil
}

// CollectArtifacts validates bounded declared outputs through shared support.
func CollectArtifacts(ctx context.Context, input ArtifactInput) ([]Artifact, error) {
	return nativesupport.CollectArtifacts(ctx, filepath.Join(input.JobRoot, "workspace", "project"), input.Paths)
}

// observe bounds Workflow observation without claiming to override harness timeouts.
func observe(ctx workflow.Context, limit time.Duration, operation func(workflow.Context) (string, error)) (string, error) {
	opCtx, cancel := workflow.WithCancel(ctx)
	defer cancel()
	future, set := workflow.NewFuture(ctx)
	workflow.Go(opCtx, func(run workflow.Context) { value, err := operation(run); set.Set(value, err) })
	timerCtx, stopTimer := workflow.WithCancel(ctx)
	defer stopTimer()
	timer := workflow.NewTimer(timerCtx, limit)
	var result string
	var err error
	selector := workflow.NewSelector(ctx)
	selector.AddFuture(future, func(f workflow.Future) { err = f.Get(ctx, &result) })
	selector.AddFuture(timer, func(workflow.Future) { err = fmt.Errorf("operation observation expired; outcome remains unknown") })
	selector.Select(ctx)
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	return result, err
}

func command(ctx workflow.Context, owned sandbox.OwnedSandbox, text string) (string, error) {
	return observe(ctx, 90*time.Second, func(run workflow.Context) (string, error) {
		result, err := owned.ExecuteCommand(run, text)
		if err != nil {
			return "", err
		}
		if result.ExitCode != 0 {
			return "", fmt.Errorf("guest command exited %d: %s", result.ExitCode, result.Stderr)
		}
		return result.Stdout, nil
	})
}

// stopNative requires a matching stopped observation independently of deletion.
func stopNative(ctx workflow.Context, owned sandbox.OwnedSandbox, binding runtimeBinding) error {
	beforeText, beforeErr := command(ctx, owned, ControlCommand(nativesupport.ControlRequest{Operation: nativesupport.Status}))
	afterText, stopErr := command(ctx, owned, ControlCommand(nativesupport.ControlRequest{Operation: nativesupport.StopAndObserve}))
	_, proofErr := nativesupport.VerifyStop(binding, beforeText, afterText)
	if beforeErr != nil || stopErr != nil || proofErr != nil {
		return fmt.Errorf("process stop acknowledgement failed: before=%v stop=%v proof=%v", beforeErr, stopErr, proofErr)
	}
	return nil
}

// RunSkill owns compute through native completion, checked collection and cleanup.
func RunSkill(ctx workflow.Context, input WorkflowInput) (report Report, resultErr error) {
	if input.Request.TimeoutSeconds < 1 || input.Request.TimeoutSeconds > 7200 || len(input.Request.Artifacts) == 0 {
		return report, fmt.Errorf("invalid job budget or missing declared artifacts")
	}
	validation := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 15 * time.Second, RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 1}})
	if err := workflow.ExecuteActivity(validation, ValidatePrepared, input).Get(ctx, nil); err != nil {
		return report, err
	}
	ownerContext, release := workflow.NewDisconnectedContext(ctx)
	defer release()
	owned, err := sandbox.NewSandbox(ownerContext, sandbox.Provider{Type: providerType, Config: input.Config}, sandbox.WithIdleTimeout(sandbox.NoIdleTimeout))
	if err != nil {
		return report, err
	}
	var binding runtimeBinding
	defer func() {
		cleanup, cancel := workflow.NewDisconnectedContext(ctx)
		defer cancel()
		if err := stopNative(cleanup, owned, binding); err != nil {
			resultErr = err
		}
		_, deleteErr := observe(cleanup, 90*time.Second, func(run workflow.Context) (string, error) { return "", owned.Stop(run) })
		if deleteErr != nil {
			resultErr = fmt.Errorf("compute deletion is unproved: %v; preceding outcome: %v", deleteErr, resultErr)
		}
		if resultErr != nil {
			report = Report{}
		}
	}()
	identity, err := command(ctx, owned, "cat /run/runtime-identity.json")
	if err != nil {
		return report, err
	}
	if err = json.Unmarshal([]byte(identity), &binding); err != nil {
		return report, err
	}
	if binding.JobID != input.Config["job"] || binding.ImageID != input.Config["image"] || binding.PackageSHA256 != input.Config["package"] ||
		binding.JobPackageSHA256 != input.Config["job_package"] || binding.InputSHA256 != input.Config["input_sha256"] {
		return report, fmt.Errorf("provider identity differs from submitted job")
	}
	childCtx, cancelChild := workflow.WithCancel(workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
		WorkflowID: workflow.GetInfo(ctx).WorkflowExecution.ID + "-native", TaskQueue: "agent-kit-python",
		WaitForCancellation: true, ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_REQUEST_CANCEL,
	}))
	child := workflow.ExecuteChildWorkflow(childCtx, "PortableSkillAgent", map[string]any{}, struct {
		Binding runtimeBinding `json:"binding"`
		Request JobRequest     `json:"request"`
	}{binding, input.Request})
	var completion struct {
		Report Report `json:"report"`
		Error  string `json:"error"`
	}
	_, err = observe(ctx, time.Duration(input.Request.TimeoutSeconds+60)*time.Second, func(run workflow.Context) (string, error) {
		if !workflow.GetSignalChannel(run, "native-completion").Receive(run, &completion) {
			return "", fmt.Errorf("native completion channel closed")
		}
		return "", nil
	})
	if err == nil {
		err = child.SignalChildWorkflow(ctx, "close", nil).Get(ctx, nil)
	}
	if err == nil {
		_, err = observe(ctx, 45*time.Second, func(run workflow.Context) (string, error) { return "", child.Get(run, nil) })
	}
	if err != nil {
		cancelChild()
		wait, done := workflow.NewDisconnectedContext(ctx)
		defer done()
		_, settleErr := observe(wait, 30*time.Second, func(run workflow.Context) (string, error) { return "", child.Get(run, nil) })
		return report, fmt.Errorf("native child failed or was cancelled: %v; child settlement: %v", err, settleErr)
	}
	cancelChild()
	if completion.Error != "" {
		return report, fmt.Errorf("native operation failed: %s", completion.Error)
	}
	report = completion.Report
	if report.JobID != binding.JobID || report.InputSHA256 != binding.InputSHA256 || report.JobPackageSHA256 != binding.JobPackageSHA256 || report.SessionID == "" {
		return report, fmt.Errorf("native completion metadata differs from the admitted job")
	}
	if err := stopNative(ctx, owned, binding); err != nil {
		return report, err
	}
	collectCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 30 * time.Second, RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 1}})
	if err := workflow.ExecuteActivity(collectCtx, CollectArtifacts, ArtifactInput{input.Config["job_root"], input.Request.Artifacts}).Get(ctx, &report.Artifacts); err != nil {
		return report, err
	}
	return report, nil
}
