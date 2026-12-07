package nativeskill

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"reflect"
	"time"

	sandbox "github.com/temporal-community/sandbox-orchestration-harness/sdk"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/workflow"
)

// TaskQueue routes the local owning Workflow and harness lifecycle operations.
const TaskQueue = "native-skill-go"

// WorkflowInput supplies one synthetic file and exact local runtime configuration.
type WorkflowInput struct {
	Config map[string]string `json:"config"`
	Input  string            `json:"input"`
}

// Report is produced by the packaged helper and checked independently by the owner.
type Report struct {
	JobID            string           `json:"job_id"`
	InputSHA256      string           `json:"input_sha256"`
	Rows             int              `json:"rows"`
	Total            int64            `json:"total"`
	TotalsByCategory map[string]int64 `json:"totals_by_category"`
}

type runtimeBinding struct {
	ContainerID         string `json:"container_id"`
	JobID               string `json:"job_id"`
	Queue               string `json:"queue"`
	ConfigurationDigest string `json:"configuration_digest"`
	ImageID             string `json:"image_id"`
	PackageSHA256       string `json:"package_sha256"`
}

type guardObservation struct {
	runtimeBinding
	LaunchID  string `json:"launch_id"`
	Processes []int  `json:"processes"`
}

// expectedReport independently computes the small synthetic input's expected result.
func expectedReport(raw, job string) (Report, error) {
	var input struct {
		Orders []struct {
			Category string      `json:"category"`
			Amount   json.Number `json:"amount"`
		} `json:"orders"`
	}
	if len(raw) > 16384 || json.Unmarshal([]byte(raw), &input) != nil || input.Orders == nil || len(input.Orders) > 100 {
		return Report{}, fmt.Errorf("input must contain at most 100 orders and fit 16 KiB")
	}
	hash := sha256.Sum256([]byte(raw))
	result := Report{JobID: job, InputSHA256: hex.EncodeToString(hash[:]), Rows: len(input.Orders), TotalsByCategory: map[string]int64{}}
	for _, order := range input.Orders {
		amount, err := order.Amount.Int64()
		if err != nil || amount < -2147483648 || amount > 2147483647 || len([]rune(order.Category)) < 1 || len([]rune(order.Category)) > 32 {
			return Report{}, fmt.Errorf("invalid category or signed 32 bit integer amount")
		}
		result.Total += amount
		result.TotalsByCategory[order.Category] += amount
	}
	return result, nil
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

// NativeSkillDemo owns compute until results, process stop and deletion are observed.
func NativeSkillDemo(ctx workflow.Context, input WorkflowInput) (report Report, resultErr error) {
	expected, err := expectedReport(input.Input, input.Config["job"])
	if err != nil {
		return report, err
	}
	ownerContext, releaseOwnerContext := workflow.NewDisconnectedContext(ctx)
	defer releaseOwnerContext()
	owned, err := sandbox.NewSandbox(ownerContext, sandbox.Provider{Type: providerType, Config: input.Config}, sandbox.WithIdleTimeout(sandbox.NoIdleTimeout))
	if err != nil {
		return report, err
	}
	var binding runtimeBinding
	defer func() {
		cleanup, cancel := workflow.NewDisconnectedContext(ctx)
		defer cancel()
		beforeText, beforeErr := command(cleanup, owned, ControlCommand(map[string]any{"op": "status"}))
		var before, after guardObservation
		if beforeErr == nil {
			beforeErr = json.Unmarshal([]byte(beforeText), &before)
		}
		afterText, stopErr := command(cleanup, owned, ControlCommand(map[string]any{"op": "stop-and-observe"}))
		if stopErr == nil {
			stopErr = json.Unmarshal([]byte(afterText), &after)
		}
		if beforeErr != nil || stopErr != nil || before.runtimeBinding != binding || after.runtimeBinding != binding || before.LaunchID != after.LaunchID || after.Processes == nil || len(after.Processes) != 0 {
			resultErr = fmt.Errorf("process stop acknowledgement failed: before=%v stop=%v binding=%+v", beforeErr, stopErr, binding)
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
	if binding.JobID != expected.JobID || binding.ImageID != input.Config["image"] || binding.PackageSHA256 != input.Config["package"] {
		return report, fmt.Errorf("provider identity differs from submitted configuration")
	}
	data := base64.StdEncoding.EncodeToString([]byte(input.Input))
	if _, err = command(ctx, owned, "printf %s "+data+" | base64 -d > /workspace/input.json && chown 1000:1000 /workspace/input.json && chmod 644 /workspace/input.json"); err != nil {
		return report, err
	}
	childCtx, cancelChild := workflow.WithCancel(workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
		WorkflowID: workflow.GetInfo(ctx).WorkflowExecution.ID + "-native", TaskQueue: "native-skill-python",
		WaitForCancellation: true, ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_REQUEST_CANCEL,
	}))
	child := workflow.ExecuteChildWorkflow(childCtx, "NativeSkillWorkflow", struct {
		Binding     runtimeBinding `json:"binding"`
		InputSHA256 string         `json:"input_sha256"`
	}{binding, expected.InputSHA256})
	_, err = observe(ctx, 450*time.Second, func(run workflow.Context) (string, error) { return "", child.Get(run, &report) })
	if err != nil {
		cancelChild()
		wait, done := workflow.NewDisconnectedContext(ctx)
		defer done()
		_, settleErr := observe(wait, 30*time.Second, func(run workflow.Context) (string, error) { return "", child.Get(run, nil) })
		return report, fmt.Errorf("native child failed or was cancelled: %v; child settlement: %v", err, settleErr)
	}
	cancelChild()
	file, err := command(ctx, owned, "cat /workspace/result.json")
	if err != nil {
		return report, err
	}
	var collected Report
	if err = json.Unmarshal([]byte(file), &collected); err != nil {
		return report, err
	}
	if !reflect.DeepEqual(report, collected) || !reflect.DeepEqual(report, expected) {
		return report, fmt.Errorf("native, collected and independently expected reports differ")
	}
	return report, nil
}
