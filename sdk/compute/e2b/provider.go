package e2b

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/envd/process"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/envd/process/processconnect"
	"google.golang.org/protobuf/proto"

	"github.com/temporal-community/sandbox-orchestration-harness/sdk/command"
	"github.com/temporal-community/sandbox-orchestration-harness/sdk/compute"
)

func init() {
	compute.Register(compute.ProviderTypeE2B, newE2BProvider)
}

const (
	e2bAPIBase = "https://api.e2b.app"
	e2bDomain  = "e2b.app"
)

type e2bProvider struct {
	apiKey     string
	templateID string
	lifetime   int32
	httpClient *http.Client
}

func newE2BProvider(config map[string]string) (compute.Provider, error) {
	apiKey := os.Getenv("E2B_API_KEY")
	if apiKey == "" {
		return nil, fmt.Errorf("e2b: E2B_API_KEY env var required")
	}

	templateID := config["template-id"]
	if templateID == "" {
		return nil, fmt.Errorf("e2b: template-id required")
	}

	if _, ok := config["timeout"]; ok {
		return nil, fmt.Errorf("e2b: the timeout setting is now named lifetime")
	}
	lifetime, err := parseLifetime(config["lifetime"])
	if err != nil {
		return nil, err
	}

	return &e2bProvider{
		apiKey:     apiKey,
		templateID: templateID,
		lifetime:   lifetime,
		httpClient: &http.Client{},
	}, nil
}

// parseLifetime reads the sandbox's maximum lifetime as a Go duration, returned in whole seconds.
func parseLifetime(value string) (int32, error) {
	if value == "" {
		return int32(time.Hour / time.Second), nil
	}
	lifetime, err := time.ParseDuration(value)
	if err != nil || lifetime < time.Second || lifetime%time.Second != 0 || lifetime/time.Second > math.MaxInt32 {
		return 0, fmt.Errorf("e2b: invalid lifetime %q: want a whole number of seconds such as 1h or 90m", value)
	}
	return int32(lifetime / time.Second), nil
}

type sandboxCreateRequestAutoResume struct {
	Enabled bool `json:"enabled"`
}

type sandboxCreateRequest struct {
	TemplateID string                         `json:"template_id"`
	EnvVars    map[string]string              `json:"env_vars,omitempty"`
	Timeout    int32                          `json:"timeout,omitempty"`
	AutoPause  bool                           `json:"auto_pause"`
	AutoResume sandboxCreateRequestAutoResume `json:"auto_resume"`
}

type sandboxCreateResponse struct {
	SandboxID string `json:"sandbox_id"`
	ClientID  string `json:"client_id"`
}

type sandboxSnapshotResponse struct {
	SnapshotID string   `json:"snapshot_id"`
	Names      []string `json:"names,omitempty"`
}

func (p *e2bProvider) Start(ctx context.Context, taskQueueName string) (*compute.ProviderStatus, error) {
	body, err := json.Marshal(sandboxCreateRequest{
		TemplateID: p.templateID,
		EnvVars:    map[string]string{"TEMPORAL_TASK_QUEUE": taskQueueName},
		Timeout:    p.lifetime,
		AutoPause:  false,
		AutoResume: sandboxCreateRequestAutoResume{Enabled: true},
	})
	if err != nil {
		return nil, fmt.Errorf("e2b: marshal request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e2bAPIBase+"/sandboxes", bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("e2b: build request: %w", err)
	}
	req.Header.Set("X-API-Key", p.apiKey)
	req.Header.Set("Content-Type", "application/json")

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("e2b: POST /sandboxes: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("e2b: POST /sandboxes returned %d - %s", resp.StatusCode, body)
	}

	var created sandboxCreateResponse
	if err := json.NewDecoder(resp.Body).Decode(&created); err != nil {
		return nil, fmt.Errorf("e2b: decode response: %w", err)
	}

	return &compute.ProviderStatus{
		InstanceID: created.SandboxID + ":" + created.ClientID,
	}, nil
}

func (p *e2bProvider) Stop(ctx context.Context, status *compute.ProviderStatus) error {
	sandboxID, _, err := parseInstanceID(status.InstanceID)
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, e2bAPIBase+"/sandboxes/"+sandboxID, nil)
	if err != nil {
		return fmt.Errorf("e2b: build delete request: %w", err)
	}
	req.Header.Set("X-API-Key", p.apiKey)

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("e2b: DELETE /sandboxes/%s: %w", sandboxID, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		return nil
	}
	if resp.StatusCode != http.StatusNoContent {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("e2b: DELETE /sandboxes/%s returned %d - %s", sandboxID, resp.StatusCode, body)
	}
	return nil
}

func (p *e2bProvider) Suspend(ctx context.Context, status *compute.ProviderStatus) error {
	sandboxID, _, err := parseInstanceID(status.InstanceID)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e2bAPIBase+"/sandboxes/"+sandboxID+"/pause", nil)
	if err != nil {
		return fmt.Errorf("e2b: build pause request: %w", err)
	}
	req.Header.Set("X-API-Key", p.apiKey)
	resp, err := p.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("e2b: POST /pause: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("e2b: POST /pause returned %d - %s", resp.StatusCode, body)
	}
	return nil
}

func (p *e2bProvider) Resume(ctx context.Context, status *compute.ProviderStatus) error {
	// E2B's resume API is deprecated as it will resume the sandbox automatically when needed
	// to simplify this, we'll make this a no-op
	return nil
}

func (p *e2bProvider) Snapshot(ctx context.Context, status *compute.ProviderStatus) (compute.SandboxPostSnapshotState, *compute.ProviderSnapshot, error) {
	sandboxID, _, err := parseInstanceID(status.InstanceID)
	if err != nil {
		return compute.SandboxPostSnapshotRunning, nil, err
	}

	body, err := json.Marshal(map[string]string{})
	if err != nil {
		return compute.SandboxPostSnapshotRunning, nil, fmt.Errorf("e2b: marshal request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e2bAPIBase+"/sandboxes/"+sandboxID+"/snapshots", bytes.NewReader(body))
	if err != nil {
		return compute.SandboxPostSnapshotRunning, nil, fmt.Errorf("e2b: build snapshot request: %w", err)
	}
	req.Header.Set("X-API-Key", p.apiKey)
	req.Header.Set("Content-Type", "application/json")
	resp, err := p.httpClient.Do(req)
	if err != nil {
		return compute.SandboxPostSnapshotRunning, nil, fmt.Errorf("e2b: POST /sandboxes/%s/snapshots: %w", sandboxID, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(resp.Body)
		return compute.SandboxPostSnapshotRunning, nil, fmt.Errorf("e2b: POST /sandboxes/%s/snapshots returned %d - %s", sandboxID, resp.StatusCode, string(body))
	}
	var snap sandboxSnapshotResponse
	if err := json.NewDecoder(resp.Body).Decode(&snap); err != nil {
		return compute.SandboxPostSnapshotRunning, nil, fmt.Errorf("e2b: decode snapshot response: %w", err)
	}
	return compute.SandboxPostSnapshotRunning, &compute.ProviderSnapshot{SnapshotID: snap.SnapshotID}, nil
}

func (p *e2bProvider) StartFromSnapshot(ctx context.Context, taskQueueName string, snapshot *compute.ProviderSnapshot) (*compute.ProviderStatus, error) {
	body, err := json.Marshal(sandboxCreateRequest{
		TemplateID: snapshot.SnapshotID,
		EnvVars:    map[string]string{"TEMPORAL_TASK_QUEUE": taskQueueName},
		Timeout:    p.lifetime,
		AutoResume: sandboxCreateRequestAutoResume{Enabled: true},
	})
	if err != nil {
		return nil, fmt.Errorf("e2b: marshal request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e2bAPIBase+"/sandboxes", bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("e2b: build request: %w", err)
	}
	req.Header.Set("X-API-Key", p.apiKey)
	req.Header.Set("Content-Type", "application/json")
	resp, err := p.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("e2b: POST /sandboxes (from snapshot): %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("e2b: POST /sandboxes (from snapshot) returned %d - %s", resp.StatusCode, body)
	}
	var created sandboxCreateResponse
	if err := json.NewDecoder(resp.Body).Decode(&created); err != nil {
		return nil, fmt.Errorf("e2b: decode response: %w", err)
	}
	return &compute.ProviderStatus{InstanceID: created.SandboxID + ":" + created.ClientID}, nil
}

func (p *e2bProvider) DeleteSnapshot(ctx context.Context, snapshot *compute.ProviderSnapshot) error {
	path := "/templates/" + snapshot.SnapshotID
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, e2bAPIBase+path, nil)
	if err != nil {
		return fmt.Errorf("e2b: build delete snapshot request: %w", err)
	}
	req.Header.Set("X-API-Key", p.apiKey)
	resp, err := p.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("e2b: DELETE %s: %w", path, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusNoContent {
		return nil
	}
	body, _ := io.ReadAll(resp.Body)
	return fmt.Errorf("e2b: DELETE %s returned %d - %s", path, resp.StatusCode, body)
}

// supportedOptions are the command options this provider honors.
const supportedOptions = command.WorkingDirectory | command.Env | command.Stdin | command.Args

func (p *e2bProvider) ExecuteCommand(ctx context.Context, status *compute.ProviderStatus, cmd string, options *command.Options) (*compute.CommandResult, error) {
	if err := compute.RefuseUnsupportedOptions(options, compute.ProviderTypeE2B, supportedOptions); err != nil {
		return nil, err
	}
	sandboxID, clientID, err := parseInstanceID(status.InstanceID)
	if err != nil {
		return nil, err
	}

	// The envd is exposed via E2B's routing as {port}-{sandboxID}-{clientID}.e2b.app.
	baseURL := fmt.Sprintf("https://%d-%s-%s.%s", consts.DefaultEnvdServerPort, sandboxID, clientID, e2bDomain)
	client := processconnect.NewProcessClient(p.httpClient, baseURL)

	config := &process.ProcessConfig{
		Cmd:  "bash",
		Args: []string{"-c", cmd},
	}
	if options != nil && options.Args != nil {
		config.Cmd, config.Args = cmd, options.Args
	}
	if options != nil && options.WorkingDirectory != "" {
		config.Cwd = &options.WorkingDirectory
	}
	if options != nil && len(options.Env) > 0 {
		config.Envs = options.Env
	}
	sendStdin := options != nil && options.Stdin != nil
	// Without stdin the process gets none, so a command that reads it sees end of input rather than waiting forever.
	start := &process.StartRequest{Process: config, Stdin: proto.Bool(sendStdin)}
	req := connect.NewRequest(start)
	// envd authenticates via HTTP Basic auth with the sandbox user.
	req.Header().Set("Authorization", envdBasicAuth("user"))

	// A failed stdin send cancels the stream, since the process would otherwise wait for input that never arrives.
	streamCtx, cancelStream := context.WithCancel(ctx)
	defer cancelStream()
	stream, err := client.Start(streamCtx, req)
	if err != nil {
		return nil, fmt.Errorf("e2b: start process: %w", err)
	}
	defer stream.Close()

	var stdout, stderr strings.Builder
	var exitCode int32
	var pid uint32
	ended := false

	// Stdin is sent from a goroutine so a command that fills its output pipe while reading input can't deadlock.
	stdinCtx, cancelStdin := context.WithCancel(ctx)
	defer cancelStdin()
	var stdinDone chan error

	for stream.Receive() {
		event := stream.Msg().GetEvent()
		if event == nil {
			continue
		}
		if started := event.GetStart(); started != nil && stdinDone == nil {
			pid = started.GetPid()
			if sendStdin {
				stdinDone = make(chan error, 1)
				go func() {
					err := writeStdin(stdinCtx, client, pid, options.Stdin)
					if !stdinDelivered(err) {
						cancelStream()
					}
					stdinDone <- err
				}()
			}
		}
		if d := event.GetData(); d != nil {
			stdout.Write(d.GetStdout())
			stderr.Write(d.GetStderr())
		}
		if end := event.GetEnd(); end != nil {
			exitCode = end.GetExitCode()
			ended = true
		}
	}
	if stdinDone != nil {
		// Once the process has ended, a send still in flight is moot.
		cancelStdin()
		if err := <-stdinDone; !stdinDelivered(err) {
			if !ended {
				killProcess(ctx, client, pid)
			}
			return nil, fmt.Errorf("e2b: send stdin: %w", err)
		}
	}
	if err := stream.Err(); err != nil {
		return nil, fmt.Errorf("e2b: process stream: %w", err)
	}
	if !ended {
		return nil, errors.New("e2b: process stream ended without an exit status")
	}

	return &compute.CommandResult{
		Stdout:   stdout.String(),
		Stderr:   stderr.String(),
		ExitCode: exitCode,
	}, nil
}

// stdinDelivered reports whether a stdin send ended without losing input the process could still read.
// Canceled means the process ended or the activity stopped first; NotFound and FailedPrecondition mean it exited or closed stdin.
func stdinDelivered(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return true
	}
	code := connect.CodeOf(err)
	return code == connect.CodeNotFound || code == connect.CodeFailedPrecondition
}

// killProcess makes a best-effort attempt to kill the process with the given PID.
func killProcess(ctx context.Context, client processconnect.ProcessClient, pid uint32) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	req := connect.NewRequest(&process.SendSignalRequest{
		Process: &process.ProcessSelector{Selector: &process.ProcessSelector_Pid{Pid: pid}},
		Signal:  process.Signal_SIGNAL_SIGKILL,
	})
	req.Header().Set("Authorization", envdBasicAuth("user"))
	_, _ = client.SendSignal(ctx, req)
}

// stdinChunkBytes keeps each SendInput message small.
const stdinChunkBytes = 64 << 10

// writeStdin sends data to the process with the given PID and then closes its stdin.
func writeStdin(ctx context.Context, client processconnect.ProcessClient, pid uint32, data []byte) error {
	selector := &process.ProcessSelector{Selector: &process.ProcessSelector_Pid{Pid: pid}}
	for len(data) > 0 {
		n := min(len(data), stdinChunkBytes)
		req := connect.NewRequest(&process.SendInputRequest{
			Process: selector,
			Input:   &process.ProcessInput{Input: &process.ProcessInput_Stdin{Stdin: data[:n]}},
		})
		req.Header().Set("Authorization", envdBasicAuth("user"))
		if _, err := client.SendInput(ctx, req); err != nil {
			return err
		}
		data = data[n:]
	}
	req := connect.NewRequest(&process.CloseStdinRequest{Process: selector})
	req.Header().Set("Authorization", envdBasicAuth("user"))
	_, err := client.CloseStdin(ctx, req)
	return err
}

func parseInstanceID(instanceID string) (sandboxID, clientID string, err error) {
	parts := strings.SplitN(instanceID, ":", 2)
	if len(parts) != 2 {
		return "", "", fmt.Errorf("e2b: malformed instance ID %q", instanceID)
	}
	return parts[0], parts[1], nil
}

// envdBasicAuth returns the HTTP Basic auth header value for the given user with no password.
func envdBasicAuth(user string) string {
	return "Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"))
}
