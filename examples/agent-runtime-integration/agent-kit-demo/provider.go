// Package agentkit demonstrates native execution in locally owned compute.
package agentkit

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/temporal-community/sandbox-orchestration-harness/sdk/compute"
	"go.temporal.io/sdk/temporal"
)

const providerType compute.ProviderType = "agent-kit-local-docker"
const dockerSocket = "unix:///var/run/docker.sock"
const guestPython = "/opt/native-demo/venv/bin/python"

var hexID = regexp.MustCompile(`^[a-f0-9]{64}$`)
var jobID = regexp.MustCompile(`^[a-f0-9-]{36}$`)

func init() {
	compute.Register(providerType, newLocalProvider)
	compute.RegisterPolicy(providerType, func(config map[string]string) (compute.ExecutionPolicy, error) {
		if config["lifecycle"] != "fresh" || config["branchable"] != "false" {
			return compute.ExecutionPolicy{}, fmt.Errorf("local demo requires lifecycle=fresh and branchable=false")
		}
		return compute.ExecutionPolicy{Lifecycle: compute.LifecycleFresh, NoBranching: true}, nil
	})
}

type localProvider struct {
	config map[string]string
}

// localFailure prevents an ambiguous Docker mutation from retrying automatically.
func localFailure(err error) error {
	if err == nil {
		return nil
	}
	return temporal.NewNonRetryableApplicationError(err.Error(), "LocalNativeRuntimeError", err)
}

func newLocalProvider(config map[string]string) (compute.Provider, error) {
	allowed := map[string]bool{"image": true, "package": true, "network": true, "job": true,
		"bootstrap": true, "lifecycle": true, "branchable": true,
		"job_root": true, "job_package": true, "input_sha256": true, "support_mounts": true}
	copy := make(map[string]string, len(config))
	for key, value := range config {
		if !allowed[key] {
			return nil, fmt.Errorf("unknown local provider setting %q", key)
		}
		copy[key] = value
	}
	if !strings.HasPrefix(copy["image"], "sha256:") || !hexID.MatchString(strings.TrimPrefix(copy["image"], "sha256:")) ||
		!hexID.MatchString(copy["package"]) || !jobID.MatchString(copy["job"]) ||
		!strings.HasPrefix(copy["network"], "agent-kit-") || strings.ContainsAny(copy["network"], " /\\\n\r") ||
		copy["bootstrap"] != "none" || copy["lifecycle"] != "fresh" || copy["branchable"] != "false" {
		return nil, fmt.Errorf("invalid local image, package, network, job or execution policy")
	}
	if !hexID.MatchString(copy["job_package"]) || !hexID.MatchString(copy["input_sha256"]) ||
		!filepath.IsAbs(copy["job_root"]) || filepath.Clean(copy["job_root"]) != copy["job_root"] || strings.ContainsAny(copy["job_root"], ",\r\n") {
		return nil, fmt.Errorf("invalid caller package identity or prepared job directory")
	}
	if _, err := localMounts(copy); err != nil {
		return nil, err
	}
	return &localProvider{config: copy}, nil
}

type supportMount struct {
	Source string `json:"source"`
	Target string `json:"target"`
}

type localMount struct {
	Source, Destination string
	ReadOnly            bool
}

// localMounts derives only the caller's explicitly prepared data and support mounts.
func localMounts(config map[string]string) ([]localMount, error) {
	root := config["job_root"]
	mounts := []localMount{{filepath.Join(root, "package"), "/job", true}, {filepath.Join(root, "workspace"), "/workspace", false}, {filepath.Join(root, "runtime-env.json"), "/run/job-env.json", true}}
	var support []supportMount
	if err := json.Unmarshal([]byte(config["support_mounts"]), &support); err != nil || len(support) > 16 {
		return nil, fmt.Errorf("invalid support mount list")
	}
	seen := map[string]bool{}
	for _, item := range support {
		if !filepath.IsAbs(item.Source) || filepath.Clean(item.Source) != item.Source ||
			!strings.HasPrefix(item.Target, "/run/support/") || filepath.Clean(item.Target) != item.Target ||
			strings.ContainsAny(item.Source+item.Target, ",\r\n") || seen[item.Target] {
			return nil, fmt.Errorf("invalid or duplicate support mount")
		}
		seen[item.Target] = true
		mounts = append(mounts, localMount{item.Source, item.Target, true})
	}
	return mounts, nil
}

// limitedOutput retains useful diagnostics without accepting unlimited command output.
type limitedOutput struct{ bytes.Buffer }

func (b *limitedOutput) Write(data []byte) (int, error) {
	if b.Len()+len(data) > 1024*1024 {
		return 0, fmt.Errorf("local command output exceeds 1 MiB")
	}
	return b.Buffer.Write(data)
}

// docker runs only against the selected local Unix socket with a finite deadline.
func docker(ctx context.Context, limit time.Duration, args ...string) (string, string, int, error) {
	bounded, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	cmd := exec.CommandContext(bounded, "docker", append([]string{"--host", dockerSocket}, args...)...)
	cmd.WaitDelay = time.Second
	var stdout, stderr limitedOutput
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	code := 0
	if err != nil {
		var exited *exec.ExitError
		if errors.As(err, &exited) && bounded.Err() == nil {
			code = exited.ExitCode()
		} else {
			return stdout.String(), stderr.String(), -1, fmt.Errorf("local docker command: %w", err)
		}
	}
	return stdout.String(), stderr.String(), code, nil
}

func dockerOK(ctx context.Context, limit time.Duration, args ...string) (string, error) {
	stdout, stderr, code, err := docker(ctx, limit, args...)
	if err != nil {
		return "", err
	}
	if code != 0 {
		return "", fmt.Errorf("docker %s exited %d: %s", args[0], code, strings.TrimSpace(stderr))
	}
	return strings.TrimSpace(stdout), nil
}

func (p *localProvider) digest(queue string) string {
	data, _ := json.Marshal(struct {
		Queue  string
		Config map[string]string
	}{queue, p.config})
	hash := sha256.Sum256(data)
	return hex.EncodeToString(hash[:])
}

type containerState struct {
	ID         string
	Image      string
	State      struct{ Running bool }
	Config     struct{ Labels map[string]string }
	HostConfig struct {
		NetworkMode    string
		ReadonlyRootfs bool
		Privileged     bool
		Binds          []string
	}
	Mounts []struct {
		Type, Source, Destination string
		RW                        bool
	}
}

func inspect(ctx context.Context, id string) (containerState, error) {
	text, err := dockerOK(ctx, 10*time.Second, "inspect", id)
	if err != nil {
		return containerState{}, err
	}
	var states []containerState
	if err := json.Unmarshal([]byte(text), &states); err != nil || len(states) != 1 {
		return containerState{}, fmt.Errorf("invalid Docker inspection result")
	}
	return states[0], nil
}

func (p *localProvider) validate(status *compute.ProviderStatus) error {
	if status == nil || !hexID.MatchString(status.InstanceID) || status.ProviderType != providerType ||
		status.TaskQueueName == "" || status.ConfigurationDigest != p.digest(status.TaskQueueName) {
		return fmt.Errorf("invalid local resource binding: %w", compute.ErrInvalidResourceBinding)
	}
	return nil
}

func (p *localProvider) bound(ctx context.Context, status *compute.ProviderStatus) (containerState, error) {
	if err := p.validate(status); err != nil {
		return containerState{}, err
	}
	state, err := inspect(ctx, status.InstanceID)
	if err != nil {
		return state, err
	}
	labels := state.Config.Labels
	if state.ID != status.InstanceID || state.Image != p.config["image"] ||
		labels["native-demo.job"] != p.config["job"] || labels["native-demo.queue"] != status.TaskQueueName ||
		labels["native-demo.config"] != status.ConfigurationDigest || labels["native-demo.package"] != p.config["package"] ||
		state.HostConfig.NetworkMode != p.config["network"] || !state.HostConfig.ReadonlyRootfs ||
		state.HostConfig.Privileged || len(state.HostConfig.Binds) != 0 {
		return state, fmt.Errorf("local container conflicts with its admitted binding")
	}
	expected, err := localMounts(p.config)
	if err != nil {
		return state, err
	}
	actual := map[string]localMount{}
	for _, mount := range state.Mounts {
		if mount.Type == "bind" {
			actual[mount.Destination] = localMount{mount.Source, mount.Destination, !mount.RW}
		}
	}
	if len(actual) != len(expected) {
		return state, fmt.Errorf("local bind mounts differ from the prepared job")
	}
	for _, mount := range expected {
		if actual[mount.Destination] != mount {
			return state, fmt.Errorf("local mount binding differs")
		}
	}
	return state, nil
}

// ControlCommand encodes one fixed guest control request without shell data interpolation.
func ControlCommand(request any) string {
	data, _ := json.Marshal(request)
	return guestPython + " /opt/native-demo/bin/control.py " + base64.StdEncoding.EncodeToString(data)
}

// Start creates or adopts one exactly bound local container and prepares its identity.
func (p *localProvider) Start(ctx context.Context, queue string) (_ *compute.ProviderStatus, resultErr error) {
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	if queue == "" {
		return nil, localFailure(fmt.Errorf("queue is required"))
	}
	_, err := dockerOK(ctx, 10*time.Second, "network", "inspect", p.config["network"])
	if err != nil {
		return nil, localFailure(fmt.Errorf("the selected local Docker network is unavailable: %v", err))
	}
	name := "agent-kit-job-" + p.config["job"]
	id, err := dockerOK(ctx, 10*time.Second, "container", "ls", "-a", "--no-trunc", "--filter", "name=^/"+name+"$", "--format", "{{.ID}}")
	if err != nil {
		return nil, localFailure(err)
	}
	created := false
	if id == "" {
		mounts, mountErr := localMounts(p.config)
		if mountErr != nil {
			return nil, localFailure(mountErr)
		}
		args := []string{"create", "--name", name, "--read-only",
			"--network", p.config["network"], "--memory", "512m", "--cpus", "1", "--pids-limit", "128",
			"--tmpfs", "/run:rw,size=4m", "--tmpfs", "/tmp:rw,size=32m",
			"--label", "native-demo.job=" + p.config["job"], "--label", "native-demo.queue=" + queue,
			"--label", "native-demo.config=" + p.digest(queue), "--label", "native-demo.package=" + p.config["package"]}
		for _, mount := range mounts {
			if _, statErr := os.Stat(mount.Source); statErr != nil {
				return nil, localFailure(fmt.Errorf("prepared job mount is unavailable: %w", statErr))
			}
			value := "type=bind,src=" + mount.Source + ",dst=" + mount.Destination
			if mount.ReadOnly {
				value += ",readonly"
			}
			args = append(args, "--mount", value)
		}
		id, err = dockerOK(ctx, 20*time.Second, append(args, p.config["image"])...)
		if err != nil {
			// A lost create reply can leave the exact owned name available for adoption.
			id, err = dockerOK(ctx, 10*time.Second, "container", "ls", "-a", "--no-trunc", "--filter", "name=^/"+name+"$", "--format", "{{.ID}}")
			if err != nil || id == "" {
				return nil, localFailure(fmt.Errorf("local create outcome is unresolved for %s: %v", name, err))
			}
		}
		created = true
	}
	status := &compute.ProviderStatus{InstanceID: id, ProviderType: providerType, TaskQueueName: queue, ConfigurationDigest: p.digest(queue)}
	defer func() {
		if resultErr != nil && created {
			cleanup, done := context.WithTimeout(context.Background(), 30*time.Second)
			defer done()
			if stopErr := p.Stop(cleanup, status); stopErr != nil {
				resultErr = localFailure(fmt.Errorf("start failed: %v; partial resource %s cleanup failed: %v", resultErr, id, stopErr))
			}
		}
	}()
	state, err := p.bound(ctx, status)
	if err != nil {
		return nil, localFailure(err)
	}
	if !state.State.Running {
		if _, err := dockerOK(ctx, 10*time.Second, "start", id); err != nil {
			return nil, localFailure(err)
		}
	}
	binding := map[string]string{"container_id": id, "job_id": p.config["job"], "queue": queue,
		"configuration_digest": status.ConfigurationDigest, "image_id": p.config["image"], "package_sha256": p.config["package"],
		"job_package_sha256": p.config["job_package"], "input_sha256": p.config["input_sha256"]}
	command := ControlCommand(map[string]any{"op": "identity", "binding": binding})
	for {
		_, _, code, err := docker(ctx, 5*time.Second, "exec", id, "/bin/sh", "-c", command)
		if err == nil && code == 0 {
			return status, nil
		}
		select {
		case <-ctx.Done():
			return nil, localFailure(fmt.Errorf("local guard did not become ready: %w", ctx.Err()))
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// Stop removes only its admitted resource and independently observes absence.
func (p *localProvider) Stop(ctx context.Context, status *compute.ProviderStatus) error {
	if err := p.validate(status); err != nil {
		return localFailure(err)
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	present, err := dockerOK(ctx, 10*time.Second, "container", "ls", "-a", "--no-trunc", "--filter", "id="+status.InstanceID, "--format", "{{.ID}}")
	if err != nil {
		return localFailure(err)
	}
	if present == "" {
		return nil
	}
	if _, err := p.bound(ctx, status); err != nil {
		return localFailure(err)
	}
	if _, err := dockerOK(ctx, 15*time.Second, "rm", "-f", status.InstanceID); err != nil {
		return localFailure(err)
	}
	present, err = dockerOK(ctx, 5*time.Second, "container", "ls", "-a", "--no-trunc", "--filter", "id="+status.InstanceID, "--format", "{{.ID}}")
	if err == nil && present != "" {
		err = fmt.Errorf("local resource remains after deletion")
	}
	return localFailure(err)
}

// ExecuteCommand runs a bounded command after checking the complete resource binding.
func (p *localProvider) ExecuteCommand(ctx context.Context, status *compute.ProviderStatus, command string) (*compute.CommandResult, error) {
	if _, err := p.bound(ctx, status); err != nil {
		return nil, localFailure(err)
	}
	stdout, stderr, code, err := docker(ctx, 15*time.Second, "exec", status.InstanceID, "/bin/sh", "-c", command)
	if err != nil {
		return nil, localFailure(err)
	}
	return &compute.CommandResult{Stdout: stdout, Stderr: stderr, ExitCode: int32(code)}, nil
}

// Suspend refuses unsupported local lifecycle operations before Docker effects.
func (*localProvider) Suspend(context.Context, *compute.ProviderStatus) error {
	return errors.ErrUnsupported
}

// Resume refuses unsupported local lifecycle operations before Docker effects.
func (*localProvider) Resume(context.Context, *compute.ProviderStatus) error {
	return errors.ErrUnsupported
}

// Snapshot refuses checkpoints for this fresh local execution.
func (*localProvider) Snapshot(context.Context, *compute.ProviderStatus) (compute.SandboxPostSnapshotState, *compute.ProviderSnapshot, error) {
	return compute.SandboxPostSnapshotRunning, nil, errors.ErrUnsupported
}

// StartFromSnapshot refuses restoration before any resource allocation.
func (*localProvider) StartFromSnapshot(context.Context, string, *compute.ProviderSnapshot) (*compute.ProviderStatus, error) {
	return nil, errors.ErrUnsupported
}

// DeleteSnapshot refuses checkpoint operations for this fresh local execution.
func (*localProvider) DeleteSnapshot(context.Context, *compute.ProviderSnapshot) error {
	return errors.ErrUnsupported
}

var _ compute.Provider = (*localProvider)(nil)
