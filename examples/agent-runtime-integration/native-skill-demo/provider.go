// Package skilldemo demonstrates native execution in locally owned compute.
package skilldemo

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	nativesupport "github.com/temporal-community/sandbox-orchestration-harness/examples/native-runtime-support"
	"github.com/temporal-community/sandbox-orchestration-harness/sdk/compute"
	"go.temporal.io/sdk/temporal"
)

const providerType compute.ProviderType = "native-demo-local-docker"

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
		"bootstrap": true, "lifecycle": true, "branchable": true}
	copy := make(map[string]string, len(config))
	for key, value := range config {
		if !allowed[key] {
			return nil, fmt.Errorf("unknown local provider setting %q", key)
		}
		copy[key] = value
	}
	if !strings.HasPrefix(copy["image"], "sha256:") || !hexID.MatchString(strings.TrimPrefix(copy["image"], "sha256:")) ||
		!hexID.MatchString(copy["package"]) || !jobID.MatchString(copy["job"]) ||
		!strings.HasPrefix(copy["network"], "native-skill-") || strings.ContainsAny(copy["network"], " /\\\n\r") ||
		copy["bootstrap"] != "none" || copy["lifecycle"] != "fresh" || copy["branchable"] != "false" {
		return nil, fmt.Errorf("invalid local image, package, network, job or execution policy")
	}
	return &localProvider{config: copy}, nil
}

var docker = nativesupport.Docker
var dockerOK = nativesupport.DockerOK
var inspect = nativesupport.Inspect

type containerState = nativesupport.ContainerState

func (p *localProvider) digest(queue string) string {
	return nativesupport.ConfigurationDigest(queue, p.config)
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
	return state, nil
}

// ControlCommand encodes one fixed guest control request without shell data interpolation.
func ControlCommand(request nativesupport.ControlRequest) string {
	return nativesupport.ControlCommand(request)
}

// Start creates or adopts one exactly bound local container and prepares its identity.
func (p *localProvider) Start(ctx context.Context, queue string) (_ *compute.ProviderStatus, resultErr error) {
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	if queue == "" {
		return nil, localFailure(fmt.Errorf("queue is required"))
	}
	network, err := dockerOK(ctx, 10*time.Second, "network", "inspect", "--format", "{{.Internal}}", p.config["network"])
	if err != nil || network != "true" {
		return nil, localFailure(fmt.Errorf("a private local fixture network is required: %v", err))
	}
	name := "native-skill-job-" + p.config["job"]
	id, err := dockerOK(ctx, 10*time.Second, "container", "ls", "-a", "--no-trunc", "--filter", "name=^/"+name+"$", "--format", "{{.ID}}")
	if err != nil {
		return nil, localFailure(err)
	}
	created := false
	if id == "" {
		id, err = dockerOK(ctx, 20*time.Second, "create", "--name", name, "--read-only",
			"--network", p.config["network"], "--memory", "512m", "--cpus", "1", "--pids-limit", "128",
			"--tmpfs", "/run:rw,size=4m", "--tmpfs", "/tmp:rw,size=32m", "--tmpfs", "/workspace:rw,size=64m",
			"--label", "native-demo.job="+p.config["job"], "--label", "native-demo.queue="+queue,
			"--label", "native-demo.config="+p.digest(queue), "--label", "native-demo.package="+p.config["package"], p.config["image"])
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
	baseBinding := nativesupport.Binding{ContainerID: id, JobID: p.config["job"], Queue: queue,
		ConfigurationDigest: status.ConfigurationDigest, ImageID: p.config["image"], PackageSHA256: p.config["package"]}
	binding := baseBinding
	command := ControlCommand(nativesupport.ControlRequest{Operation: nativesupport.Identity, Binding: binding})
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
	_, err := nativesupport.Delete(ctx, status.InstanceID, func(check context.Context) error {
		_, err := p.bound(check, status)
		return err
	})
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
