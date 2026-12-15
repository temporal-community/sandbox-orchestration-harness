package workflow

import (
	"context"
	"errors"

	"github.com/temporal-community/sandbox-orchestration-harness/sdk/command"
	"github.com/temporal-community/sandbox-orchestration-harness/sdk/compute"
	"go.temporal.io/sdk/temporal"
)

func wrapProviderError(err error) error {
	if errors.Is(err, errors.ErrUnsupported) {
		// A plain errors.ErrUnsupported travels as an UnsupportedError with only a Reason.
		// The details carry everything, so the error isn't also attached as a cause that would repeat the message.
		details := &compute.UnsupportedError{Reason: err.Error()}
		errors.As(err, &details)
		return temporal.NewNonRetryableApplicationError(err.Error(), compute.ErrorTypeUnsupported, nil, *details)
	}
	if errors.Is(err, compute.ErrInvalidResourceBinding) {
		return wrapProviderConfig(err)
	}
	return err
}

func wrapProviderConfig(err error) error {
	return temporal.NewNonRetryableApplicationError(err.Error(), "ProviderConfigError", err)
}

// validateAndLookupProvider checks policy and supplied resource context before construction.
// Activities are registered entry points that other Workflows and retries can call
// directly, so they enforce the policy independently of the controller.
func validateAndLookupProvider(details compute.ProviderDetails, operation compute.Operation, statuses ...*compute.ProviderStatus) (compute.Provider, error) {
	policy, err := compute.ResolvePolicy(details)
	if err != nil {
		return nil, wrapProviderConfig(err)
	}
	if err := policy.ValidateOperation(operation); err != nil {
		return nil, wrapProviderError(err)
	}
	for _, status := range statuses {
		if err := compute.ValidateResourceBinding(details, status); err != nil {
			return nil, wrapProviderConfig(err)
		}
	}
	provider, err := compute.Lookup(details.Type, details.Config)
	if err != nil {
		return nil, wrapProviderConfig(err)
	}
	return provider, nil
}

type StartSandboxInput struct {
	Provider      compute.ProviderDetails `json:"provider"`
	TaskQueueName string                  `json:"task_queue_name"`
}

type StartSandboxOutput struct {
	Status *compute.ProviderStatus `json:"status"`
}

type StopSandboxInput struct {
	Provider compute.ProviderDetails `json:"provider"`
	Status   *compute.ProviderStatus `json:"status"`
}

func StartSandbox(ctx context.Context, input StartSandboxInput) (StartSandboxOutput, error) {
	provider, err := compute.Lookup(input.Provider.Type, input.Provider.Config)
	if err != nil {
		return StartSandboxOutput{}, wrapProviderConfig(err)
	}
	status, err := provider.Start(ctx, input.TaskQueueName)
	if err != nil {
		return StartSandboxOutput{}, wrapProviderError(err)
	}
	return StartSandboxOutput{Status: status}, nil
}

func StopSandbox(ctx context.Context, input StopSandboxInput) error {
	provider, err := validateAndLookupProvider(input.Provider, compute.OperationStop, input.Status)
	if err != nil {
		return err
	}
	return wrapProviderError(provider.Stop(ctx, input.Status))
}

type SuspendSandboxInput struct {
	Provider compute.ProviderDetails `json:"provider"`
	Status   *compute.ProviderStatus `json:"status"`
}

func SuspendSandbox(ctx context.Context, input SuspendSandboxInput) error {
	provider, err := validateAndLookupProvider(input.Provider, compute.OperationSuspend, input.Status)
	if err != nil {
		return err
	}
	return wrapProviderError(provider.Suspend(ctx, input.Status))
}

type ResumeSandboxInput struct {
	Provider compute.ProviderDetails `json:"provider"`
	Status   *compute.ProviderStatus `json:"status"`
}

func ResumeSandbox(ctx context.Context, input ResumeSandboxInput) error {
	provider, err := validateAndLookupProvider(input.Provider, compute.OperationResume, input.Status)
	if err != nil {
		return err
	}
	return wrapProviderError(provider.Resume(ctx, input.Status))
}

type ExecuteCommandInput struct {
	Provider compute.ProviderDetails `json:"provider"`
	Status   *compute.ProviderStatus `json:"status"`
	Command  string                  `json:"command"`
	Options  *command.Options        `json:"options,omitempty"`
}

type ExecuteCommandOutput struct {
	Result *compute.CommandResult `json:"result"`
}

func ExecuteCommand(ctx context.Context, input ExecuteCommandInput) (ExecuteCommandOutput, error) {
	provider, err := validateAndLookupProvider(input.Provider, compute.OperationExec, input.Status)
	if err != nil {
		return ExecuteCommandOutput{}, err
	}
	result, err := provider.ExecuteCommand(ctx, input.Status, input.Command, input.Options)
	if err != nil {
		return ExecuteCommandOutput{}, wrapProviderError(err)
	}
	return ExecuteCommandOutput{Result: result}, nil
}

type SnapshotSandboxInput struct {
	Provider compute.ProviderDetails `json:"provider"`
	Status   *compute.ProviderStatus `json:"status"`
}

type SnapshotSandboxOutput struct {
	SandboxState compute.SandboxPostSnapshotState `json:"sandbox_state"`
	Snapshot     *compute.ProviderSnapshot        `json:"snapshot"`
}

func SnapshotSandbox(ctx context.Context, input SnapshotSandboxInput) (SnapshotSandboxOutput, error) {
	provider, err := validateAndLookupProvider(input.Provider, compute.OperationSnapshot, input.Status)
	if err != nil {
		return SnapshotSandboxOutput{}, err
	}
	state, snapshot, err := provider.Snapshot(ctx, input.Status)
	if err != nil {
		return SnapshotSandboxOutput{}, wrapProviderError(err)
	}
	return SnapshotSandboxOutput{SandboxState: state, Snapshot: snapshot}, nil
}

type StartSandboxFromSnapshotInput struct {
	Provider      compute.ProviderDetails   `json:"provider"`
	TaskQueueName string                    `json:"task_queue_name"`
	Snapshot      *compute.ProviderSnapshot `json:"snapshot"`
}

type StartSandboxFromSnapshotOutput struct {
	Status *compute.ProviderStatus `json:"status"`
}

func StartSandboxFromSnapshot(ctx context.Context, input StartSandboxFromSnapshotInput) (StartSandboxFromSnapshotOutput, error) {
	provider, err := validateAndLookupProvider(input.Provider, compute.OperationRestore)
	if err != nil {
		return StartSandboxFromSnapshotOutput{}, err
	}
	status, err := provider.StartFromSnapshot(ctx, input.TaskQueueName, input.Snapshot)
	if err != nil {
		return StartSandboxFromSnapshotOutput{}, wrapProviderError(err)
	}
	return StartSandboxFromSnapshotOutput{Status: status}, nil
}

type DeleteSnapshotInput struct {
	Provider compute.ProviderDetails   `json:"provider"`
	Snapshot *compute.ProviderSnapshot `json:"snapshot"`
}

func DeleteSnapshot(ctx context.Context, input DeleteSnapshotInput) error {
	provider, err := validateAndLookupProvider(input.Provider, compute.OperationDeleteSnapshot)
	if err != nil {
		return err
	}
	return wrapProviderError(provider.DeleteSnapshot(ctx, input.Snapshot))
}
