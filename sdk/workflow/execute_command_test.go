package workflow

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/temporal-community/sandbox-orchestration-harness/sdk/command"
	"github.com/temporal-community/sandbox-orchestration-harness/sdk/compute"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	temporalworkflow "go.temporal.io/sdk/workflow"
)

func runningController(idle time.Duration) *sandboxWorkflow {
	return &sandboxWorkflow{
		lifecycle: sandboxRunning,
		state: SandboxLocalState{
			ComputeProvider: &compute.ProviderDetails{Type: "synthetic"},
			Status:          &compute.ProviderStatus{InstanceID: "instance"},
			IdleTimeout:     idle,
		},
	}
}

func TestExecuteCommandRejectsInvalidWorkingDirectory(t *testing.T) {
	s := runningController(compute.NoIdleTimeout)
	for _, dir := range []string{"work", "/work\x00"} {
		err := s.validateExecuteCommand(SandboxExecuteCommandInput{Command: "ls", Options: &command.Options{WorkingDirectory: dir}})
		var app *temporal.ApplicationError
		if !errors.As(err, &app) || app.Type() != "InvalidArgument" {
			t.Errorf("working directory %q: err = %v, want InvalidArgument", dir, err)
		}
	}
	if err := s.validateExecuteCommand(SandboxExecuteCommandInput{Command: "ls", Options: &command.Options{WorkingDirectory: "/work"}}); err != nil {
		t.Errorf("absolute working directory: %v", err)
	}
}

func TestExecuteCommandRejectsInvalidEnv(t *testing.T) {
	s := runningController(compute.NoIdleTimeout)
	for _, key := range []string{"", "1FOO", "FOO-BAR"} {
		err := s.validateExecuteCommand(SandboxExecuteCommandInput{Command: "ls", Options: &command.Options{Env: map[string]string{key: "v"}}})
		var app *temporal.ApplicationError
		if !errors.As(err, &app) || app.Type() != "InvalidArgument" {
			t.Errorf("env key %q: err = %v, want InvalidArgument", key, err)
		}
	}
	if err := s.validateExecuteCommand(SandboxExecuteCommandInput{Command: "ls", Options: &command.Options{Env: map[string]string{"FOO": ""}}}); err != nil {
		t.Errorf("valid env: %v", err)
	}
}

func TestFailedCommandRestartsIdleTimer(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.OnActivity(ExecuteCommand, mock.Anything, mock.Anything).
		Return(ExecuteCommandOutput{}, temporal.NewNonRetryableApplicationError("refused", compute.ErrorTypeUnsupported, nil)).Once()
	env.OnActivity(SuspendSandbox, mock.Anything, mock.Anything).Return(nil).Once()
	env.ExecuteWorkflow(func(ctx temporalworkflow.Context) error {
		s := runningController(time.Minute)
		if _, err := s.handleExecuteCommand(ctx, SandboxExecuteCommandInput{Command: "ls"}); err == nil {
			return errors.New("command unexpectedly succeeded")
		}
		if err := temporalworkflow.Sleep(ctx, 2*time.Minute); err != nil {
			return err
		}
		if s.lifecycle != sandboxSuspended {
			return errors.New("sandbox not idle-suspended after a failed command")
		}
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	env.AssertExpectations(t)
}
