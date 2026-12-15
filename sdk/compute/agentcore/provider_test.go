package agentcore

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/temporal-community/sandbox-orchestration-harness/sdk/command"
	"github.com/temporal-community/sandbox-orchestration-harness/sdk/compute"
)

func TestExecuteCommandRefusesWorkingDirectory(t *testing.T) {
	_, err := (&agentCoreRuntimeProvider{}).ExecuteCommand(context.Background(), &compute.ProviderStatus{}, "ls", &command.Options{WorkingDirectory: "/work"})
	var unsupported *compute.UnsupportedError
	if !errors.As(err, &unsupported) || !slices.Equal(unsupported.Options, []string{"working_directory"}) {
		t.Fatalf("err = %v, want unsupported working_directory", err)
	}
}

func TestExecuteCommandRefusesEnv(t *testing.T) {
	_, err := (&agentCoreRuntimeProvider{}).ExecuteCommand(context.Background(), &compute.ProviderStatus{}, "ls", &command.Options{Env: map[string]string{"FOO": "bar"}})
	var unsupported *compute.UnsupportedError
	if !errors.As(err, &unsupported) || !slices.Equal(unsupported.Options, []string{"env"}) {
		t.Fatalf("err = %v, want unsupported env", err)
	}
}

func TestExecuteCommandRefusesAllUnsupportedOptions(t *testing.T) {
	_, err := (&agentCoreRuntimeProvider{}).ExecuteCommand(context.Background(), &compute.ProviderStatus{}, "ls", &command.Options{WorkingDirectory: "/work", Env: map[string]string{"FOO": "bar"}})
	var unsupported *compute.UnsupportedError
	if !errors.As(err, &unsupported) || !slices.Equal(unsupported.Options, []string{"env", "working_directory"}) {
		t.Fatalf("err = %v, want unsupported env and working_directory", err)
	}
}

func TestExecuteCommandRefusesStdin(t *testing.T) {
	_, err := (&agentCoreRuntimeProvider{}).ExecuteCommand(context.Background(), &compute.ProviderStatus{}, "ls", &command.Options{Stdin: []byte("in")})
	var unsupported *compute.UnsupportedError
	if !errors.As(err, &unsupported) || !slices.Equal(unsupported.Options, []string{"stdin"}) {
		t.Fatalf("err = %v, want unsupported stdin", err)
	}
}

func TestExecuteCommandRefusesArgs(t *testing.T) {
	_, err := (&agentCoreRuntimeProvider{}).ExecuteCommand(context.Background(), &compute.ProviderStatus{}, "ls", &command.Options{Args: []string{"-l"}})
	var unsupported *compute.UnsupportedError
	if !errors.As(err, &unsupported) || !slices.Equal(unsupported.Options, []string{"args"}) {
		t.Fatalf("err = %v, want unsupported args", err)
	}
}
