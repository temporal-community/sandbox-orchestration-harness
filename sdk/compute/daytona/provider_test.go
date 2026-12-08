package daytona

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/temporal-community/sandbox-orchestration-harness/sdk/command"
	"github.com/temporal-community/sandbox-orchestration-harness/sdk/compute"
)

func TestExecuteCommandRefusesStdin(t *testing.T) {
	_, err := (&daytonaProvider{}).ExecuteCommand(context.Background(), &compute.ProviderStatus{}, "ls", &command.Options{Stdin: []byte("in")})
	var unsupported *compute.UnsupportedError
	if !errors.As(err, &unsupported) || !slices.Equal(unsupported.Options, []string{"stdin"}) {
		t.Fatalf("err = %v, want unsupported stdin", err)
	}
}

func TestExecuteCommandRefusesArgs(t *testing.T) {
	_, err := (&daytonaProvider{}).ExecuteCommand(context.Background(), &compute.ProviderStatus{}, "ls", &command.Options{Args: []string{"-l"}})
	var unsupported *compute.UnsupportedError
	if !errors.As(err, &unsupported) || !slices.Equal(unsupported.Options, []string{"args"}) {
		t.Fatalf("err = %v, want unsupported args", err)
	}
}
