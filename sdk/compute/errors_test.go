package compute_test

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/temporal-community/sandbox-orchestration-harness/sdk/command"
	"github.com/temporal-community/sandbox-orchestration-harness/sdk/compute"
)

func TestUnsupportedError(t *testing.T) {
	for _, test := range []struct {
		name string
		err  error
		want string
	}{
		{name: "option", err: &compute.UnsupportedError{Operation: compute.OperationExec, Options: []string{"working_directory"}, Provider: compute.ProviderTypeAgentCoreRuntime}, want: `exec option "working_directory" is not supported by aws-agentcore-runtime`},
		{name: "options", err: &compute.UnsupportedError{Operation: compute.OperationExec, Options: []string{"working_directory", "env"}}, want: `exec options "working_directory", "env" are not supported`},
		{name: "provider and reason", err: &compute.UnsupportedError{Operation: compute.OperationSnapshot, Provider: compute.ProviderTypeBlaxel, Reason: "feature is not enabled"}, want: "snapshot is not supported by blaxel: feature is not enabled"},
		{name: "operation", err: &compute.UnsupportedError{Operation: compute.OperationSnapshot}, want: "snapshot is not supported"},
		{name: "reason only", err: &compute.UnsupportedError{Reason: "fresh lifecycle"}, want: "not supported: fresh lifecycle"},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := test.err.Error(); got != test.want {
				t.Fatalf("Error() = %q, want %q", got, test.want)
			}
			wrapped := fmt.Errorf("provider: %w", test.err)
			if !errors.Is(wrapped, errors.ErrUnsupported) {
				t.Fatal("UnsupportedError does not match errors.ErrUnsupported")
			}
			var unsupported *compute.UnsupportedError
			if !errors.As(wrapped, &unsupported) || unsupported != test.err {
				t.Fatal("errors.As did not find the UnsupportedError")
			}
		})
	}
}

func TestRefuseCommandOptions(t *testing.T) {
	options := &command.Options{WorkingDirectory: "/work", Env: map[string]string{"FOO": "bar"}}
	if err := compute.RefuseCommandOptions(nil, compute.ProviderTypeModal, command.OptionEnv); err != nil {
		t.Fatalf("nil options: %v", err)
	}
	if err := compute.RefuseCommandOptions(&command.Options{WorkingDirectory: "/work"}, compute.ProviderTypeModal, command.OptionEnv); err != nil {
		t.Fatalf("unrefused option: %v", err)
	}
	var unsupported *compute.UnsupportedError
	err := compute.RefuseCommandOptions(options, compute.ProviderTypeModal, command.OptionWorkingDirectory, command.OptionEnv)
	if !errors.As(err, &unsupported) || unsupported.Operation != compute.OperationExec || unsupported.Provider != compute.ProviderTypeModal || !slices.Equal(unsupported.Options, []string{"working_directory", "env"}) {
		t.Fatalf("err = %v, want both options refused", err)
	}
}
