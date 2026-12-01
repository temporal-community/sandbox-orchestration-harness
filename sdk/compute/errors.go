package compute

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/temporal-community/sandbox-orchestration-harness/sdk/command"
)

// ErrorTypeUnsupported is the ApplicationError type for an UnsupportedError.
const ErrorTypeUnsupported = "Unsupported"

// UnsupportedError reports an operation or options the provider or policy refuses.
type UnsupportedError struct {
	// Operation is the refused operation.
	Operation Operation `json:"operation,omitempty"`
	// Options are the refused options' names, such as "working_directory".
	Options []string `json:"options,omitempty"`
	// Provider is the provider that refused.
	Provider ProviderType `json:"provider,omitempty"`
	// Reason explains the refusal.
	Reason string `json:"reason,omitempty"`
}

func (e *UnsupportedError) Error() string {
	var msg string
	switch {
	case len(e.Options) == 1:
		msg = fmt.Sprintf("%s option %q is not supported", e.Operation, e.Options[0])
	case len(e.Options) > 1:
		quoted := make([]string, len(e.Options))
		for i, option := range e.Options {
			quoted[i] = fmt.Sprintf("%q", option)
		}
		msg = fmt.Sprintf("%s options %s are not supported", e.Operation, strings.Join(quoted, ", "))
	case e.Operation != "":
		msg = fmt.Sprintf("%s is not supported", e.Operation)
	default:
		msg = "not supported"
	}
	if e.Provider != "" {
		msg += " by " + string(e.Provider)
	}
	if e.Reason != "" {
		msg += ": " + e.Reason
	}
	return msg
}

// Is matches errors.ErrUnsupported.
func (e *UnsupportedError) Is(target error) bool {
	return target == errors.ErrUnsupported
}

// RefuseCommandOptions returns an UnsupportedError naming every option in refused that options sets, or nil.
func RefuseCommandOptions(options *command.Options, provider ProviderType, refused ...string) error {
	var names []string
	for _, name := range options.Set() {
		if slices.Contains(refused, name) {
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		return nil
	}
	return &UnsupportedError{Operation: OperationExec, Options: names, Provider: provider}
}
