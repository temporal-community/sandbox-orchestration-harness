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

// ErrorTypeCommandOutcomeUnknown is the ApplicationError type for a command that may or may not have run, and so is not retried.
const ErrorTypeCommandOutcomeUnknown = "CommandOutcomeUnknown"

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

// RefuseUnsupportedOptions returns an UnsupportedError naming every option that options sets and supported omits, or nil.
func RefuseUnsupportedOptions(options *command.Options, provider ProviderType, supported ...string) error {
	var names []string
	for _, name := range options.Set() {
		if !slices.Contains(supported, name) {
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		return nil
	}
	return &UnsupportedError{Operation: OperationExec, Options: names, Provider: provider}
}
