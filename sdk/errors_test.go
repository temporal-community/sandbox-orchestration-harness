package sandbox

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/temporal-community/sandbox-orchestration-harness/sdk/compute"
	"go.temporal.io/sdk/temporal"
)

// encoded returns err as a worker receives it from the server.
func encoded(err error) error {
	converter := temporal.GetDefaultFailureConverter()
	return converter.FailureToError(converter.ErrorToFailure(err))
}

func TestAsUnsupported(t *testing.T) {
	want := compute.UnsupportedError{Operation: compute.OperationExec, Options: []string{"working_directory"}, Reason: "no working directory"}
	refusal := temporal.NewNonRetryableApplicationError(want.Error(), compute.ErrorTypeUnsupported, nil, want)
	noReason := compute.UnsupportedError{Operation: compute.OperationSnapshot}
	for _, test := range []struct {
		name string
		err  error
		want *compute.UnsupportedError
	}{
		{name: "direct", err: &want, want: &want},
		{name: "application error", err: refusal, want: &want},
		{name: "rewrapped by update", err: wrapUpdateError(refusal), want: &want},
		{name: "encoded", err: encoded(refusal), want: &want},
		{name: "encoded and rewrapped by update", err: encoded(wrapUpdateError(encoded(refusal))), want: &want},
		{name: "encoded without reason", err: encoded(temporal.NewNonRetryableApplicationError(noReason.Error(), compute.ErrorTypeUnsupported, nil, noReason)), want: &noReason},
		{name: "no details", err: temporal.NewNonRetryableApplicationError("refused", compute.ErrorTypeUnsupported, nil), want: &compute.UnsupportedError{Reason: "refused"}},
		{name: "other type", err: temporal.NewNonRetryableApplicationError("gone", "SandboxNotFound", nil)},
		{name: "plain error", err: errors.New("boom")},
		{name: "nil"},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, ok := AsUnsupported(test.err)
			if test.want == nil {
				if ok {
					t.Fatalf("AsUnsupported = %+v, want no match", got)
				}
				return
			}
			if !ok || !reflect.DeepEqual(*got, *test.want) {
				t.Fatalf("AsUnsupported = %+v, %v; want %+v", got, ok, *test.want)
			}
		})
	}
}

func TestWrapUpdateErrorKeepsMessageOnce(t *testing.T) {
	refusal := temporal.NewNonRetryableApplicationError("refused", compute.ErrorTypeUnsupported, nil, compute.UnsupportedError{Reason: "refused"})
	other := temporal.NewApplicationError("gone", "Other", errors.New("cause"))
	for _, err := range []error{refusal, other} {
		got := encoded(wrapUpdateError(encoded(err))).Error()
		if want := encoded(err).Error(); strings.Count(got, "refused")+strings.Count(got, "gone") != 1 || !strings.Contains(got, "retryable: false") {
			t.Errorf("caller sees %q, from %q", got, want)
		}
	}
}
