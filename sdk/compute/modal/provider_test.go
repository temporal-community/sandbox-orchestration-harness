package modal

import (
	"errors"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestParseLifetime(t *testing.T) {
	for _, test := range []struct {
		value string
		want  time.Duration
		valid bool
	}{
		{value: "", want: defaultLifetime, valid: true},
		{value: "1h", want: time.Hour, valid: true},
		{value: "90m", want: 90 * time.Minute, valid: true},
		{value: "0s"},
		{value: "-5m"},
		{value: "1.5s"},
		{value: "3600"},
	} {
		got, err := parseLifetime(test.value)
		if (err == nil) != test.valid || got != test.want {
			t.Errorf("parseLifetime(%q) = %v, %v; want %v, valid %v", test.value, got, err, test.want, test.valid)
		}
	}
}

func TestExitedEarly(t *testing.T) {
	for _, test := range []struct {
		err  error
		want bool
	}{
		{err: status.Error(codes.FailedPrecondition, "exited"), want: true},
		{err: status.Error(codes.Aborted, "exited"), want: true},
		{err: status.Error(codes.Unavailable, "down")},
		{err: errors.New("plain")},
	} {
		if got := exitedEarly(test.err); got != test.want {
			t.Errorf("exitedEarly(%v) = %v, want %v", test.err, got, test.want)
		}
	}
}
