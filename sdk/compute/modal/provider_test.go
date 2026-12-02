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
		{value: "24h", want: 24 * time.Hour, valid: true},
		{value: "24h1s"},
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

type fakeStdin struct {
	writeErr error
	written  []byte
	closed   bool
}

func (f *fakeStdin) Write(p []byte) (int, error) {
	if f.writeErr != nil {
		return 0, f.writeErr
	}
	f.written = append(f.written, p...)
	return len(p), nil
}

func (f *fakeStdin) Close() error {
	f.closed = true
	return nil
}

func TestWriteStdinAlwaysCloses(t *testing.T) {
	for _, test := range []struct {
		name     string
		data     []byte
		writeErr error
	}{
		{name: "no stdin"},
		{name: "data", data: []byte("abc")},
		{name: "failed write", data: []byte("abc"), writeErr: errors.New("boom")},
	} {
		stdin := &fakeStdin{writeErr: test.writeErr}
		err := writeStdin(stdin, test.data)
		if !errors.Is(err, test.writeErr) || !stdin.closed {
			t.Errorf("%s: err = %v, closed = %v", test.name, err, stdin.closed)
		}
		if test.writeErr == nil && string(stdin.written) != string(test.data) {
			t.Errorf("%s: wrote %q", test.name, stdin.written)
		}
	}
}
