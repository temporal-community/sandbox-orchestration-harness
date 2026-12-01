package sandbox

import (
	"errors"
	"maps"
	"slices"
	"testing"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
)

func TestWithEnvMergesAndCopies(t *testing.T) {
	first := map[string]string{"A": "1", "B": "2"}
	var c executeCommandConfig
	WithEnv(first)(&c)
	WithEnv(map[string]string{"B": "3", "C": "4"})(&c)
	first["A"] = "changed"
	want := map[string]string{"A": "1", "B": "3", "C": "4"}
	if !maps.Equal(c.options.Env, want) {
		t.Fatalf("env = %v, want %v", c.options.Env, want)
	}
}

func TestWithStdinCopies(t *testing.T) {
	data := []byte("abc")
	var c executeCommandConfig
	WithStdin(data)(&c)
	data[0] = 'x'
	if string(c.options.Stdin) != "abc" {
		t.Fatalf("stdin = %q, want abc", c.options.Stdin)
	}
	var empty executeCommandConfig
	WithStdin([]byte{})(&empty)
	if empty.options.Stdin == nil {
		t.Fatal("empty stdin became nil")
	}
}

func TestWithArgs(t *testing.T) {
	args := []string{"a"}
	var c executeCommandConfig
	WithArgs(args...)(&c)
	args[0] = "x"
	if !slices.Equal(c.options.Args, []string{"a"}) {
		t.Fatalf("args = %q, want [a]", c.options.Args)
	}
	var empty executeCommandConfig
	WithArgs()(&empty)
	if empty.options.Args == nil {
		t.Fatal("empty args became nil")
	}
}

func TestExecuteCommandRejectsInvalidOptionsBeforeScheduling(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, err := (&sandboxBase{sandboxID: "sandbox", activities: &sandboxActivities{}}).ExecuteCommand(ctx, "ls", WithEnv(map[string]string{"K": "\xff"}))
		return err
	})
	var app *temporal.ApplicationError
	if err := env.GetWorkflowError(); !errors.As(err, &app) || app.Type() != "InvalidArgument" || !app.NonRetryable() {
		t.Fatalf("err = %v, want non-retryable InvalidArgument", err)
	}
}
