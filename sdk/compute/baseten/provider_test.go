package baseten

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/temporal-community/sandbox-orchestration-harness/sdk/command"
	"github.com/temporal-community/sandbox-orchestration-harness/sdk/compute"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
)

// fakeBaseten serves the management API under /v1 and every sandbox under
// /sbx, and returns a provider pointed at it. It answers the token exchange
// itself and checks that sandbox requests carry the token, not the API key.
func fakeBaseten(t *testing.T, config map[string]string, handle func(w http.ResponseWriter, r *http.Request, route string)) (*provider, *httptest.Server) {
	t.Helper()
	t.Setenv("BASETEN_API_KEY", "test-key")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method+" "+r.URL.Path == "POST /v1/token" {
			if r.Header.Get("Authorization") != "Bearer test-key" {
				t.Error("token exchange without the API key")
			}
			fmt.Fprintf(w, `{"token":"test-token","expires_at":%q}`, time.Now().Add(2*time.Hour).Format(time.RFC3339))
			return
		}
		if r.Header.Get("Authorization") != "Bearer test-token" {
			t.Errorf("%s %s without the sandbox token", r.Method, r.URL.Path)
		}
		handle(w, r, r.Method+" "+r.URL.Path)
	}))
	t.Cleanup(server.Close)
	p, err := newProvider(config, server.URL)
	if err != nil {
		t.Fatal(err)
	}
	return p.(*provider), server
}

func sandboxJSON(server *httptest.Server, name, status string) string {
	return fmt.Sprintf(`{"name":%q,"url":%q,"status":%q}`, name, server.URL+"/sbx", status)
}

// runActivity runs exec as the activity of a workflow, retried by Temporal.
func runActivity(t *testing.T, exec func(context.Context) (*compute.CommandResult, error)) (*compute.CommandResult, error) {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.SetTestTimeout(5 * time.Minute)
	env.RegisterActivityWithOptions(exec, activity.RegisterOptions{Name: "exec"})
	env.RegisterWorkflowWithOptions(func(ctx workflow.Context) (*compute.CommandResult, error) {
		ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			StartToCloseTimeout: 2 * time.Minute,
			RetryPolicy:         &temporal.RetryPolicy{InitialInterval: time.Millisecond, MaximumAttempts: 3},
		})
		var result *compute.CommandResult
		err := workflow.ExecuteActivity(ctx, "exec").Get(ctx, &result)
		return result, err
	}, workflow.RegisterOptions{Name: "exec"})
	env.ExecuteWorkflow("exec")
	if err := env.GetWorkflowError(); err != nil {
		return nil, err
	}
	var result *compute.CommandResult
	if err := env.GetWorkflowResult(&result); err != nil {
		t.Fatal(err)
	}
	return result, nil
}

// isFinal reports whether Temporal will not retry err.
func isFinal(err error, errType string) bool {
	var e *temporal.ApplicationError
	return errors.As(err, &e) && e.NonRetryable() && e.Type() == errType
}

func TestLifecycle(t *testing.T) {
	calls := []string{}
	var created, execed map[string]any
	var stdinCalls []string
	var server *httptest.Server
	p, server := fakeBaseten(t, map[string]string{"image": "baseten/node:latest", "memory-mb": "2048", "region": "us-pdx-1"}, func(w http.ResponseWriter, r *http.Request, route string) {
		calls = append(calls, route)
		name := strings.TrimPrefix(r.URL.Path, "/v1/sandboxes/instances/")
		switch {
		case route == "POST /v1/sandboxes/instances":
			_ = json.NewDecoder(r.Body).Decode(&created)
			w.WriteHeader(http.StatusCreated)
			fmt.Fprint(w, sandboxJSON(server, created["name"].(string), "DEPLOYING"))
		case route == "GET /v1/sandboxes/instances/"+name:
			fmt.Fprint(w, sandboxJSON(server, name, "DEPLOYED"))
		case route == "POST /sbx/process":
			execed = nil
			_ = json.NewDecoder(r.Body).Decode(&execed)
			fmt.Fprint(w, `{"name":"proc-1","status":"running","pid":"1","command":"exit 7"}`)
		case route == "GET /sbx/process/proc-1":
			fmt.Fprint(w, `{"name":"proc-1","status":"completed","exitCode":7,"stdout":"hel","stderr":"oo"}`)
		case route == "GET /sbx/process/proc-1/logs":
			fmt.Fprint(w, `{"stdout":"hello","stderr":"oops","logs":"hellooops"}`)
		case route == "POST /sbx/process/proc-1/stdin" || route == "DELETE /sbx/process/proc-1/stdin":
			body, _ := io.ReadAll(r.Body)
			stdinCalls = append(stdinCalls, route+" "+string(body))
			fmt.Fprint(w, `{"message":"ok"}`)
		case route == "DELETE /v1/sandboxes/instances/"+name:
			w.WriteHeader(http.StatusNotFound)
			fmt.Fprint(w, `{"error":"not_found","message":"sandbox not found"}`)
		default:
			t.Errorf("unexpected request %s", route)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	if !compute.IsRegistered(providerType) {
		t.Fatal("provider not registered")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	status, err := p.Start(ctx, "queue-1")
	if err != nil || !strings.HasPrefix(status.InstanceID, "temporal-") {
		t.Fatalf("start: %v %v", status, err)
	}
	envs := map[string]any{}
	for _, env := range created["envs"].([]any) {
		env := env.(map[string]any)
		envs[env["name"].(string)] = env["value"]
	}
	if created["create_if_not_exists"] != true || created["image"] != "baseten/node:latest" || created["memory"] != float64(2048) ||
		created["region"] != "us-pdx-1" || envs["TEMPORAL_TASK_QUEUE"] != "queue-1" || envs["SANDBOX_DISABLE_PROCESS_LOGGING"] != "true" ||
		created["labels"].(map[string]any)["temporal-harness"] != "baseten" {
		t.Fatalf("create request: %v", created)
	}
	result, err := p.ExecuteCommand(ctx, status, "exit 7", nil)
	if err != nil || result.ExitCode != 7 || result.Stdout != "hello" || result.Stderr != "oops" {
		t.Fatalf("exec: %v %v", result, err)
	}
	if execed["command"] != "exit 7" || execed["keepAlive"] != true || execed["timeout"].(float64) < 50 || execed["workingDir"] != nil || execed["env"] != nil {
		t.Fatalf("exec request: %v", execed)
	}
	if _, err := p.ExecuteCommand(ctx, status, "exit 7", &command.Options{WorkingDirectory: "/work"}); err != nil || execed["workingDir"] != "/work" {
		t.Fatalf("exec with working directory: %v %v", execed, err)
	}
	if _, err := p.ExecuteCommand(ctx, status, "exit 7", &command.Options{Env: map[string]string{"FOO": "bar"}}); err != nil {
		t.Fatal(err)
	}
	if env, _ := execed["env"].(map[string]any); len(env) != 1 || env["FOO"] != "bar" || execed["workingDir"] != nil {
		t.Fatalf("exec with env: %v", execed)
	}
	if execed["stdin"] != nil || len(stdinCalls) != 0 {
		t.Fatalf("stdin without the option: %v %v", execed, stdinCalls)
	}
	stdin := []byte("a\x00b\n")
	if _, err := p.ExecuteCommand(ctx, status, "cat", &command.Options{Stdin: stdin}); err != nil || execed["stdin"] != true {
		t.Fatalf("exec with stdin: %v %v", execed, err)
	}
	if want := []string{"POST /sbx/process/proc-1/stdin a\x00b\n", "DELETE /sbx/process/proc-1/stdin "}; !slices.Equal(stdinCalls, want) {
		t.Fatalf("stdin calls = %q, want %q", stdinCalls, want)
	}
	stdinCalls = nil
	if _, err := p.ExecuteCommand(ctx, status, "cat", &command.Options{Stdin: []byte{}}); err != nil || execed["stdin"] != true {
		t.Fatalf("exec with empty stdin: %v %v", execed, err)
	}
	if want := []string{"DELETE /sbx/process/proc-1/stdin "}; !slices.Equal(stdinCalls, want) {
		t.Fatalf("empty stdin calls = %q, want %q", stdinCalls, want)
	}
	// No standby API: the workflow must not count the sandbox as suspended.
	if err := p.Suspend(ctx, status); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatal(err)
	}
	if err := p.Resume(ctx, status); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatal(err)
	}
	// Deleting what is already gone succeeds, so retried cleanup is safe.
	if err := p.Stop(ctx, status); err != nil {
		t.Fatal(err)
	}
	if len(calls) != 26 {
		t.Fatalf("unexpected calls: %v", calls)
	}
	if _, _, err := p.Snapshot(ctx, status); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("snapshot: %v", err)
	}
	if _, err := p.StartFromSnapshot(ctx, "queue-2", &compute.ProviderSnapshot{SnapshotID: "s"}); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("start from snapshot: %v", err)
	}
	if err := p.DeleteSnapshot(ctx, &compute.ProviderSnapshot{SnapshotID: "s"}); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("delete snapshot: %v", err)
	}
}

func TestCommandRunsOncePerActivity(t *testing.T) {
	var name string
	posts, polls, attempts := 0, 0, 0
	var server *httptest.Server
	p, server := fakeBaseten(t, nil, func(w http.ResponseWriter, r *http.Request, route string) {
		switch {
		case route == "GET /v1/sandboxes/instances/temporal-1":
			fmt.Fprint(w, sandboxJSON(server, "temporal-1", "DEPLOYED"))
		case route == "POST /sbx/process":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			posts++
			name, _ = body["name"].(string)
			// The command starts, but its response is lost.
			w.WriteHeader(http.StatusBadGateway)
			fmt.Fprint(w, `{"error":"bad gateway"}`)
		case name != "" && route == "GET /sbx/process/"+name+"/logs":
			fmt.Fprint(w, `{"stdout":"deployed","stderr":""}`)
		case name != "" && route == "GET /sbx/process/"+name:
			switch polls++; polls {
			case 2:
				// The first attempt fails with an error Temporal retries while
				// the command keeps running.
				w.WriteHeader(http.StatusConflict)
				fmt.Fprint(w, `{"error":"conflict"}`)
			case 4:
				fmt.Fprintf(w, `{"name":%q,"status":"completed","exitCode":3}`, name)
			default:
				fmt.Fprintf(w, `{"name":%q,"status":"running"}`, name)
			}
		case strings.HasPrefix(route, "GET /sbx/process/"):
			w.WriteHeader(http.StatusNotFound)
			fmt.Fprint(w, `{"error":"process not found"}`)
		default:
			t.Errorf("unexpected request %s", route)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	result, err := runActivity(t, func(ctx context.Context) (*compute.CommandResult, error) {
		attempts++
		return p.ExecuteCommand(ctx, &compute.ProviderStatus{InstanceID: "temporal-1"}, "make deploy", nil)
	})
	if err != nil || result.ExitCode != 3 || result.Stdout != "deployed" || attempts != 2 || posts != 1 || !strings.HasPrefix(name, "temporal-") {
		t.Fatalf("command must run once across attempts: attempts=%d posts=%d name=%q result=%+v err=%v", attempts, posts, name, result, err)
	}
}

func TestStdinWrittenOnlyByStartingAttempt(t *testing.T) {
	var stdinCalls []string
	polls := 0
	var name string
	var server *httptest.Server
	p, server := fakeBaseten(t, nil, func(w http.ResponseWriter, r *http.Request, route string) {
		switch {
		case route == "GET /v1/sandboxes/instances/temporal-1":
			fmt.Fprint(w, sandboxJSON(server, "temporal-1", "DEPLOYED"))
		case route == "POST /sbx/process":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			name, _ = body["name"].(string)
			if body["stdin"] != true {
				t.Errorf("exec request without stdin: %v", body)
			}
			fmt.Fprintf(w, `{"name":%q,"status":"running"}`, name)
		case name != "" && (route == "POST /sbx/process/"+name+"/stdin" || route == "DELETE /sbx/process/"+name+"/stdin"):
			body, _ := io.ReadAll(r.Body)
			stdinCalls = append(stdinCalls, strings.Replace(route, name, "NAME", 1)+" "+string(body))
			fmt.Fprint(w, `{"message":"ok"}`)
		case name != "" && route == "GET /sbx/process/"+name+"/logs":
			fmt.Fprint(w, `{"stdout":"ok","stderr":""}`)
		case name != "" && route == "GET /sbx/process/"+name:
			// The first attempt fails after it started the command.
			if polls++; polls == 1 {
				w.WriteHeader(http.StatusConflict)
				fmt.Fprint(w, `{"error":"conflict"}`)
				return
			}
			fmt.Fprintf(w, `{"name":%q,"status":"completed","exitCode":0}`, name)
		case strings.HasPrefix(route, "GET /sbx/process/"):
			w.WriteHeader(http.StatusNotFound)
			fmt.Fprint(w, `{"error":"process not found"}`)
		default:
			t.Errorf("unexpected request %s", route)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	attempts := 0
	result, err := runActivity(t, func(ctx context.Context) (*compute.CommandResult, error) {
		attempts++
		return p.ExecuteCommand(ctx, &compute.ProviderStatus{InstanceID: "temporal-1"}, "cat", &command.Options{Stdin: []byte("hello")})
	})
	if err != nil || result.Stdout != "ok" || attempts != 2 {
		t.Fatalf("attempts=%d result=%+v err=%v", attempts, result, err)
	}
	if want := []string{"POST /sbx/process/NAME/stdin hello", "DELETE /sbx/process/NAME/stdin "}; !slices.Equal(stdinCalls, want) {
		t.Fatalf("stdin calls = %q, want %q", stdinCalls, want)
	}
}

func TestNothingRepeatedOrPartial(t *testing.T) {
	outputs := map[string]string{
		"yes | head -c 10000000": truncated + "\n...the tail",
		// 600 KB of output that JSON escapes to 3.6 MB.
		"cat page.html": strings.Repeat("<p>", 200_000),
	}
	var commands []string
	polls := 0
	var server *httptest.Server
	p, server := fakeBaseten(t, nil, func(w http.ResponseWriter, r *http.Request, route string) {
		process := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/sbx/process/proc-"), "/logs")
		command := ""
		if i, err := strconv.Atoi(process); err == nil && i <= len(commands) {
			command = commands[i-1]
		}
		switch {
		case route == "GET /v1/sandboxes/instances/temporal-1":
			fmt.Fprint(w, sandboxJSON(server, "temporal-1", "DEPLOYED"))
		case route == "POST /sbx/process":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if _, named := body["name"]; named {
				t.Error("named a process outside an activity")
			}
			commands = append(commands, body["command"].(string))
			// The first command may have started before its response was lost.
			if len(commands) == 1 {
				w.WriteHeader(http.StatusBadGateway)
				fmt.Fprint(w, `{"error":"bad gateway"}`)
				return
			}
			fmt.Fprintf(w, `{"name":"proc-%d","status":"running"}`, len(commands))
		case strings.HasSuffix(route, "/logs"):
			fmt.Fprintf(w, `{"stdout":%q,"stderr":""}`, outputs[command])
		case command == "sleep 900":
			fmt.Fprint(w, `{"status":"killed","exitCode":-1}`)
		case strings.HasPrefix(route, "GET /sbx/process/"):
			if polls++; polls == 1 {
				fmt.Fprint(w, `{"status":"running"}`)
				return
			}
			fmt.Fprint(w, `{"status":"completed","exitCode":0}`)
		default:
			t.Errorf("unexpected request %s", route)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	status := &compute.ProviderStatus{InstanceID: "temporal-1"}
	if _, err := p.ExecuteCommand(ctx, status, "make deploy", nil); err == nil || len(commands) != 1 {
		t.Fatalf("command must be sent once and left to Temporal's retry: commands=%v err=%v", commands, err)
	}
	if result, err := p.ExecuteCommand(ctx, status, "yes | head -c 10000000", nil); !isFinal(err, "OutputTooLarge") || !strings.Contains(err.Error(), "truncated") || polls != 2 {
		t.Fatalf("truncated output returned: polls=%d result=%+v err=%v", polls, result, err)
	}
	if result, err := p.ExecuteCommand(ctx, status, "cat page.html", nil); !isFinal(err, "OutputTooLarge") || !strings.Contains(err.Error(), "limit") {
		t.Fatalf("output over Temporal's payload limit returned: result=%t err=%v", result != nil, err)
	}
	if result, err := p.ExecuteCommand(ctx, status, "sleep 900", nil); !isFinal(err, "CommandKilled") {
		t.Fatalf("killed command returned or left to retry: result=%+v err=%v", result, err)
	}
}

func TestRejectedCredentialsAreFinal(t *testing.T) {
	t.Setenv("BASETEN_API_KEY", "bad-key")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method+" "+r.URL.Path != "POST /v1/token" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		fmt.Fprint(w, `{"error":"unauthorized","message":"Invalid API key"}`)
	}))
	defer server.Close()
	p, err := newProvider(nil, server.URL)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := p.Start(ctx, "queue-1"); !isFinal(err, "Unauthorized") {
		t.Fatalf("start with a rejected key left to retry: %v", err)
	}
	if _, err := p.ExecuteCommand(ctx, &compute.ProviderStatus{InstanceID: "temporal-1"}, "true", nil); !isFinal(err, "Unauthorized") {
		t.Fatalf("command with a rejected key left to retry: %v", err)
	}
}

func TestFailedSandbox(t *testing.T) {
	var server *httptest.Server
	deleted := false
	p, server := fakeBaseten(t, map[string]string{"team-id": "team-1"}, func(w http.ResponseWriter, r *http.Request, route string) {
		if r.URL.Query().Get("team_id") != "team-1" {
			t.Errorf("request without the team %s?%s", route, r.URL.RawQuery)
		}
		switch route {
		case "POST /v1/sandboxes/instances":
			w.WriteHeader(http.StatusCreated)
			fmt.Fprint(w, sandboxJSON(server, "temporal-1", "FAILED"))
		case "DELETE /v1/sandboxes/instances/temporal-1":
			deleted = true
			w.WriteHeader(http.StatusAccepted)
			fmt.Fprint(w, sandboxJSON(server, "temporal-1", "DELETING"))
		default:
			t.Errorf("unexpected request %s", route)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	if status, err := p.Start(context.Background(), "queue-1"); !isFinal(err, "SandboxFailed") || !deleted {
		t.Fatalf("failed sandbox returned, left to retry or kept: deleted=%t status=%v err=%v", deleted, status, err)
	}
}

func TestRejectedRequestsAreFinal(t *testing.T) {
	p, _ := fakeBaseten(t, map[string]string{"image": "no/such-image"}, func(w http.ResponseWriter, r *http.Request, route string) {
		switch route {
		case "POST /v1/sandboxes/instances":
			w.WriteHeader(http.StatusBadRequest)
			fmt.Fprint(w, `{"error":"bad_request","message":"unknown image"}`)
		default:
			w.WriteHeader(http.StatusNotFound)
			fmt.Fprint(w, `{"error":"not_found","message":"sandbox not found"}`)
		}
	})
	ctx := context.Background()
	if _, err := p.Start(ctx, "queue-1"); !isFinal(err, "InvalidRequest") {
		t.Fatalf("start with a bad image left to retry: %v", err)
	}
	if _, err := p.ExecuteCommand(ctx, &compute.ProviderStatus{InstanceID: "temporal-gone"}, "true", nil); !isFinal(err, "NotFound") {
		t.Fatalf("command in a missing sandbox left to retry: %v", err)
	}
	if err := p.Stop(ctx, &compute.ProviderStatus{InstanceID: "temporal-gone"}); err != nil {
		t.Fatalf("stopping a missing sandbox: %v", err)
	}
}

func TestInvalidConfigAndCredentialIsolation(t *testing.T) {
	t.Setenv("BASETEN_API_KEY", "")
	if _, err := New(nil); err == nil {
		t.Fatal("accepted a worker without an API key")
	}
	t.Setenv("BASETEN_API_KEY", "secret-from-worker")
	if _, err := New(map[string]string{"memory-mb": "-1"}); err == nil {
		t.Fatal("accepted invalid memory-mb")
	}
	p, err := New(nil)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(fmt.Sprintf("%v %+v", p, p), "secret-from-worker") {
		t.Fatal("provider prints API key")
	}
	if _, err := p.Start(context.Background(), ""); err == nil {
		t.Fatal("empty task queue accepted")
	}
}

func TestExecuteCommandRefusesArgs(t *testing.T) {
	_, err := (&provider{}).ExecuteCommand(context.Background(), &compute.ProviderStatus{}, "ls", &command.Options{Args: []string{"-l"}})
	var unsupported *compute.UnsupportedError
	if !errors.As(err, &unsupported) || !slices.Equal(unsupported.Options, []string{"args"}) {
		t.Fatalf("err = %v, want unsupported args", err)
	}
}

func TestStdinFailures(t *testing.T) {
	for _, test := range []struct {
		name       string
		execLost   bool   // the first exec response is lost after the process starts
		stdinFails int    // status returned by the stdin write, if any
		afterWrite string // process status reported after a failed write
		wantErr    string // ApplicationError type, or "" for success
		wantKill   bool
		wantStdin  int // stdin writes received
	}{
		{name: "exec response lost", execLost: true, wantErr: compute.ErrorTypeCommandOutcomeUnknown, wantKill: true},
		{name: "write fails while running", stdinFails: http.StatusServiceUnavailable, afterWrite: "running", wantErr: compute.ErrorTypeCommandOutcomeUnknown, wantKill: true, wantStdin: 1},
		{name: "write fails after exit", stdinFails: http.StatusConflict, afterWrite: "completed", wantStdin: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			var name string
			started, killed, stdinWrites, execs := false, false, 0, 0
			var server *httptest.Server
			p, server := fakeBaseten(t, nil, func(w http.ResponseWriter, r *http.Request, route string) {
				switch {
				case route == "GET /v1/sandboxes/instances/temporal-1":
					fmt.Fprint(w, sandboxJSON(server, "temporal-1", "DEPLOYED"))
				case route == "POST /sbx/process":
					var body map[string]any
					_ = json.NewDecoder(r.Body).Decode(&body)
					name, _ = body["name"].(string)
					started = true
					if execs++; test.execLost && execs == 1 {
						w.WriteHeader(http.StatusBadGateway)
						fmt.Fprint(w, `{"error":"bad gateway"}`)
						return
					}
					fmt.Fprintf(w, `{"name":%q,"status":"running"}`, name)
				case started && route == "POST /sbx/process/"+name+"/stdin":
					stdinWrites++
					if test.stdinFails != 0 {
						w.WriteHeader(test.stdinFails)
						fmt.Fprint(w, `{"error":"stdin"}`)
						return
					}
					fmt.Fprint(w, `{"message":"ok"}`)
				case started && route == "DELETE /sbx/process/"+name+"/stdin":
					fmt.Fprint(w, `{"message":"ok"}`)
				case started && route == "DELETE /sbx/process/"+name+"/kill":
					killed = true
					fmt.Fprint(w, `{"message":"ok"}`)
				case started && route == "GET /sbx/process/"+name+"/logs":
					fmt.Fprint(w, `{"stdout":"ok","stderr":""}`)
				case started && route == "GET /sbx/process/"+name:
					status := "completed"
					if test.afterWrite != "" && stdinWrites > 0 {
						status = test.afterWrite
					}
					if killed {
						status = "killed"
					}
					fmt.Fprintf(w, `{"name":%q,"status":%q,"exitCode":0}`, name, status)
				case strings.HasPrefix(route, "GET /sbx/process/"):
					w.WriteHeader(http.StatusNotFound)
					fmt.Fprint(w, `{"error":"process not found"}`)
				default:
					t.Errorf("unexpected request %s", route)
					w.WriteHeader(http.StatusNotFound)
				}
			})
			result, err := runActivity(t, func(ctx context.Context) (*compute.CommandResult, error) {
				return p.ExecuteCommand(ctx, &compute.ProviderStatus{InstanceID: "temporal-1"}, "cat", &command.Options{Stdin: []byte("hello")})
			})
			if test.wantErr == "" {
				if err != nil || result.Stdout != "ok" {
					t.Fatalf("result = %+v, err = %v", result, err)
				}
			} else if !isFinal(err, test.wantErr) {
				t.Fatalf("err = %v, want final %s", err, test.wantErr)
			}
			if killed != test.wantKill || stdinWrites != test.wantStdin || execs != 1 {
				t.Fatalf("killed = %v, stdin writes = %d, execs = %d", killed, stdinWrites, execs)
			}
		})
	}
}
