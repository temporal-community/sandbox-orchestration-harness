package e2b

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"

	"connectrpc.com/connect"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/envd/process"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/envd/process/processconnect"
	"github.com/temporal-community/sandbox-orchestration-harness/sdk/command"
	"github.com/temporal-community/sandbox-orchestration-harness/sdk/compute"
)

// fakeEnvd runs a process that starts as PID 7, then hands the stream to run.
type fakeEnvd struct {
	processconnect.UnimplementedProcessHandler
	run      func(ctx context.Context, send func(*process.ProcessEvent) error) error
	inputErr error // returned by SendInput

	mu      sync.Mutex
	start   *process.StartRequest
	input   []byte
	closed  bool
	signals []process.Signal
	inputs  chan struct{} // receives once per SendInput call
}

func (f *fakeEnvd) Start(ctx context.Context, req *connect.Request[process.StartRequest], stream *connect.ServerStream[process.StartResponse]) error {
	f.mu.Lock()
	f.start = req.Msg
	f.mu.Unlock()
	send := func(e *process.ProcessEvent) error { return stream.Send(&process.StartResponse{Event: e}) }
	if err := send(&process.ProcessEvent{Event: &process.ProcessEvent_Start{Start: &process.ProcessEvent_StartEvent{Pid: 7}}}); err != nil {
		return err
	}
	return f.run(ctx, send)
}

func (f *fakeEnvd) SendInput(_ context.Context, req *connect.Request[process.SendInputRequest]) (*connect.Response[process.SendInputResponse], error) {
	defer func() { f.inputs <- struct{}{} }()
	if f.inputErr != nil {
		return nil, f.inputErr
	}
	f.mu.Lock()
	f.input = append(f.input, req.Msg.GetInput().GetStdin()...)
	f.mu.Unlock()
	return connect.NewResponse(&process.SendInputResponse{}), nil
}

func (f *fakeEnvd) CloseStdin(context.Context, *connect.Request[process.CloseStdinRequest]) (*connect.Response[process.CloseStdinResponse], error) {
	f.mu.Lock()
	f.closed = true
	f.mu.Unlock()
	return connect.NewResponse(&process.CloseStdinResponse{}), nil
}

func (f *fakeEnvd) SendSignal(_ context.Context, req *connect.Request[process.SendSignalRequest]) (*connect.Response[process.SendSignalResponse], error) {
	f.mu.Lock()
	f.signals = append(f.signals, req.Msg.GetSignal())
	f.mu.Unlock()
	return connect.NewResponse(&process.SendSignalResponse{}), nil
}

func output(stdout string) *process.ProcessEvent {
	return &process.ProcessEvent{Event: &process.ProcessEvent_Data{Data: &process.ProcessEvent_DataEvent{Output: &process.ProcessEvent_DataEvent_Stdout{Stdout: []byte(stdout)}}}}
}

func exit(code int32) *process.ProcessEvent {
	return &process.ProcessEvent{Event: &process.ProcessEvent_End{End: &process.ProcessEvent_EndEvent{ExitCode: code, Exited: true}}}
}

// rewriteTransport sends every request to the fake envd server.
type rewriteTransport struct{ target *url.URL }

func (t rewriteTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.URL.Scheme, r.URL.Host = t.target.Scheme, t.target.Host
	return http.DefaultTransport.RoundTrip(r)
}

func runFake(t *testing.T, envd *fakeEnvd, options *command.Options) (*compute.CommandResult, error) {
	t.Helper()
	envd.inputs = make(chan struct{}, 64)
	path, handler := processconnect.NewProcessHandler(envd)
	mux := http.NewServeMux()
	mux.Handle(path, handler)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	target, _ := url.Parse(server.URL)
	p := &e2bProvider{httpClient: &http.Client{Transport: rewriteTransport{target}}}
	return p.ExecuteCommand(context.Background(), &compute.ProviderStatus{InstanceID: "sbx:client"}, "cmd", options)
}

func TestExecuteCommandWithoutStdinGetsNone(t *testing.T) {
	envd := &fakeEnvd{run: func(_ context.Context, send func(*process.ProcessEvent) error) error {
		_ = send(output("hi"))
		return send(exit(3))
	}}
	result, err := runFake(t, envd, nil)
	if err != nil || result.Stdout != "hi" || result.ExitCode != 3 {
		t.Fatalf("result = %+v, err = %v", result, err)
	}
	if envd.start.Stdin == nil || *envd.start.Stdin {
		t.Fatalf("start stdin = %v, want false", envd.start.Stdin)
	}
}

func TestExecuteCommandSendsStdin(t *testing.T) {
	envd := &fakeEnvd{}
	envd.run = func(ctx context.Context, send func(*process.ProcessEvent) error) error {
		<-envd.inputs
		return send(exit(0))
	}
	if _, err := runFake(t, envd, &command.Options{Stdin: []byte("abc")}); err != nil {
		t.Fatal(err)
	}
	if !*envd.start.Stdin || string(envd.input) != "abc" {
		t.Fatalf("start stdin = %v, input = %q", *envd.start.Stdin, envd.input)
	}
}

func TestExecuteCommandToleratesEarlyExit(t *testing.T) {
	envd := &fakeEnvd{inputErr: connect.NewError(connect.CodeFailedPrecondition, errors.New("stdin closed"))}
	envd.run = func(ctx context.Context, send func(*process.ProcessEvent) error) error {
		<-envd.inputs
		_ = send(output("done"))
		return send(exit(0))
	}
	result, err := runFake(t, envd, &command.Options{Stdin: []byte("abc")})
	if err != nil || result.Stdout != "done" {
		t.Fatalf("result = %+v, err = %v", result, err)
	}
	if len(envd.signals) != 0 {
		t.Fatalf("signals = %v, want none", envd.signals)
	}
}

func TestExecuteCommandKillsProcessWhenStdinFails(t *testing.T) {
	envd := &fakeEnvd{inputErr: connect.NewError(connect.CodeUnavailable, errors.New("try again"))}
	envd.run = func(ctx context.Context, send func(*process.ProcessEvent) error) error {
		<-ctx.Done() // the process waits for stdin forever
		return ctx.Err()
	}
	_, err := runFake(t, envd, &command.Options{Stdin: []byte("abc")})
	if connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("err = %v, want the stdin failure", err)
	}
	envd.mu.Lock()
	defer envd.mu.Unlock()
	if len(envd.signals) != 1 || envd.signals[0] != process.Signal_SIGNAL_SIGKILL {
		t.Fatalf("signals = %v, want one SIGKILL", envd.signals)
	}
}

func TestExecuteCommandRequiresExitStatus(t *testing.T) {
	envd := &fakeEnvd{run: func(context.Context, func(*process.ProcessEvent) error) error { return nil }}
	if _, err := runFake(t, envd, nil); err == nil {
		t.Fatal("stream without an end event succeeded")
	}
}
