package modal

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	modal "github.com/modal-labs/modal-client/go"
	"github.com/temporal-community/sandbox-orchestration-harness/sdk/command"
	"github.com/temporal-community/sandbox-orchestration-harness/sdk/compute"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func init() {
	compute.Register(compute.ProviderTypeModal, newModalProvider)
}

func newModalProvider(config map[string]string) (compute.Provider, error) {
	image := config["image"]
	if image == "" {
		return nil, fmt.Errorf("modal: image required")
	}
	appName := config["app-name"]
	if appName == "" {
		appName = "temporal-sandbox-example"
	}
	lifetime, err := parseLifetime(config["lifetime"])
	if err != nil {
		return nil, err
	}
	client, err := modal.NewClient()
	if err != nil {
		return nil, fmt.Errorf("modal: create client: %w", err)
	}
	return &modalProvider{client: client, image: image, appName: appName, lifetime: lifetime}, nil
}

// defaultLifetime is the sandbox lifetime used when the config sets none; Modal's own default is 5 minutes.
const defaultLifetime = 24 * time.Hour

// maxLifetime is the longest sandbox lifetime Modal accepts.
const maxLifetime = 24 * time.Hour

// parseLifetime reads the sandbox's maximum lifetime as a Go duration in whole seconds.
func parseLifetime(value string) (time.Duration, error) {
	if value == "" {
		return defaultLifetime, nil
	}
	lifetime, err := time.ParseDuration(value)
	if err != nil || lifetime < time.Second || lifetime > maxLifetime || lifetime%time.Second != 0 {
		return 0, fmt.Errorf("modal: invalid lifetime %q: want a whole number of seconds up to 24h, such as 90m", value)
	}
	return lifetime, nil
}

type modalProvider struct {
	client   *modal.Client
	image    string
	appName  string
	lifetime time.Duration
}

func (p *modalProvider) Start(ctx context.Context, taskQueueName string) (*compute.ProviderStatus, error) {
	app, err := p.client.Apps.FromName(ctx, p.appName, &modal.AppFromNameParams{CreateIfMissing: true})
	if err != nil {
		return nil, fmt.Errorf("modal: get app: %w", err)
	}
	img := p.client.Images.FromRegistry(p.image, nil)
	sb, err := p.client.Sandboxes.Create(ctx, app, img, &modal.SandboxCreateParams{
		Env:     map[string]string{"TEMPORAL_TASK_QUEUE": taskQueueName},
		Timeout: p.lifetime,
	})
	if err != nil {
		return nil, fmt.Errorf("modal: create sandbox: %w", err)
	}
	return &compute.ProviderStatus{InstanceID: sb.SandboxID}, nil
}

func (p *modalProvider) Stop(ctx context.Context, status *compute.ProviderStatus) error {
	sb, err := p.client.Sandboxes.FromID(ctx, status.InstanceID, nil)
	if err != nil {
		var notFound modal.NotFoundError
		if errors.As(err, &notFound) {
			return nil
		}
		return fmt.Errorf("modal: get sandbox: %w", err)
	}
	if _, err := sb.Terminate(ctx, nil); err != nil {
		var notFound modal.NotFoundError
		if errors.As(err, &notFound) {
			return nil
		}
		return fmt.Errorf("modal: terminate sandbox: %w", err)
	}
	return nil
}

func (p *modalProvider) Suspend(_ context.Context, _ *compute.ProviderStatus) error {
	return fmt.Errorf("modal: Suspend: %w", errors.ErrUnsupported)
}

func (p *modalProvider) Resume(_ context.Context, _ *compute.ProviderStatus) error {
	return fmt.Errorf("modal: Resume: %w", errors.ErrUnsupported)
}

func (p *modalProvider) Snapshot(ctx context.Context, status *compute.ProviderStatus) (compute.SandboxPostSnapshotState, *compute.ProviderSnapshot, error) {
	sb, err := p.client.Sandboxes.FromID(ctx, status.InstanceID, nil)
	if err != nil {
		return compute.SandboxPostSnapshotRunning, nil, fmt.Errorf("modal: get sandbox: %w", err)
	}
	img, err := sb.SnapshotFilesystem(ctx, &modal.SandboxSnapshotFilesystemParams{Timeout: 5 * time.Minute})
	if err != nil {
		return compute.SandboxPostSnapshotRunning, nil, fmt.Errorf("modal: snapshot filesystem: %w", err)
	}
	return compute.SandboxPostSnapshotRunning, &compute.ProviderSnapshot{SnapshotID: img.ImageID}, nil
}

func (p *modalProvider) StartFromSnapshot(ctx context.Context, taskQueueName string, snapshot *compute.ProviderSnapshot) (*compute.ProviderStatus, error) {
	app, err := p.client.Apps.FromName(ctx, p.appName, &modal.AppFromNameParams{CreateIfMissing: true})
	if err != nil {
		return nil, fmt.Errorf("modal: get app: %w", err)
	}
	img, err := p.client.Images.FromID(ctx, snapshot.SnapshotID, nil)
	if err != nil {
		return nil, fmt.Errorf("modal: get snapshot image: %w", err)
	}
	sb, err := p.client.Sandboxes.Create(ctx, app, img, &modal.SandboxCreateParams{
		Env:     map[string]string{"TEMPORAL_TASK_QUEUE": taskQueueName},
		Timeout: p.lifetime,
	})
	if err != nil {
		return nil, fmt.Errorf("modal: create sandbox from snapshot: %w", err)
	}
	return &compute.ProviderStatus{InstanceID: sb.SandboxID}, nil
}

func (p *modalProvider) DeleteSnapshot(ctx context.Context, snapshot *compute.ProviderSnapshot) error {
	if err := p.client.Images.Delete(ctx, snapshot.SnapshotID, nil); err != nil {
		var notFound modal.NotFoundError
		if errors.As(err, &notFound) {
			return nil
		}
		return fmt.Errorf("modal: delete snapshot image: %w", err)
	}
	return nil
}

// supportedOptions are the command options this provider honors.
const supportedOptions = command.WorkingDirectory | command.Env | command.Stdin | command.Args

func (p *modalProvider) ExecuteCommand(ctx context.Context, status *compute.ProviderStatus, cmd string, options *command.Options) (*compute.CommandResult, error) {
	if err := compute.RefuseUnsupportedOptions(options, compute.ProviderTypeModal, supportedOptions); err != nil {
		return nil, err
	}
	sb, err := p.client.Sandboxes.FromID(ctx, status.InstanceID, nil)
	if err != nil {
		return nil, fmt.Errorf("modal: get sandbox: %w", err)
	}

	var params *modal.SandboxExecParams

	if options != nil {
		params = &modal.SandboxExecParams{
			Workdir: options.WorkingDirectory,
			Env:     options.Env,
		}
	}

	argv := []string{"sh", "-c", cmd}
	if options != nil && options.Args != nil {
		argv = append([]string{cmd}, options.Args...)
	}
	proc, err := sb.Exec(ctx, argv, params)
	if err != nil {
		return nil, fmt.Errorf("modal: exec command: %w", err)
	}
	var stdin []byte
	if options != nil {
		stdin = options.Stdin
	}
	// Stdin is written alongside the output reads so neither side can block the other, and is always closed so the command sees end of input.
	stdinDone := make(chan error, 1)
	go func() { stdinDone <- writeStdin(proc.Stdin, stdin) }()
	stdout, err := io.ReadAll(proc.Stdout)
	if err != nil {
		return nil, fmt.Errorf("modal: read stdout: %w", err)
	}
	stderr, err := io.ReadAll(proc.Stderr)
	if err != nil {
		return nil, fmt.Errorf("modal: read stderr: %w", err)
	}
	exitCode, err := proc.Wait(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("modal: wait for command: %w", err)
	}
	select {
	case err := <-stdinDone:
		if err != nil && !exitedEarly(err) {
			return nil, fmt.Errorf("modal: write stdin: %w", err)
		}
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return &compute.CommandResult{
		Stdout:   string(stdout),
		Stderr:   string(stderr),
		ExitCode: int32(exitCode),
	}, nil
}

// writeStdin writes data to stdin, if any, and then closes it, closing it even after a failed write.
func writeStdin(stdin io.WriteCloser, data []byte) error {
	if len(data) > 0 {
		if _, err := stdin.Write(data); err != nil {
			_ = stdin.Close()
			return err
		}
	}
	return stdin.Close()
}

// exitedEarly reports a stdin error from a command that exited without reading all its input, as Modal's own SDK classifies it.
func exitedEarly(err error) bool {
	c := status.Code(err)
	return c == codes.FailedPrecondition || c == codes.Aborted
}
