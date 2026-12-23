package modal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
	"time"

	modal "github.com/modal-labs/modal-client/go"
	"github.com/temporal-community/sandbox-orchestration-harness/sdk/compute"
)

func init() {
	compute.Register(compute.ProviderTypeModal, newModalProvider)
}

var imageIDPattern = regexp.MustCompile(`^im-[A-Za-z0-9]+$`)

func newModalProvider(config map[string]string) (compute.Provider, error) {
	image, imageID := config["image"], config["image-id"]
	if (image == "") == (imageID == "") {
		return nil, fmt.Errorf("modal: exactly one of image or image-id is required")
	}
	if imageID != "" && !imageIDPattern.MatchString(imageID) {
		return nil, fmt.Errorf("modal: invalid image-id")
	}
	appName := config["app-name"]
	if appName == "" {
		appName = "temporal-sandbox-example"
	}
	outboundPolicy, err := parseOutboundPolicy(config)
	if err != nil {
		return nil, err
	}
	tags, err := parseTags(config)
	if err != nil {
		return nil, err
	}
	environment := config["environment"]
	client, err := modal.NewClientWithOptions(&modal.ClientParams{Environment: environment})
	if err != nil {
		return nil, fmt.Errorf("modal: create client: %w", err)
	}
	return &modalProvider{
		client: client, image: image, imageID: imageID, appName: appName,
		environment: environment, tags: tags, outboundPolicy: outboundPolicy,
	}, nil
}

func parseTags(config map[string]string) (map[string]string, error) {
	tags := make(map[string]string)
	if raw, ok := config["tags"]; ok {
		var decoded map[string]*string
		if err := json.Unmarshal([]byte(raw), &decoded); err != nil || decoded == nil {
			return nil, fmt.Errorf("modal: tags must be a JSON object with string values")
		}
		for key, value := range decoded {
			if strings.TrimSpace(key) == "" || value == nil {
				return nil, fmt.Errorf("modal: tags must have nonempty keys and string values")
			}
			tags[key] = *value
		}
		return tags, nil
	}
	// Existing workflows may restore with saved tag-* provider config.
	for key, value := range config {
		if name, ok := strings.CutPrefix(key, "tag-"); ok {
			if strings.TrimSpace(name) == "" || strings.TrimSpace(value) == "" {
				return nil, fmt.Errorf("modal: tag keys and values must be nonempty")
			}
			tags[name] = value
		}
	}
	return tags, nil
}

type modalProvider struct {
	client         *modal.Client
	image          string
	imageID        string
	appName        string
	environment    string
	tags           map[string]string
	outboundPolicy *outboundPolicyConfig
}

func (p *modalProvider) Start(ctx context.Context, taskQueueName string) (*compute.ProviderStatus, error) {
	if p.imageID != "" {
		img, err := p.client.Images.FromID(ctx, p.imageID, nil)
		if err != nil {
			return nil, fmt.Errorf("modal: get approved image: %w", err)
		}
		return p.createSandbox(ctx, taskQueueName, img)
	}
	return p.createSandbox(ctx, taskQueueName, p.client.Images.FromRegistry(p.image, nil))
}

func (p *modalProvider) createSandbox(ctx context.Context, taskQueueName string, img *modal.Image) (*compute.ProviderStatus, error) {
	policy, err := p.outboundPolicy.resolve(ctx, p.client.Secrets.FromName)
	if err != nil {
		return nil, err
	}
	app, err := p.client.Apps.FromName(ctx, p.appName, &modal.AppFromNameParams{
		CreateIfMissing: true,
		Environment:     p.environment,
	})
	if err != nil {
		return nil, fmt.Errorf("modal: get app: %w", err)
	}
	sb, err := p.client.Sandboxes.Create(ctx, app, img, &modal.SandboxCreateParams{
		Command:        []string{"sleep", "infinity"},
		Env:            map[string]string{"TEMPORAL_TASK_QUEUE": taskQueueName},
		OutboundPolicy: policy,
		Tags:           p.tags,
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
	img, err := p.client.Images.FromID(ctx, snapshot.SnapshotID, nil)
	if err != nil {
		return nil, fmt.Errorf("modal: get snapshot image: %w", err)
	}
	return p.createSandbox(ctx, taskQueueName, img)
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

func (p *modalProvider) ExecuteCommand(ctx context.Context, status *compute.ProviderStatus, cmd string) (*compute.CommandResult, error) {
	sb, err := p.client.Sandboxes.FromID(ctx, status.InstanceID, nil)
	if err != nil {
		return nil, fmt.Errorf("modal: get sandbox: %w", err)
	}
	proc, err := sb.Exec(ctx, []string{"sh", "-c", cmd}, nil)
	if err != nil {
		return nil, fmt.Errorf("modal: exec command: %w", err)
	}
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
	return &compute.CommandResult{
		Stdout:   string(stdout),
		Stderr:   string(stderr),
		ExitCode: int32(exitCode),
	}, nil
}
