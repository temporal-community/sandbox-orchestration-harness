package modal

import (
	"context"
	"maps"
	"testing"

	modal "github.com/modal-labs/modal-client/go"
	"github.com/temporal-community/sandbox-orchestration-harness/sdk/compute"
)

type attributionImages struct{ modal.ImageService }

type attributionSecrets struct{ modal.SecretService }

func (attributionImages) FromID(_ context.Context, id string, _ *modal.ImageFromIDParams) (*modal.Image, error) {
	return &modal.Image{ImageID: id}, nil
}

type attributionApps struct{ modal.AppService }

func (attributionApps) FromName(_ context.Context, name string, params *modal.AppFromNameParams) (*modal.App, error) {
	return &modal.App{Name: name, Environment: params.Environment}, nil
}

type attributionSandboxes struct {
	modal.SandboxService
	check func(*modal.App, *modal.Image, *modal.SandboxCreateParams)
}

func (s attributionSandboxes) Create(_ context.Context, app *modal.App, image *modal.Image, params *modal.SandboxCreateParams) (*modal.Sandbox, error) {
	s.check(app, image, params)
	return &modal.Sandbox{SandboxID: "sb-test"}, nil
}

func TestModalLaunchAndRestoreKeepEnvironmentAndTags(t *testing.T) {
	wantTags := map[string]string{"component": "build", "cost-center": "42"}
	tags, err := parseTags(map[string]string{"tags": `{"component":"build","cost-center":"42"}`})
	if err != nil {
		t.Fatal(err)
	}
	provider := &modalProvider{
		client:  &modal.Client{Images: attributionImages{}, Apps: attributionApps{}},
		imageID: "im-Approved", appName: "iap", environment: "staging", tags: tags,
	}
	wantImage := "im-Approved"
	launches := 0
	provider.client.Secrets = attributionSecrets{}
	provider.client.Sandboxes = attributionSandboxes{
		check: func(app *modal.App, image *modal.Image, params *modal.SandboxCreateParams) {
			launches++
			if app.Name != "iap" || app.Environment != "staging" || image.ImageID != wantImage ||
				!maps.Equal(params.Tags, wantTags) {
				t.Fatalf("create got environment %q, image %q and tags %v", app.Environment, image.ImageID, params.Tags)
			}
		},
	}

	ctx := context.Background()
	if _, err := provider.Start(ctx, "iap-sandbox"); err != nil {
		t.Fatal(err)
	}
	wantImage = "im-Snapshot"
	if _, err := provider.StartFromSnapshot(ctx, "iap-sandbox", &compute.ProviderSnapshot{SnapshotID: wantImage}); err != nil {
		t.Fatal(err)
	}
	if launches != 2 {
		t.Fatalf("got %d sandbox launches, want 2", launches)
	}
}

func TestRejectInvalidTags(t *testing.T) {
	for _, raw := range []string{`null`, `[]`, `{"": "value"}`, `{"key": null}`, `{"key": 42}`} {
		if _, err := parseTags(map[string]string{"tags": raw}); err == nil {
			t.Errorf("accepted invalid tags %s", raw)
		}
	}
}

func TestTagsFromSavedProviderConfig(t *testing.T) {
	got, err := parseTags(map[string]string{"tag-component": "build"})
	if err != nil || !maps.Equal(got, map[string]string{"component": "build"}) {
		t.Fatalf("got tags %v and error %v", got, err)
	}
}
