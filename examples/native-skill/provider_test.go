package nativeskill

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/temporal-community/sandbox-orchestration-harness/sdk/compute"
)

func validConfig() map[string]string {
	return map[string]string{"image": "sha256:" + strings.Repeat("a", 64), "package": strings.Repeat("b", 64),
		"network": "native-skill-test", "job": "00000000-0000-4000-8000-000000000000", "bootstrap": "none", "lifecycle": "fresh", "branchable": "false"}
}

func TestLocalAdmissionAndRefusal(t *testing.T) {
	for _, key := range []string{"image", "package", "network", "job", "bootstrap", "lifecycle", "branchable"} {
		t.Run(key, func(t *testing.T) {
			config := validConfig()
			config[key] = "invalid"
			if _, err := newLocalProvider(config); err == nil {
				t.Fatal("invalid configuration admitted")
			}
		})
	}
	config := validConfig()
	policy, err := compute.ResolvePolicy(compute.ProviderDetails{Type: providerType, Config: config})
	if err != nil {
		t.Fatal(err)
	}
	if err := policy.ValidateInitial(compute.InitialOptions{}); err == nil {
		t.Fatal("idle suspension admitted")
	}
	if err := policy.ValidateInitial(compute.InitialOptions{IdleTimeout: compute.NoIdleTimeout}); err != nil {
		t.Fatal(err)
	}
	provider, err := newLocalProvider(config)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := provider.ExecuteCommand(context.Background(), nil, "true"); err == nil {
		t.Fatal("missing identity admitted")
	}
	if err := provider.Stop(context.Background(), nil); err == nil {
		t.Fatal("missing owner admitted")
	}
	if err := provider.Suspend(context.Background(), nil); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatal(err)
	}
	if _, _, err := provider.Snapshot(context.Background(), nil); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatal(err)
	}
}

func TestLocalProviderRuntime(t *testing.T) {
	image, packageID := os.Getenv("NATIVE_DEMO_IMAGE"), os.Getenv("NATIVE_DEMO_PACKAGE")
	if image == "" || packageID == "" {
		t.Skip("set image/package environment to execute Docker provider checks")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	network := "native-skill-provider-" + time.Now().UTC().Format("20060102150405")
	if _, err := dockerOK(ctx, 10*time.Second, "network", "create", "--internal", network); err != nil {
		t.Fatal(err)
	}
	defer dockerOK(context.Background(), 10*time.Second, "network", "rm", network)
	config := validConfig()
	config["image"] = image
	config["package"] = packageID
	config["network"] = network
	provider, err := newLocalProvider(config)
	if err != nil {
		t.Fatal(err)
	}
	status, err := provider.Start(ctx, "native-provider-fixture")
	if err != nil {
		t.Fatal(err)
	}
	defer dockerOK(context.Background(), 15*time.Second, "rm", "-f", status.InstanceID)
	adopted, err := provider.Start(ctx, "native-provider-fixture")
	if err != nil || *adopted != *status {
		t.Fatalf("adoption: %v %v", adopted, err)
	}
	if _, err := provider.Start(ctx, "another-owner"); err == nil {
		t.Fatal("another owner adopted the runtime")
	}
	observed, err := provider.ExecuteCommand(ctx, status, "cat /run/runtime-identity.json")
	if err != nil || observed.ExitCode != 0 || !strings.Contains(observed.Stdout, status.InstanceID) {
		t.Fatalf("identity: %+v %v", observed, err)
	}
	if err := provider.Stop(ctx, status); err != nil {
		t.Fatal(err)
	}
	present, err := dockerOK(ctx, 5*time.Second, "container", "ls", "-a", "--no-trunc", "--filter", "id="+status.InstanceID, "--format", "{{.ID}}")
	if err != nil || present != "" {
		t.Fatalf("owner did not delete exact compute: %q %v", present, err)
	}
	if err := provider.Stop(ctx, status); err != nil {
		t.Fatalf("repeated Stop: %v", err)
	}
}
