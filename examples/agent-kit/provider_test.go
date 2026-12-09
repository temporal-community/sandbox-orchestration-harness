package agentkit

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/temporal-community/sandbox-orchestration-harness/sdk/compute"
)

func validConfig() map[string]string {
	return map[string]string{"image": "sha256:" + strings.Repeat("a", 64), "package": strings.Repeat("b", 64),
		"network": "agent-kit-test", "job": "00000000-0000-4000-8000-000000000000", "bootstrap": "none",
		"lifecycle": "fresh", "branchable": "false", "job_root": "/tmp/prepared-synthetic-job",
		"job_package": strings.Repeat("c", 64), "input_sha256": strings.Repeat("d", 64), "support_mounts": "[]"}
}

func TestProviderAdmission(t *testing.T) {
	config := validConfig()
	if _, err := newLocalProvider(config); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"image", "package", "network", "job", "bootstrap", "lifecycle", "branchable", "job_root", "job_package", "input_sha256", "support_mounts"} {
		t.Run(key, func(t *testing.T) {
			changed := validConfig()
			changed[key] = "invalid"
			if _, err := newLocalProvider(changed); err == nil {
				t.Fatal("invalid provider setting admitted")
			}
		})
	}
	config["unknown"] = "value"
	if _, err := newLocalProvider(config); err == nil {
		t.Fatal("unknown setting admitted")
	}
	policy, err := compute.ResolvePolicy(compute.ProviderDetails{Type: providerType, Config: validConfig()})
	if err != nil {
		t.Fatal(err)
	}
	if err = policy.ValidateInitial(compute.InitialOptions{}); err == nil {
		t.Fatal("idle suspension admitted")
	}
	if err = policy.ValidateInitial(compute.InitialOptions{IdleTimeout: compute.NoIdleTimeout}); err != nil {
		t.Fatal(err)
	}
	provider, _ := newLocalProvider(validConfig())
	if err = provider.Stop(context.Background(), nil); err == nil {
		t.Fatal("missing owner admitted")
	}
	if _, err = provider.ExecuteCommand(context.Background(), nil, "true"); err == nil {
		t.Fatal("missing binding admitted")
	}
}

func TestArtifactBoundary(t *testing.T) {
	root := t.TempDir()
	project := filepath.Join(root, "workspace", "project")
	if err := os.MkdirAll(project, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(project, "result.txt"), []byte("synthetic"), 0600); err != nil {
		t.Fatal(err)
	}
	result, err := CollectArtifacts(context.Background(), ArtifactInput{root, []string{"result.txt"}})
	if err != nil || len(result) != 1 || result[0].Bytes != 9 {
		t.Fatalf("%+v %v", result, err)
	}
	if err := os.Mkdir(filepath.Join(project, "outputs"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(project, "outputs", "nested.txt"), []byte("nested"), 0600); err != nil {
		t.Fatal(err)
	}
	result, err = CollectArtifacts(context.Background(), ArtifactInput{root, []string{"outputs"}})
	if err != nil || len(result) != 1 || result[0].Path != "outputs/nested.txt" || result[0].Bytes != 6 {
		t.Fatalf("%+v %v", result, err)
	}
	if err := os.Symlink("/etc/hostname", filepath.Join(project, "link")); err != nil {
		t.Fatal(err)
	}
	for _, paths := range [][]string{{"../result"}, {"/etc/hostname"}, {"missing"}, {"link"}, {"result.txt", "result.txt"}} {
		if _, err := CollectArtifacts(context.Background(), ArtifactInput{root, paths}); err == nil {
			t.Fatalf("admitted %v", paths)
		}
	}
	if err := os.WriteFile(filepath.Join(project, "large"), make([]byte, 16*1024*1024+1), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := CollectArtifacts(context.Background(), ArtifactInput{root, []string{"large"}}); err == nil {
		t.Fatal("oversized artifact admitted")
	}
}

func TestArtifactRootSymlinksRefused(t *testing.T) {
	for _, component := range []string{"workspace", "project"} {
		t.Run(component, func(t *testing.T) {
			root := t.TempDir()
			outside := t.TempDir()
			if err := os.WriteFile(filepath.Join(outside, "result.txt"), []byte("outside project"), 0600); err != nil {
				t.Fatal(err)
			}
			link := filepath.Join(root, "workspace")
			if component == "project" {
				if err := os.Mkdir(link, 0700); err != nil {
					t.Fatal(err)
				}
				link = filepath.Join(link, "project")
			} else if err := os.Mkdir(filepath.Join(outside, "project"), 0700); err != nil {
				t.Fatal(err)
			} else if err := os.WriteFile(filepath.Join(outside, "project", "result.txt"), []byte("outside workspace"), 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(outside, link); err != nil {
				t.Fatal(err)
			}
			if _, err := CollectArtifacts(context.Background(), ArtifactInput{root, []string{"result.txt"}}); err == nil {
				t.Fatal("symbolic artifact root admitted an outside file")
			}
		})
	}
}
