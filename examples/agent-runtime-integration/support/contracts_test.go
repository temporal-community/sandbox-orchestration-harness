package nativesupport

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// wireFixture is the same flat JSON contract read by the Python conformance suite.
type wireFixture struct {
	Binding    Binding    `json:"binding"`
	JobBinding JobBinding `json:"job_binding"`
	Artifact   Artifact   `json:"artifact"`
}

func TestWireAndStopConformance(t *testing.T) {
	raw, err := os.ReadFile("testdata/wire.json")
	if err != nil {
		t.Fatal(err)
	}
	var values wireFixture
	if err := json.Unmarshal(raw, &values); err != nil {
		t.Fatal(err)
	}
	actual, err := json.Marshal(values)
	if err != nil {
		t.Fatal(err)
	}
	var a, b any
	json.Unmarshal(raw, &a)
	json.Unmarshal(actual, &b)
	want, _ := json.Marshal(a)
	got, _ := json.Marshal(b)
	if string(want) != string(got) {
		t.Fatalf("shared wire values differ: %s", actual)
	}
	observation := func(launch string, processes any) string {
		raw, _ := json.Marshal(values.Binding)
		var v map[string]any
		json.Unmarshal(raw, &v)
		v["launch_id"], v["processes"] = launch, processes
		encoded, _ := json.Marshal(v)
		return string(encoded)
	}
	before := observation("launch", []int{1000})
	after := observation("launch", []int{})
	if _, err := VerifyStop(values.Binding, before, after); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{observation("stale", []int{}), observation("launch", nil), observation("launch", []int{1}), "null", "{}"} {
		if _, err := VerifyStop(values.Binding, before, bad); err == nil {
			t.Fatalf("bad stop admitted: %s", bad)
		}
	}
	changed := values.Binding
	changed.ContainerID = strings.Repeat("f", 64)
	if _, err := VerifyStop(changed, before, after); err == nil {
		t.Fatal("another resource admitted")
	}
	if err := (ControlRequest{Operation: ControlOperation("unsupported")}).Validate(); err == nil {
		t.Fatal("unsupported operation admitted")
	}
	if err := (ControlRequest{Operation: Identity}).Validate(); err == nil {
		t.Fatal("missing identity admitted")
	}
	if err := (ControlRequest{Operation: Identity, Binding: values.JobBinding}).Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestDeclaredArtifacts(t *testing.T) {
	ctx := context.Background()
	parent := t.TempDir()
	root := filepath.Join(parent, "workspace", "project")
	os.MkdirAll(root, 0700)
	os.WriteFile(filepath.Join(root, "result.json"), []byte("{}"), 0600)
	artifacts, err := CollectArtifacts(ctx, root, []string{"result.json"})
	if err != nil || len(artifacts) != 1 || artifacts[0].Bytes != 2 {
		t.Fatalf("%v %v", artifacts, err)
	}
	inline, err := InlineArtifact("result.json", "{}", 2)
	if err != nil || inline != artifacts[0] {
		t.Fatalf("inline/file mismatch: %v %v", inline, err)
	}
	for _, paths := range [][]string{{"../escape"}, {"result.json", "result.json"}, {"missing"}, {}} {
		if _, err := CollectArtifacts(ctx, root, paths); err == nil {
			t.Fatalf("invalid selection admitted: %v", paths)
		}
	}
	os.Symlink("result.json", filepath.Join(root, "link"))
	if _, err := CollectArtifacts(ctx, root, []string{"link"}); err == nil {
		t.Fatal("symlink admitted")
	}
	if _, err := InlineArtifact("result.json", "{}", 1); err == nil {
		t.Fatal("oversized inline artifact admitted")
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := CollectArtifacts(canceled, root, []string{"result.json"}); err == nil {
		t.Fatal("canceled collection admitted")
	}
	for _, v := range []Artifact{{"../escape", strings.Repeat("a", 64), 0}, {"result.json", "invalid", 0}, {"result.json", strings.Repeat("a", 64), -1}} {
		if err := ValidateArtifact(v, 16*1024*1024); err == nil {
			t.Fatalf("invalid descriptor admitted: %+v", v)
		}
	}
}
