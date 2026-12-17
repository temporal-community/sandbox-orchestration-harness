package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"
	example "github.com/temporal-community/sandbox-orchestration-harness/examples/agent-runtime-integration/native-skill-demo"
	"go.temporal.io/sdk/client"
)

func main() {
	path := flag.String("input", "", "synthetic order JSON file")
	image := flag.String("image", "", "immutable local Docker image ID")
	packageID := flag.String("package", "", "package manifest SHA256")
	network := flag.String("network", "native-skill-local", "private local fixture network")
	flag.Parse()
	raw, err := os.ReadFile(*path)
	if err != nil || len(raw) > 16384 || !utf8.Valid(raw) {
		log.Fatalf("input must be a UTF-8 file of at most 16 KiB: %v", err)
	}
	address := os.Getenv("TEMPORAL_ADDRESS")
	if address == "" {
		address = "127.0.0.1:7233"
	}
	if !strings.HasPrefix(address, "127.0.0.1:") && !strings.HasPrefix(address, "localhost:") {
		log.Fatal("a local Temporal endpoint is required")
	}
	c, err := client.Dial(client.Options{HostPort: address})
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()
	job := uuid.NewString()
	run, err := c.ExecuteWorkflow(context.Background(), client.StartWorkflowOptions{ID: "native-skill-" + job, TaskQueue: example.TaskQueue}, example.NativeSkillDemo,
		example.WorkflowInput{Config: map[string]string{"image": *image, "package": *packageID, "network": *network, "job": job, "bootstrap": "none", "lifecycle": "fresh", "branchable": "false"}, Input: string(raw)})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Fprintf(os.Stderr, "WorkflowID=%s RunID=%s\n", run.GetID(), run.GetRunID())
	var report example.Report
	if err = run.Get(context.Background(), &report); err != nil {
		log.Fatal(err)
	}
	if err = json.NewEncoder(os.Stdout).Encode(report); err != nil {
		log.Fatal(err)
	}
}
