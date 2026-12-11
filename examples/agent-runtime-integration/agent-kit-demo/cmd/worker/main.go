package main

import (
	"log"
	"os"
	"strings"

	example "github.com/temporal-community/sandbox-orchestration-harness/examples/agent-runtime-integration/agent-kit-demo"
	sandbox "github.com/temporal-community/sandbox-orchestration-harness/sdk"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
)

func main() {
	address := os.Getenv("TEMPORAL_ADDRESS")
	if address == "" {
		address = "127.0.0.1:7233"
	}
	compose := os.Getenv("AGENT_KIT_DEPLOYMENT") == "compose" && address == "temporal:7233"
	if !strings.HasPrefix(address, "127.0.0.1:") && !strings.HasPrefix(address, "localhost:") && !compose {
		log.Fatal("a local Temporal endpoint is required")
	}
	c, err := client.Dial(client.Options{HostPort: address})
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()
	w := worker.New(c, example.TaskQueue, worker.Options{})
	w.RegisterWorkflow(example.RunSkill)
	w.RegisterActivity(example.CollectArtifacts)
	w.RegisterActivity(example.ValidatePrepared)
	sandbox.Register(w, c)
	if err = w.Run(worker.InterruptCh()); err != nil {
		log.Fatal(err)
	}
}
