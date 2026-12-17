// Package nativesupport supplies experimental native runtime integration contracts.
package nativesupport

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"time"
)

// Socket selects the local Docker Engine used by these examples.
const Socket = "unix:///var/run/docker.sock"

// limitedOutput retains useful diagnostics without accepting unlimited command output.
type limitedOutput struct{ bytes.Buffer }

func (b *limitedOutput) Write(data []byte) (int, error) {
	if b.Len()+len(data) > 1024*1024 {
		return 0, fmt.Errorf("local command output exceeds 1 MiB")
	}
	return b.Buffer.Write(data)
}

// Docker runs only against the selected local Unix socket with a finite deadline.
func Docker(ctx context.Context, limit time.Duration, args ...string) (string, string, int, error) {
	bounded, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	cmd := exec.CommandContext(bounded, "docker", append([]string{"--host", Socket}, args...)...)
	cmd.WaitDelay = time.Second
	var stdout, stderr limitedOutput
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	code := 0
	if err != nil {
		var exited *exec.ExitError
		if errors.As(err, &exited) && bounded.Err() == nil {
			code = exited.ExitCode()
		} else {
			return stdout.String(), stderr.String(), -1, fmt.Errorf("local docker command: %w", err)
		}
	}
	return stdout.String(), stderr.String(), code, nil
}

// DockerOK returns trimmed output only when the bounded command succeeds.
func DockerOK(ctx context.Context, limit time.Duration, args ...string) (string, error) {
	stdout, stderr, code, err := Docker(ctx, limit, args...)
	if err != nil {
		return "", err
	}
	if code != 0 {
		return "", fmt.Errorf("docker %s exited %d: %s", args[0], code, strings.TrimSpace(stderr))
	}
	return strings.TrimSpace(stdout), nil
}

// ContainerState contains the Docker fields used for exact resource admission.
type ContainerState struct {
	ID         string
	Image      string
	State      struct{ Running bool }
	Config     struct{ Labels map[string]string }
	HostConfig struct {
		NetworkMode    string
		ReadonlyRootfs bool
		Privileged     bool
		Binds          []string
	}
	Mounts []struct {
		Type, Source, Destination string
		RW                        bool
	}
}

// Inspect reads one exact Docker resource.
func Inspect(ctx context.Context, id string) (ContainerState, error) {
	text, err := DockerOK(ctx, 10*time.Second, "inspect", id)
	if err != nil {
		return ContainerState{}, err
	}
	var states []ContainerState
	if err := json.Unmarshal([]byte(text), &states); err != nil || len(states) != 1 {
		return ContainerState{}, fmt.Errorf("invalid Docker inspection result")
	}
	return states[0], nil
}
