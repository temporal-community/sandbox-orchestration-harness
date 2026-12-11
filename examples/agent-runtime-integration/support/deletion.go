package nativesupport

import (
	"context"
	"fmt"
	"time"
)

// Delete removes only an admitted resource and independently observes its absence.
// validate must check provider status before this call; bound rechecks actual Docker ownership.
func Delete(ctx context.Context, id string, bound func(context.Context) error) (ComputeDeletion, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	result := ComputeDeletion{ContainerID: id}
	present, err := DockerOK(ctx, 10*time.Second, "container", "ls", "-a", "--no-trunc", "--filter", "id="+id, "--format", "{{.ID}}")
	if err != nil {
		return result, err
	}
	if present == "" {
		result.Absent = true
		return result, nil
	}
	if err := bound(ctx); err != nil {
		return result, err
	}
	if _, err := DockerOK(ctx, 15*time.Second, "rm", "-f", id); err != nil {
		return result, err
	}
	present, err = DockerOK(ctx, 5*time.Second, "container", "ls", "-a", "--no-trunc", "--filter", "id="+id, "--format", "{{.ID}}")
	if err != nil {
		return result, err
	}
	if present != "" {
		return result, fmt.Errorf("local resource remains after deletion")
	}
	result.Absent = true
	return result, nil
}
