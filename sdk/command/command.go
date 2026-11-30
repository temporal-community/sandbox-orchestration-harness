package command

import (
	"fmt"
	"path"
	"strings"
)

type Options struct {
	WorkingDirectory string `json:"working_directory,omitempty"`
}

// Validate rejects options that no provider can honor.
func (o *Options) Validate() error {
	if o == nil || o.WorkingDirectory == "" {
		return nil
	}
	if strings.ContainsRune(o.WorkingDirectory, 0) {
		return fmt.Errorf("working_directory contains a NUL byte")
	}
	if !path.IsAbs(o.WorkingDirectory) {
		return fmt.Errorf("working_directory %q is not an absolute path", o.WorkingDirectory)
	}
	return nil
}
