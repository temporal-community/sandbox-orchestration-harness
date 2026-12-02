package command

import (
	"fmt"
	"maps"
	"path"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"
)

// Option names, as they appear in the contract and in UnsupportedError.
const (
	OptionWorkingDirectory = "working_directory"
	OptionEnv              = "env"
	OptionStdin            = "stdin"
	OptionArgs             = "args"
)

// MaxStdinBytes is the largest stdin payload.
const MaxStdinBytes = 1 << 20

var envKey = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

type Options struct {
	WorkingDirectory string            `json:"working_directory,omitempty"`
	Env              map[string]string `json:"env,omitempty"`
	Stdin            []byte            `json:"stdin,omitzero"` // omitzero keeps "send empty bytes" and "don't send anything" distinct
	Args             []string          `json:"args,omitzero"`  // non-nil runs the command as a program with these arguments, without a shell
}

// Set returns the names of the options that are set.
func (o *Options) Set() []string {
	var names []string
	if o == nil {
		return names
	}
	if o.WorkingDirectory != "" {
		names = append(names, OptionWorkingDirectory)
	}
	if len(o.Env) > 0 {
		names = append(names, OptionEnv)
	}
	if o.Stdin != nil {
		names = append(names, OptionStdin)
	}
	if o.Args != nil {
		names = append(names, OptionArgs)
	}
	return names
}

// Validate rejects a malformed command or options.
func Validate(cmd string, options *Options) error {
	if err := validateText("command", cmd); err != nil {
		return err
	}
	if cmd == "" && options != nil && options.Args != nil {
		return fmt.Errorf("command must name a program when args are set")
	}
	return options.Validate()
}

// Validate rejects malformed options.
func (o *Options) Validate() error {
	if o == nil {
		return nil
	}
	if o.WorkingDirectory != "" {
		if err := validateText(OptionWorkingDirectory, o.WorkingDirectory); err != nil {
			return err
		}
		if !path.IsAbs(o.WorkingDirectory) {
			return fmt.Errorf("working_directory %q is not an absolute path", o.WorkingDirectory)
		}
	}
	for _, key := range slices.Sorted(maps.Keys(o.Env)) {
		if !envKey.MatchString(key) {
			return fmt.Errorf("env key %q is not a valid variable name", key)
		}
		if err := validateText("env value for "+key, o.Env[key]); err != nil {
			return err
		}
	}
	if len(o.Stdin) > MaxStdinBytes {
		return fmt.Errorf("stdin is %d bytes, over the %d byte limit", len(o.Stdin), MaxStdinBytes)
	}
	for i, arg := range o.Args {
		if err := validateText(fmt.Sprintf("args[%d]", i), arg); err != nil {
			return err
		}
	}
	return nil
}

// validateText rejects text that can't pass unchanged through JSON and C strings.
func validateText(name, value string) error {
	if !utf8.ValidString(value) {
		return fmt.Errorf("%s is not valid UTF-8", name)
	}
	if strings.ContainsRune(value, 0) {
		return fmt.Errorf("%s contains a NUL byte", name)
	}
	return nil
}
