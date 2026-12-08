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

// Option names, as they appear in the JSON encoding of Options and in UnsupportedError.Options.
const (
	OptionWorkingDirectory = "working_directory"
	OptionEnv              = "env"
	OptionStdin            = "stdin"
	OptionArgs             = "args"
)

// OptionSet is a set of options, used by providers to declare the options they honor.
// Its bit values never leave the process; only option names are serialized.
type OptionSet uint

const (
	WorkingDirectory OptionSet = 1 << iota
	Env
	Stdin
	Args

	// NoOptions is the set of a provider that honors no options.
	NoOptions OptionSet = 0
)

// optionNames maps each option to its name.
var optionNames = map[OptionSet]string{
	WorkingDirectory: OptionWorkingDirectory,
	Env:              OptionEnv,
	Stdin:            OptionStdin,
	Args:             OptionArgs,
}

// Names returns the sorted names of the options in s.
func (s OptionSet) Names() []string {
	var names []string
	for option, name := range optionNames {
		if s&option != 0 {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

// MaxStdinBytes is the largest stdin payload, kept small because stdin is recorded in workflow history.
const MaxStdinBytes = 256 << 10

var envKey = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

type Options struct {
	WorkingDirectory string            `json:"working_directory,omitempty"`
	Env              map[string]string `json:"env,omitempty"`
	Stdin            []byte            `json:"stdin,omitzero"` // omitzero keeps "send empty bytes" and "don't send anything" distinct
	Args             []string          `json:"args,omitzero"`  // non-nil runs the command as a program with these arguments, without a shell
}

// Set returns the options that are set.
func (o *Options) Set() OptionSet {
	var set OptionSet
	if o == nil {
		return set
	}
	if o.WorkingDirectory != "" {
		set |= WorkingDirectory
	}
	if len(o.Env) > 0 {
		set |= Env
	}
	if o.Stdin != nil {
		set |= Stdin
	}
	if o.Args != nil {
		set |= Args
	}
	return set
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
