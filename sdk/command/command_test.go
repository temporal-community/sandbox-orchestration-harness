package command

import (
	"encoding/json"
	"math/bits"
	"slices"
	"testing"
)

func TestValidate(t *testing.T) {
	for _, test := range []struct {
		options *Options
		valid   bool
	}{
		{options: nil, valid: true},
		{options: &Options{}, valid: true},
		{options: &Options{WorkingDirectory: "/work"}, valid: true},
		{options: &Options{WorkingDirectory: "work"}},
		{options: &Options{WorkingDirectory: "./work"}},
		{options: &Options{WorkingDirectory: "/work\x00"}},
		{options: &Options{Env: map[string]string{"FOO": "bar", "_x1": "", "a": "b c"}}, valid: true},
		{options: &Options{Env: map[string]string{"": "bar"}}},
		{options: &Options{Env: map[string]string{"1FOO": "bar"}}},
		{options: &Options{Env: map[string]string{"FOO-BAR": "bar"}}},
		{options: &Options{Env: map[string]string{"FOO=": "bar"}}},
		{options: &Options{Env: map[string]string{"FOO": "ba\x00r"}}},
		{options: &Options{Env: map[string]string{"FOO": "a=b\nc", "lower_case": "x"}}, valid: true},
		{options: &Options{Env: map[string]string{"FOO": "\xff"}}},
		{options: &Options{WorkingDirectory: "/w\xff"}},
		{options: &Options{Stdin: []byte{}}, valid: true},
		{options: &Options{Stdin: make([]byte, MaxStdinBytes)}, valid: true},
		{options: &Options{Stdin: make([]byte, MaxStdinBytes+1)}},
		{options: &Options{Args: []string{}}, valid: true},
		{options: &Options{Args: []string{"-l", "", "a b"}}, valid: true},
		{options: &Options{Args: []string{"a\x00"}}},
		{options: &Options{Args: []string{"\xff"}}},
	} {
		if err := test.options.Validate(); (err == nil) != test.valid {
			t.Errorf("Validate(%+v) = %v, want valid %v", test.options, err, test.valid)
		}
	}
}

func TestSetIncludesEmptyStdin(t *testing.T) {
	if got := (&Options{Stdin: []byte{}}).Set(); got != Stdin {
		t.Fatalf("Set() = %v, want [stdin]", got)
	}
	if got := (&Options{}).Set(); got != NoOptions {
		t.Fatalf("Set() = %v, want none", got)
	}
}

func TestStdinSurvivesJSON(t *testing.T) {
	for _, stdin := range [][]byte{nil, {}, {0, 0xff, '\n'}} {
		data, err := json.Marshal(&Options{Stdin: stdin})
		if err != nil {
			t.Fatal(err)
		}
		var got Options
		if err := json.Unmarshal(data, &got); err != nil {
			t.Fatal(err)
		}
		if (got.Stdin == nil) != (stdin == nil) || !slices.Equal(got.Stdin, stdin) {
			t.Errorf("stdin %v round-tripped to %v (%s)", stdin, got.Stdin, data)
		}
	}
}

func TestArgsSurviveJSON(t *testing.T) {
	for _, args := range [][]string{nil, {}, {"-l", ""}} {
		data, err := json.Marshal(&Options{Args: args})
		if err != nil {
			t.Fatal(err)
		}
		var got Options
		if err := json.Unmarshal(data, &got); err != nil {
			t.Fatal(err)
		}
		if (got.Args == nil) != (args == nil) || !slices.Equal(got.Args, args) {
			t.Errorf("args %q round-tripped to %q (%s)", args, got.Args, data)
		}
	}
	if got := (&Options{Args: []string{}}).Set(); got != Args {
		t.Fatalf("Set() = %v, want [args]", got)
	}
}

func TestValidateCommand(t *testing.T) {
	for _, test := range []struct {
		cmd     string
		options *Options
		valid   bool
	}{
		{cmd: "ls", valid: true},
		{cmd: "", valid: true},
		{cmd: "ls", options: &Options{Args: []string{}}, valid: true},
		{cmd: "", options: &Options{Args: []string{}}},
		{cmd: "ls\x00"},
		{cmd: "\xff"},
		{cmd: "ls", options: &Options{WorkingDirectory: "rel"}},
	} {
		if err := Validate(test.cmd, test.options); (err == nil) != test.valid {
			t.Errorf("Validate(%q, %+v) = %v, want valid %v", test.cmd, test.options, err, test.valid)
		}
	}
}

func TestOptionSetNames(t *testing.T) {
	all := (&Options{WorkingDirectory: "/w", Env: map[string]string{"A": "b"}, Stdin: []byte{}, Args: []string{}}).Set()
	if want := []string{OptionArgs, OptionEnv, OptionStdin, OptionWorkingDirectory}; !slices.Equal(all.Names(), want) {
		t.Fatalf("Names() = %v, want %v", all.Names(), want)
	}
	if names := NoOptions.Names(); len(names) != 0 {
		t.Fatalf("NoOptions.Names() = %v", names)
	}
}

func TestEveryOptionHasName(t *testing.T) {
	for bit := OptionSet(1); bit <= Args; bit <<= 1 {
		if optionNames[bit] == "" {
			t.Errorf("option %b has no name", bit)
		}
	}
	if len(optionNames) != bits.Len(uint(Args)) {
		t.Errorf("optionNames has %d entries, want one per option up to Args", len(optionNames))
	}
}
