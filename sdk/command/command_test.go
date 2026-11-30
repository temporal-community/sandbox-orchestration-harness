package command

import "testing"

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
	} {
		if err := test.options.Validate(); (err == nil) != test.valid {
			t.Errorf("Validate(%+v) = %v, want valid %v", test.options, err, test.valid)
		}
	}
}
