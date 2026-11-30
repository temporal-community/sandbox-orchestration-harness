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
	} {
		if err := test.options.Validate(); (err == nil) != test.valid {
			t.Errorf("Validate(%+v) = %v, want valid %v", test.options, err, test.valid)
		}
	}
}
