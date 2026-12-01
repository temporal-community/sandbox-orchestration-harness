package modal

import (
	"testing"
	"time"
)

func TestParseLifetime(t *testing.T) {
	for _, test := range []struct {
		value string
		want  time.Duration
		valid bool
	}{
		{value: "", want: defaultLifetime, valid: true},
		{value: "1h", want: time.Hour, valid: true},
		{value: "90m", want: 90 * time.Minute, valid: true},
		{value: "0s"},
		{value: "-5m"},
		{value: "1.5s"},
		{value: "3600"},
	} {
		got, err := parseLifetime(test.value)
		if (err == nil) != test.valid || got != test.want {
			t.Errorf("parseLifetime(%q) = %v, %v; want %v, valid %v", test.value, got, err, test.want, test.valid)
		}
	}
}
