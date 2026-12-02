package e2b

import "testing"

func TestParseLifetime(t *testing.T) {
	for _, test := range []struct {
		value string
		want  int32
		valid bool
	}{
		{value: "", want: 3600, valid: true},
		{value: "90m", want: 5400, valid: true},
		{value: "0s"},
		{value: "-5m"},
		{value: "1.5s"},
		{value: "3600"},
		{value: "1000000h"},
	} {
		got, err := parseLifetime(test.value)
		if (err == nil) != test.valid || got != test.want {
			t.Errorf("parseLifetime(%q) = %v, %v; want %v, valid %v", test.value, got, err, test.want, test.valid)
		}
	}
}

func TestRejectsOldTimeoutSetting(t *testing.T) {
	t.Setenv("E2B_API_KEY", "key")
	if _, err := newE2BProvider(map[string]string{"template-id": "t", "timeout": "24h"}); err == nil {
		t.Fatal("old timeout setting accepted")
	}
}
