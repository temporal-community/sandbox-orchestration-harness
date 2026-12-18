package modal

import (
	"context"
	"errors"
	"reflect"
	"testing"

	modal "github.com/modal-labs/modal-client/go"
)

func TestOutboundPolicy(t *testing.T) {
	policy, err := parseOutboundPolicy(map[string]string{outboundPolicyKey: `{
		"allowTLSDecryption": true,
		"routes": [
			{"type":"https","domains":["api.example.com"],"headerReplacements":[
				{"headers":{"User-Agent":"sandbox"}},
				{"secretName":"api-token","headers":{"Authorization":"Bearer $API_TOKEN"}}
			]},
			{"type":"tls","domains":["*.example.com","*"]},
			{"type":"ip","cidrs":["192.0.2.0/24","2001:db8::/32"]},
			{"type":"any","action":"block"}
		]
	}`})
	if err != nil {
		t.Fatal(err)
	}
	secret := &modal.Secret{Name: "api-token", SecretID: "st-test"}
	got, err := policy.resolve(context.Background(), func(_ context.Context, name string, _ *modal.SecretFromNameParams) (*modal.Secret, error) {
		if name != secret.Name {
			t.Fatalf("unexpected Secret lookup %q", name)
		}
		return secret, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	want := &modal.OutboundPolicy{
		AllowTLSDecryption: true,
		Routes: []modal.OutboundRoute{
			modal.OutboundRouteHTTPS{Domains: []string{"api.example.com"}, HeaderReplacements: []modal.OutboundHeaderReplacement{
				{Headers: map[string]string{"User-Agent": "sandbox"}},
				{Secret: secret, Headers: map[string]string{"Authorization": "Bearer $API_TOKEN"}},
			}},
			modal.OutboundRouteTLS{Domains: []string{"*.example.com", "*"}},
			modal.OutboundRouteIP{CIDRs: []string{"192.0.2.0/24", "2001:db8::/32"}},
			modal.OutboundRouteAny{Redirect: modal.OutboundBlock{}},
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v, want %#v", got, want)
	}

	lookupErr := errors.New("Secret unavailable")
	got, err = policy.resolve(context.Background(), func(context.Context, string, *modal.SecretFromNameParams) (*modal.Secret, error) {
		return nil, lookupErr
	})
	if got != nil || !errors.Is(err, lookupErr) {
		t.Fatalf("failed Secret lookup returned (%v, %v)", got, err)
	}
}

func TestOutboundPolicyDefaults(t *testing.T) {
	omitted, err := parseOutboundPolicy(nil)
	if err != nil || omitted != nil {
		t.Fatalf("omitted policy parsed as (%v, %v)", omitted, err)
	}
	if got, err := omitted.resolve(context.Background(), nil); got != nil || err != nil {
		t.Fatalf("omitted policy resolved as (%v, %v)", got, err)
	}
	allow, err := parseOutboundPolicy(map[string]string{outboundPolicyKey: `{"routes":[{"type":"any","action":"allow"}]}`})
	if err != nil {
		t.Fatal(err)
	}
	got, err := allow.resolve(context.Background(), nil)
	want := &modal.OutboundPolicy{Routes: []modal.OutboundRoute{modal.OutboundRouteAny{}}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("explicit allow resolved as (%v, %v), want %v", got, err, want)
	}
}

func TestInvalidOutboundPolicy(t *testing.T) {
	for name, raw := range map[string]string{
		"empty":            "",
		"null":             "null",
		"trailing":         `{"routes":[{"type":"any","action":"block"}]} {}`,
		"unknown policy":   `{"routes":[{"type":"any","action":"block"}],"allowTLSDecription":true}`,
		"duplicate rules":  `{"routes":[],"routes":[{"type":"any","action":"allow"}]}`,
		"duplicate action": `{"routes":[{"type":"any","action":"block","action":"allow"}]}`,
		"missing any":      `{"routes":[{"type":"tls","domains":["github.com"]}]}`,
		"early any":        `{"routes":[{"type":"any","action":"allow"},{"type":"any","action":"block"}]}`,
		"missing action":   `{"routes":[{"type":"any"}]}`,
		"missing domains":  `{"routes":[{"type":"tls"},{"type":"any","action":"block"}]}`,
		"invalid CIDR":     `{"routes":[{"type":"ip","cidrs":["192.0.2.0"]},{"type":"any","action":"block"}]}`,
		"wrong fields":     `{"routes":[{"type":"tls","domains":["github.com"],"cidrs":[]},{"type":"any","action":"block"}]}`,
		"HTTPS no opt-in":  `{"routes":[{"type":"https","domains":["github.com"]},{"type":"any","action":"block"}]}`,
		"empty Secret":     `{"allowTLSDecryption":true,"routes":[{"type":"https","domains":["github.com"],"headerReplacements":[{"headers":{"X-Test":"$TOKEN"},"secretName":""}]},{"type":"any","action":"block"}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			policy, err := parseOutboundPolicy(map[string]string{outboundPolicyKey: raw})
			if err != nil {
				return
			}
			got, err := policy.resolve(context.Background(), nil)
			if err == nil || got != nil {
				t.Fatalf("invalid policy resolved as (%v, %v)", got, err)
			}
		})
	}
}
