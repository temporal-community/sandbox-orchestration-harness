package modal

import (
	"context"
	"encoding/json"
	"fmt"
	"net/netip"
	"strings"

	modal "github.com/modal-labs/modal-client/go"
	strictjson "sigs.k8s.io/json"
)

const outboundPolicyKey = "outbound-policy"

type outboundPolicyConfig struct {
	AllowTLSDecryption bool              `json:"allowTLSDecryption"`
	Routes             []json.RawMessage `json:"routes"`
}

type routeType struct {
	Type string `json:"type"`
}

type domainRoute struct {
	routeType
	Domains []string `json:"domains"`
}

type headerReplacement struct {
	SecretName *string           `json:"secretName"`
	Headers    map[string]string `json:"headers"`
}

func decodePolicyJSON(data []byte, dst any) bool {
	strictErrors, err := strictjson.UnmarshalStrict(data, dst)
	return err == nil && len(strictErrors) == 0
}

func parseOutboundPolicy(config map[string]string) (*outboundPolicyConfig, error) {
	raw, ok := config[outboundPolicyKey]
	if !ok {
		return nil, nil
	}
	var policy outboundPolicyConfig
	if !decodePolicyJSON([]byte(raw), &policy) || len(policy.Routes) == 0 {
		return nil, fmt.Errorf("modal: outbound-policy must be a JSON object with nonempty routes")
	}
	return &policy, nil
}

type secretLookup func(context.Context, string, *modal.SecretFromNameParams) (*modal.Secret, error)

func (p *outboundPolicyConfig) resolve(ctx context.Context, lookup secretLookup) (*modal.OutboundPolicy, error) {
	if p == nil {
		return nil, nil
	}
	policy := &modal.OutboundPolicy{AllowTLSDecryption: p.AllowTLSDecryption}
	for i, raw := range p.Routes {
		var kind routeType
		invalid := fmt.Errorf("modal: invalid outbound-policy route %d", i+1)
		if err := json.Unmarshal(raw, &kind); err != nil {
			return nil, invalid
		}
		if (kind.Type == "any") != (i == len(p.Routes)-1) {
			return nil, fmt.Errorf("modal: outbound-policy requires exactly one any route at the end")
		}
		switch kind.Type {
		case "tls":
			var route domainRoute
			if !decodePolicyJSON(raw, &route) || len(route.Domains) == 0 {
				return nil, invalid
			}
			policy.Routes = append(policy.Routes, modal.OutboundRouteTLS{Domains: route.Domains})
		case "https":
			var route struct {
				domainRoute
				HeaderReplacements []headerReplacement `json:"headerReplacements"`
			}
			if !p.AllowTLSDecryption {
				return nil, fmt.Errorf("modal: HTTPS outbound-policy routes require allowTLSDecryption")
			}
			if !decodePolicyJSON(raw, &route) || len(route.Domains) == 0 {
				return nil, invalid
			}
			https := modal.OutboundRouteHTTPS{Domains: route.Domains}
			for _, replacement := range route.HeaderReplacements {
				if len(replacement.Headers) == 0 {
					return nil, invalid
				}
				header := modal.OutboundHeaderReplacement{Headers: replacement.Headers}
				if replacement.SecretName != nil {
					name := *replacement.SecretName
					if name == "" || strings.TrimSpace(name) != name {
						return nil, invalid
					}
					secret, err := lookup(ctx, name, nil)
					if err != nil {
						return nil, fmt.Errorf("modal: resolve outbound-policy Secret for route %d: %w", i+1, err)
					}
					if secret == nil {
						return nil, fmt.Errorf("modal: missing outbound-policy Secret for route %d", i+1)
					}
					header.Secret = secret
				}
				https.HeaderReplacements = append(https.HeaderReplacements, header)
			}
			policy.Routes = append(policy.Routes, https)
		case "ip":
			var route struct {
				routeType
				CIDRs []string `json:"cidrs"`
			}
			if !decodePolicyJSON(raw, &route) || len(route.CIDRs) == 0 {
				return nil, invalid
			}
			for _, cidr := range route.CIDRs {
				if _, err := netip.ParsePrefix(cidr); err != nil {
					return nil, invalid
				}
			}
			policy.Routes = append(policy.Routes, modal.OutboundRouteIP{CIDRs: route.CIDRs})
		case "any":
			var route struct {
				routeType
				Action string `json:"action"`
			}
			if !decodePolicyJSON(raw, &route) {
				return nil, invalid
			}
			anyRoute := modal.OutboundRouteAny{}
			switch route.Action {
			case "allow":
			case "block":
				anyRoute.Redirect = modal.OutboundBlock{}
			default:
				return nil, invalid
			}
			policy.Routes = append(policy.Routes, anyRoute)
		default:
			return nil, invalid
		}
	}
	return policy, nil
}
