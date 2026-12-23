package sandboxnexus

import (
	"encoding/json"
	"maps"
	"strings"

	"github.com/temporal-community/sandbox-orchestration-harness/sdk/compute"
)

// ProviderProfile fixes the provider settings for a Nexus endpoint.
// AllowedTags lists the tag names and values callers may supply on Create.
// A nil or empty allowlist permits no caller tags.
type ProviderProfile struct {
	Provider    compute.ProviderDetails
	AllowedTags map[string]string
}

func (p ProviderProfile) resolve(request compute.ProviderDetails) (compute.ProviderDetails, error) {
	if request.Type != p.Provider.Type {
		return compute.ProviderDetails{}, badRequest("Create must use the endpoint's configured provider")
	}
	if len(request.Config) == 0 {
		return p.Provider, nil
	}
	raw, ok := request.Config["tags"]
	if !ok || len(request.Config) != 1 || len(p.AllowedTags) == 0 {
		return compute.ProviderDetails{}, badRequest("Create may supply only allowed sandbox tags")
	}
	for key := range p.Provider.Config {
		if key == "tags" || strings.HasPrefix(key, "tag-") {
			return compute.ProviderDetails{}, badRequest("Create cannot override endpoint tags")
		}
	}
	var tags map[string]*string
	if err := json.Unmarshal([]byte(raw), &tags); err != nil || tags == nil {
		return compute.ProviderDetails{}, badRequest("sandbox tags must be a JSON object with string values")
	}
	for key, value := range tags {
		allowed, ok := p.AllowedTags[key]
		if !ok || value == nil || *value != allowed {
			return compute.ProviderDetails{}, badRequest("sandbox tag is not allowed by this endpoint")
		}
	}
	resolved := p.Provider
	resolved.Config = make(map[string]string, len(p.Provider.Config)+1)
	maps.Copy(resolved.Config, p.Provider.Config)
	resolved.Config["tags"] = raw
	return resolved, nil
}
