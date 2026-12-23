package sandboxnexus

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/temporal-community/sandbox-orchestration-harness/sdk/compute"
)

func TestProviderProfileResolvesCreate(t *testing.T) {
	profile := ProviderProfile{
		Provider:    compute.ProviderDetails{Type: compute.ProviderTypeModal, Config: map[string]string{"image-id": "im-Approved"}},
		AllowedTags: map[string]string{"component": "build"},
	}
	request := compute.ProviderDetails{Type: compute.ProviderTypeModal}
	resolved, err := profile.resolve(request)
	require.NoError(t, err)
	require.Equal(t, profile.Provider, resolved)

	request.Config = map[string]string{"tags": `{"component":"build"}`}
	resolved, err = profile.resolve(request)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"image-id": "im-Approved", "tags": `{"component":"build"}`}, resolved.Config)
	require.NotContains(t, profile.Provider.Config, "tags")

	for name, config := range map[string]map[string]string{
		"image":     {"image-id": "im-Other"},
		"other tag": {"tags": `{"team":"other"}`},
		"bad value": {"tags": `{"component":"other"}`},
		"bad JSON":  {"tags": `[]`},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := profile.resolve(compute.ProviderDetails{Type: compute.ProviderTypeModal, Config: config})
			require.Error(t, err)
		})
	}
	profile.Provider.Config["tags"] = `{"component":"endpoint"}`
	_, err = profile.resolve(request)
	require.ErrorContains(t, err, "cannot override endpoint tags")
}
