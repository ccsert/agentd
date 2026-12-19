package acp

import (
	"time"

	"go.yaml.in/yaml/v3"
)

// DSH resolves the default provider and then lists other providers inside
// session/new. Two unreachable catalogs can otherwise add 2 x 5s even to a
// session using a different provider. Limit only optional discovery I/O.
const dshListingTimeout = 600 * time.Millisecond

type listingPatch struct {
	ID     string `yaml:"id"`
	Config struct {
		Timeout int64 `yaml:"modelsTimeoutMs"`
	} `yaml:"config"`
}

// DSH replaces entire config objects on --patch. Never overwrite even a
// single user setting or copy any profile contents into the launch file.
func listingOverrides(entries []dshEntry) []byte {
	var patches []listingPatch
	for _, e := range entries {
		if e.Config.Kind != 0 || e.Disabled.Kind != 0 {
			continue
		}
		if !(e.ID == "llm-deepseek" && e.Name == "@deepseek-ai/dsh-llm-deepseek-api-key" ||
			e.ID == "llm-deepseek-account" && e.Name == "@deepseek-ai/dsh-llm-deepseek-account") {
			continue
		}
		p := listingPatch{ID: e.ID}
		p.Config.Timeout = dshListingTimeout.Milliseconds()
		patches = append(patches, p)
	}
	if len(patches) == 0 {
		return nil
	}
	out, err := yaml.Marshal(patches)
	if err != nil {
		return nil
	}
	return out
}
