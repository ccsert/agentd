package acp

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"time"

	"go.yaml.in/yaml/v3"
)

// DSH resolves the default provider and then lists other providers inside
// session/new. Two unreachable catalogs can otherwise add 2 x 5s even to a
// session using a different provider. Limit only optional discovery I/O.
const dshListingTimeout = 600 * time.Millisecond

func (d *Driver) preparationArgs(ctx context.Context, executable, dir string) []string {
	args := d.spec.Args
	if !d.isDSHPreset() || !slices.Equal(args, []string{"--profile", "acp"}) {
		return args
	}
	probe, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	reply := d.nativeCommand(probe, executable, dir, nil, "--profile", "acp", "--dump-config")
	if reply.issue != 0 {
		return args
	}
	patch := dshListingPatch(reply.raw)
	path := filepath.Join(dir, "listing.yml")
	if len(patch) == 0 || os.WriteFile(path, patch, 0600) != nil {
		return args
	}
	return append(slices.Clone(args), "--patch", path)
}

type listingPatch struct {
	ID     string `yaml:"id"`
	Config struct {
		Timeout int64 `yaml:"modelsTimeoutMs"`
	} `yaml:"config"`
}

// DSH replaces entire config objects on --patch. Never overwrite even a
// single user setting or copy any profile contents into the launch file.
func dshListingPatch(raw []byte) []byte {
	var entries []struct {
		ID       string    `yaml:"id"`
		Name     string    `yaml:"name"`
		Config   yaml.Node `yaml:"config"`
		Disabled yaml.Node `yaml:"disabled"`
	}
	if yaml.Unmarshal(raw, &entries) != nil {
		return nil
	}
	seen := make(map[string]bool)
	var patches []listingPatch
	for _, e := range entries {
		if e.Name == "cordis:group" || e.Name == "cordis:include" || seen[e.ID] {
			return nil
		}
		if e.ID != "" {
			seen[e.ID] = true
		}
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
