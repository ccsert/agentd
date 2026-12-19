package acp

import (
	"bytes"
	"context"
	_ "embed"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"time"

	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	"go.yaml.in/yaml/v3"
)

//go:embed dsh_preview.mjs
var dshPreviewPlugin []byte

const legacyFile = "settings.yaml"
const maxLegacyBytes = 1 << 20

func (d *Driver) dshProfile() bool {
	return d.isDSHPreset() && slices.Equal(d.spec.Args, []string{"--profile", "acp"})
}

func legacySettings(home string) ([]byte, error) {
	path := filepath.Join(home, legacyFile)
	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil || !info.Mode().IsRegular() || info.Size() == 0 || info.Size() > maxLegacyBytes {
		return nil, spi.ErrWarmUnavailable
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if actual, err := f.Stat(); err != nil || !os.SameFile(info, actual) {
		return nil, spi.ErrWarmUnavailable
	}
	b, err := io.ReadAll(io.LimitReader(f, maxLegacyBytes+1))
	if err != nil || len(b) == 0 || len(b) > maxLegacyBytes {
		return nil, spi.ErrWarmUnavailable
	}
	return b, nil
}

func legacyProvider(raw []byte) yaml.Node {
	var doc map[string]yaml.Node
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	if dec.Decode(&doc) != nil || len(doc) != 1 || dec.Decode(new(yaml.Node)) != io.EOF {
		return yaml.Node{}
	}
	section := doc["llm-pi-ai"]
	if section.Kind != yaml.MappingNode {
		return yaml.Node{}
	}
	return section
}

// Import is redundant only when the entire legacy provider section already
// matches the composed profile. Compare parsed values without writing them.
func legacyMatches(raw []byte, current yaml.Node) bool {
	section := legacyProvider(raw)
	if section.Kind == 0 || current.Kind != yaml.MappingNode {
		return false
	}
	var a, b any
	return section.Decode(&a) == nil && current.Decode(&b) == nil && reflect.DeepEqual(a, b)
}

type dshEntry struct {
	ID       string    `yaml:"id"`
	Name     string    `yaml:"name"`
	Config   yaml.Node `yaml:"config"`
	Disabled yaml.Node `yaml:"disabled"`
}

func dshProfileEntries(raw []byte) []dshEntry {
	var entries []dshEntry
	if yaml.Unmarshal(raw, &entries) != nil {
		return nil
	}
	seen := make(map[string]bool)
	for _, e := range entries {
		if e.Name == "cordis:group" || e.Name == "cordis:include" || seen[e.ID] {
			return nil
		}
		if e.ID != "" {
			seen[e.ID] = true
		}
	}
	return entries
}

type dshLaunchMode int

const (
	dshInspect dshLaunchMode = iota
	dshPrepare
	dshStart
)

// DSH boots its settings importer even when merely probing. Use a private,
// process-scoped launcher layer instead of moving files or cloning credentials.
func (d *Driver) dshArgs(ctx context.Context, path, dir string, mode dshLaunchMode) ([]string, error) {
	args := d.spec.Args
	home, ok := resolveDSHHome()
	if !ok {
		return nil, spi.ErrWarmUnavailable
	}
	legacy, err := legacySettings(home)
	if err != nil {
		return nil, spi.ErrWarmUnavailable
	}
	budget := time.Second
	if len(legacy) > 0 {
		budget = 2 * time.Second
	}
	probe, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	reply := d.nativeCommand(probe, path, dir, nil, "--profile", "acp", "--dump-config")
	entries := dshProfileEntries(reply.raw)
	var importer, bridge bool
	var active yaml.Node
	for _, entry := range entries {
		switch entry.ID {
		case "settings":
			importer = entry.Name == "@deepseek-ai/dsh-settings"
		case "llm-pi-ai":
			if entry.Name == "@deepseek-ai/dsh-llm-pi-ai" && !dshPluginDisabled(entry.Disabled) {
				active = entry.Config
			}
		case "agentd-assistant-preview":
			return nil, spi.ErrWarmUnavailable
		case "acp":
			bridge = entry.Name == "@deepseek-ai/dsh-acp" && !dshPluginDisabled(entry.Disabled)
		}
	}
	var patch []byte
	if len(legacy) > 0 {
		if !importer || !bridge {
			return nil, spi.ErrWarmUnavailable
		}
		switch {
		case mode == dshInspect || legacyMatches(legacy, active):
			patch = []byte("- id: settings\n  disabled: true\n")
		case mode == dshPrepare:
			return nil, spi.ErrWarmUnavailable
		case legacyProvider(legacy).Kind == 0:
			// Unknown legacy sections may themselves override provider settings.
			return args, nil
		}
	}
	if mode != dshInspect && bridge {
		patch = append(patch, listingOverrides(entries)...)
		module := filepath.Join(dir, "assistant.mjs")
		if abs, err := filepath.Abs(module); err == nil && os.WriteFile(abs, dshPreviewPlugin, 0600) == nil {
			patch = append(patch, "- insert:\n  - id: agentd-assistant-preview\n    name: "+strconv.Quote(filepath.ToSlash(abs))+"\n"...)
		}
	}
	if len(patch) == 0 {
		return args, nil
	}
	overlay := filepath.Join(dir, "launch.yml")
	if err := os.WriteFile(overlay, patch, 0600); err != nil {
		return nil, err
	}
	return append(slices.Clone(args), "--patch", overlay), nil
}

func (d *Driver) dshInspectionArgs(ctx context.Context, path string) ([]string, func(), error) {
	nop := func() {}
	if !d.dshProfile() {
		return d.spec.Args, nop, nil
	}
	home, ok := resolveDSHHome()
	if !ok {
		return nil, nop, errors.New("cannot resolve DSH configuration")
	}
	if !runtimes.HasLaunchConfig(home, legacyFile) {
		return d.spec.Args, nop, nil
	}
	dir, err := runtimes.PreparationDir("")
	if err != nil {
		return nil, nop, err
	}
	args, err := d.dshArgs(ctx, path, dir, dshInspect)
	return args, func() { _ = os.RemoveAll(dir) }, err
}
