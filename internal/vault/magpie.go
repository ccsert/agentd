package vault

import (
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"agentd.dev/agentd/internal/config"
	"go.yaml.in/yaml/v3"
)

func ExportMagpie(cfg config.Config, opts ExportOptions) (MagpieExportBundle, error) {
	v, closeVault, err := openVault(cfg)
	if err != nil {
		return MagpieExportBundle{}, err
	}
	defer closeVault()
	bundle := MagpieExportBundle{
		SchemaVersion: "1", Profile: cfg.Profile, GeneratedAt: time.Now().UTC(),
		PlaceholderPrefix: PlaceholderPrefix, PlaceholderSuffix: PlaceholderSuffix,
		Rules: make([]MagpieRule, 0, len(v.index.Secrets)),
	}
	for _, name := range slices.Sorted(maps.Keys(v.index.Secrets)) {
		meta := v.index.Secrets[name]
		if opts.Tag != "" && !slices.Contains(meta.Tags, opts.Tag) {
			continue
		}
		if opts.RuntimeID != "" && AuthorizeForRun(meta, opts.RuntimeID) != nil {
			continue
		}
		rule := MagpieRule{
			Name: name, Placeholder: meta.Placeholder, EnvVar: meta.EnvVar, AllowedRuntimes: meta.AllowedRuntimes,
			AllowedHosts: meta.AllowedHosts, Tags: meta.Tags, Version: meta.Version, Fingerprint: meta.Fingerprint,
		}
		if opts.IncludeValues {
			_, rule.Value, err = v.lookup(name)
			if err != nil {
				return MagpieExportBundle{}, err
			}
		}
		bundle.Rules = append(bundle.Rules, rule)
	}
	return bundle, nil
}

func WriteMagpieExport(cfg config.Config, outPath string, opts ExportOptions) (MagpieExportBundle, error) {
	bundle, err := ExportMagpie(cfg, opts)
	if err != nil {
		return MagpieExportBundle{}, err
	}
	var data []byte
	switch strings.ToLower(filepath.Ext(outPath)) {
	case ".yaml", ".yml":
		data, err = yaml.Marshal(bundle)
	default:
		data, err = json.MarshalIndent(bundle, "", "  ")
		data = append(data, '\n')
	}
	if err != nil {
		return MagpieExportBundle{}, err
	}
	mode := os.FileMode(0o644)
	if opts.IncludeValues {
		mode = 0o600
	}
	if err := writeAtomic(outPath, data, mode); err != nil {
		return MagpieExportBundle{}, err
	}
	return bundle, nil
}
