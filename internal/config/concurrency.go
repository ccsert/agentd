package config

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strconv"

	"go.yaml.in/yaml/v3"
)

var ErrConcurrencyChanged = errors.New("concurrency configuration changed")

// The control plane has its own worker pool and registration limits. This
// setting only applies to standalone personal profiles.
func (c Config) CanSetLocalConcurrency() bool {
	_, overridden := os.LookupEnv("AGENTD_MAX_CONCURRENT_RUNS")
	return !overridden && c.TrustTier == "personal" && c.ControlPlaneEndpoint == "" &&
		!c.HeartbeatOnly && c.loadedPath != ""
}

func (c Config) SaveLocalConcurrency(expected, limit int) error {
	if !c.CanSetLocalConcurrency() || limit < 1 || limit > 64 || expected < 1 {
		return ErrConcurrencyChanged
	}
	profile, configPath, err := c.ConfigFile("")
	if err != nil {
		return err
	}
	path, raw, original, err := readConfigForUpdate(configPath)
	if err != nil {
		return err
	}
	if original != nil {
		current, err := Load(profile, path)
		if err != nil {
			return err
		}
		if !current.CanSetLocalConcurrency() || current.MaxConcurrentRuns != expected {
			return ErrConcurrencyChanged
		}
	} else if defaults, err := DefaultConfig(profile); err != nil || defaults.MaxConcurrentRuns != expected {
		return ErrConcurrencyChanged
	}

	// Preserve comments, unknown keys and other profile settings.
	var doc yaml.Node
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return err
	}
	if len(doc.Content) == 0 {
		doc = yaml.Node{Kind: yaml.DocumentNode, Content: []*yaml.Node{{Kind: yaml.MappingNode}}}
	}
	root := doc.Content[0]
	if root.Kind != yaml.MappingNode {
		return errors.New("expected a config mapping")
	}
	var value *yaml.Node
	for i := 0; i < len(root.Content); i += 2 {
		if root.Content[i].Value == "max_concurrent_runs" {
			value = root.Content[i+1]
			break
		}
	}
	if value == nil {
		value = &yaml.Node{}
		root.Content = append(root.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: "max_concurrent_runs"}, value)
	} else if value.Kind != yaml.ScalarNode || value.Anchor != "" {
		return ErrConcurrencyChanged
	}
	value.Kind, value.Tag, value.Value, value.Style = yaml.ScalarNode, "!!int", strconv.Itoa(limit), 0
	encoded, err := yaml.Marshal(&doc)
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err = os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	candidate, err := stageConfig(dir, encoded)
	if err != nil {
		return err
	}
	defer os.Remove(candidate)
	loaded, err := Load(profile, candidate)
	if err != nil || loaded.MaxConcurrentRuns != limit || !loaded.CanSetLocalConcurrency() {
		return ErrConcurrencyChanged
	}
	latestPath, latest, info, err := readConfigForUpdate(configPath)
	if err != nil || latestPath != path || (original == nil) != (info == nil) || !bytes.Equal(latest, raw) {
		return ErrConcurrencyChanged
	}
	return os.Rename(candidate, path)
}
