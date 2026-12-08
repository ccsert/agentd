package config

import (
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"go.yaml.in/yaml/v3"
)

type HookManifest struct {
	APIVersion string `yaml:"apiVersion"`
	Kind       string `yaml:"kind"`
	Metadata   struct {
		ID string `yaml:"id"`
	} `yaml:"metadata"`
	Spec HookManifestSpec `yaml:"spec"`
}

type HookManifestSpec struct {
	Executable    string   `yaml:"executable"`
	Args          []string `yaml:"args"`
	HookPoints    []string `yaml:"hookPoints"`
	FailurePolicy string   `yaml:"failurePolicy"`
	TimeoutMs     int      `yaml:"timeoutMs"`
	Priority      int      `yaml:"priority"`
	SHA256        string   `yaml:"sha256"`
}

func LoadHookManifests(dir string) ([]HookManifest, error) {
	if dir == "" {
		return nil, nil
	}
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var manifests []HookManifest
	ids := make(map[string]bool)
	for _, entry := range entries {
		ext := filepath.Ext(entry.Name())
		if entry.IsDir() || (ext != ".yaml" && ext != ".yml") {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		manifest, err := readHookManifest(path)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		if ids[manifest.Metadata.ID] {
			return nil, fmt.Errorf("%s: duplicate hook id %q", path, manifest.Metadata.ID)
		}
		ids[manifest.Metadata.ID] = true
		manifests = append(manifests, manifest)
	}
	return manifests, nil
}

func readHookManifest(path string) (HookManifest, error) {
	var m HookManifest
	f, err := os.Open(path)
	if err != nil {
		return m, err
	}
	defer f.Close()
	dec := yaml.NewDecoder(f)
	dec.KnownFields(true)
	if err := dec.Decode(&m); err != nil {
		return m, err
	}
	var extra yaml.Node
	if err := dec.Decode(&extra); err != io.EOF {
		return m, errors.New("expected exactly one YAML document")
	}
	return m, m.validate()
}

func (m HookManifest) validate() error {
	if m.Kind != "HookManifest" || strings.TrimSpace(m.APIVersion) == "" {
		return errors.New("apiVersion and kind HookManifest are required")
	}
	if strings.TrimSpace(m.Metadata.ID) == "" {
		return errors.New("metadata.id is required")
	}
	if strings.TrimSpace(m.Spec.Executable) == "" || strings.ContainsAny(m.Spec.Executable, ";&|$\r\n\x00") {
		return errors.New("invalid spec.executable")
	}
	if len(m.Spec.HookPoints) == 0 {
		return errors.New("spec.hookPoints is required")
	}
	for _, point := range m.Spec.HookPoints {
		if pb.HookPoint_value["HOOK_POINT_"+strings.ToUpper(point)] == 0 && pb.HookPoint_value[point] == 0 {
			return fmt.Errorf("invalid hook point %q", point)
		}
	}
	switch strings.ToUpper(m.Spec.FailurePolicy) {
	case "", "FAIL_OPEN", "FAIL_CLOSED", "HOOK_FAILURE_POLICY_FAIL_OPEN", "HOOK_FAILURE_POLICY_FAIL_CLOSED":
	default:
		return fmt.Errorf("invalid failure policy %q", m.Spec.FailurePolicy)
	}
	if m.Spec.TimeoutMs < 0 {
		return errors.New("timeoutMs must be non-negative")
	}
	if sum := m.Spec.SHA256; sum != "" {
		if _, err := hex.DecodeString(sum); len(sum) != 64 || err != nil {
			return errors.New("sha256 must contain 64 hexadecimal digits")
		}
	}
	return nil
}
