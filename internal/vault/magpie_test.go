package vault

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

func TestMagpieExportFiltersValuesAndPermissions(t *testing.T) {
	cfg := testConfig(t)
	s := mustSet(t, cfg, SetRequest{Name: "alpha", Value: testPEM, EnvVar: "PEM_KEY", AllowedHosts: []string{"api.example.com"}, AllowedRuntimes: []string{"runtime-a"}, Tags: []string{"proxy"}})
	mustSet(t, cfg, SetRequest{Name: "beta", Value: "restricted", AllowedRuntimes: []string{"runtime-b"}, Tags: []string{"proxy"}})
	mustSet(t, cfg, SetRequest{Name: "gamma", Value: "allowed-but-no-tag"})
	opts := ExportOptions{Tag: "proxy", RuntimeID: "runtime-a"}
	bundle, err := ExportMagpie(cfg, opts)
	if err != nil || bundle.SchemaVersion != "1" || bundle.Profile != cfg.Profile || bundle.GeneratedAt.IsZero() ||
		bundle.PlaceholderPrefix != PlaceholderPrefix || bundle.PlaceholderSuffix != PlaceholderSuffix || len(bundle.Rules) != 1 {
		t.Fatalf("invalid export: %+v, %v", bundle, err)
	}
	rule := bundle.Rules[0]
	if rule.Value != "" || rule.Name != "alpha" || rule.EnvVar != "PEM_KEY" || rule.Placeholder != s.Placeholder ||
		rule.Fingerprint != s.Fingerprint || rule.Version != s.Version || len(rule.AllowedHosts) != 1 || rule.AllowedHosts[0] != "api.example.com" {
		t.Fatalf("invalid rule: %+v", rule)
	}
	dir := t.TempDir()
	for _, ext := range []string{".json", ".yaml", ".yml", ".unknown"} {
		outPath := filepath.Join(dir, "magpie"+ext)
		for _, include := range []bool{true, false} {
			opts.IncludeValues = include
			if _, err := WriteMagpieExport(cfg, outPath, opts); err != nil {
				t.Fatal(err)
			}
			raw, err := os.ReadFile(outPath)
			if err != nil {
				t.Fatal(err)
			}
			var out MagpieExportBundle
			if ext == ".yaml" || ext == ".yml" {
				err = yaml.Unmarshal(raw, &out)
			} else {
				err = json.Unmarshal(raw, &out)
			}
			if err != nil || len(out.Rules) != 1 || out.Rules[0].Name != "alpha" {
				t.Fatalf("invalid export file: %v", err)
			}
			if include {
				checkMode(t, outPath, 0o600)
				if out.Rules[0].Value != testPEM {
					t.Fatal("explicit export did not preserve value")
				}
			} else {
				checkMode(t, outPath, 0o644)
				if out.Rules[0].Value != "" || strings.Contains(string(raw), "value") || strings.Contains(string(raw), "private fixture bytes") {
					t.Fatal("metadata export contains a value field")
				}
			}
		}
	}
	if _, err := WriteMagpieExport(cfg, filepath.Join(dir, "missing", "export.json"), opts); err == nil {
		t.Fatal("export to missing directory did not fail")
	}
}
