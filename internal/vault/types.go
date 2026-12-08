// Package vault manages reusable secrets and their metadata for one profile.
package vault

import "time"

type VaultIndex struct {
	Version int                   `json:"version"`
	Secrets map[string]SecretMeta `json:"secrets"`
}

type SecretMeta struct {
	Name            string    `json:"name"`
	Description     string    `json:"description,omitempty"`
	EnvVar          string    `json:"env_var"`
	Placeholder     string    `json:"placeholder"`
	AllowedRuntimes []string  `json:"allowed_runtimes,omitempty"`
	AllowedHosts    []string  `json:"allowed_hosts,omitempty"`
	Tags            []string  `json:"tags,omitempty"`
	Version         int64     `json:"version"`
	Fingerprint     string    `json:"fingerprint"`
	CreatedAt       time.Time `json:"created_at"`
	UpdatedAt       time.Time `json:"updated_at"`
}

type SecretSummary struct {
	SecretMeta
	IsSet bool `json:"is_set"`
}

type SetRequest struct {
	Name            string
	Value           string
	Description     string
	EnvVar          string
	AllowedRuntimes []string
	AllowedHosts    []string
	Tags            []string
}

type ExportOptions struct {
	Tag           string
	RuntimeID     string
	IncludeValues bool
}

type MagpieExportBundle struct {
	SchemaVersion     string       `json:"schema_version" yaml:"schema_version"`
	Profile           string       `json:"profile" yaml:"profile"`
	GeneratedAt       time.Time    `json:"generated_at" yaml:"generated_at"`
	PlaceholderPrefix string       `json:"placeholder_prefix" yaml:"placeholder_prefix"`
	PlaceholderSuffix string       `json:"placeholder_suffix" yaml:"placeholder_suffix"`
	Rules             []MagpieRule `json:"rules" yaml:"rules"`
}

type MagpieRule struct {
	Name            string   `json:"name" yaml:"name"`
	Placeholder     string   `json:"placeholder" yaml:"placeholder"`
	EnvVar          string   `json:"env_var" yaml:"env_var"`
	AllowedRuntimes []string `json:"allowed_runtimes,omitempty" yaml:"allowed_runtimes,omitempty"`
	AllowedHosts    []string `json:"allowed_hosts,omitempty" yaml:"allowed_hosts,omitempty"`
	Tags            []string `json:"tags,omitempty" yaml:"tags,omitempty"`
	Version         int64    `json:"version" yaml:"version"`
	Fingerprint     string   `json:"fingerprint" yaml:"fingerprint"`
	Value           string   `json:"value,omitempty" yaml:"value,omitempty"`
}
