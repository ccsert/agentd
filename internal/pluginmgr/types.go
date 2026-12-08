// Package pluginmgr manages local plugin packages and per-profile options
// without loading or executing plugins.
package pluginmgr

import (
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type PackageManifest struct {
	APIVersion string          `yaml:"apiVersion"`
	Kind       string          `yaml:"kind"`
	Metadata   PackageMetadata `yaml:"metadata"`
	Spec       PackageSpec     `yaml:"spec"`
}

type PackageMetadata struct {
	Name     string `yaml:"name"`
	Kind     string `yaml:"kind"`
	Version  string `yaml:"version"`
	Platform string `yaml:"platform"`
}

type PackageSpec struct {
	Binary        string          `yaml:"binary"`
	SHA256        string          `yaml:"sha256"`
	OptionSchemas []PackageOption `yaml:"optionSchemas"`
}

type PackageOption struct {
	Key           string   `yaml:"key"`
	Type          string   `yaml:"type"`
	Description   string   `yaml:"description"`
	DefaultValue  string   `yaml:"defaultValue"`
	Required      bool     `yaml:"required"`
	Secret        bool     `yaml:"secret"`
	AllowedValues []string `yaml:"allowedValues"`
}

type Registry struct {
	Plugins map[string]InstalledPlugin `json:"plugins"`
}

type InstalledPlugin struct {
	Name string        `json:"name"`
	Kind pb.PluginKind `json:"kind"`
	VersionRecord
	Previous *VersionRecord `json:"previous,omitempty"`
}

type VersionRecord struct {
	Version       string                   `json:"version"`
	Platform      string                   `json:"platform"`
	SHA256        string                   `json:"sha256"`
	StorePath     string                   `json:"store_path"`
	InstalledAt   time.Time                `json:"installed_at"`
	Source        string                   `json:"source,omitempty"`
	OptionSchemas []*pb.PluginOptionSchema `json:"option_schemas,omitempty"`
}

type ProfileState struct {
	Enabled    map[string]bool              `json:"enabled"`
	Options    map[string]map[string]string `json:"options"`
	LastLoaded map[string]CachedLoadRecord  `json:"last_loaded"`
}

type CachedLoadRecord struct {
	APIVersion    string                   `json:"api_version,omitempty"`
	PluginVersion string                   `json:"plugin_version,omitempty"`
	SHA256        string                   `json:"sha256,omitempty"`
	Capabilities  []string                 `json:"capabilities,omitempty"`
	OptionSchemas []*pb.PluginOptionSchema `json:"option_schemas,omitempty"`
	LastError     string                   `json:"last_error,omitempty"`
	LoadedAt      time.Time                `json:"loaded_at"`
}

type Inspection struct {
	Status       *pb.PluginRuntimeStatus `json:"status"`
	Path         string                  `json:"path,omitempty"`
	Installed    *InstalledPlugin        `json:"installed,omitempty"`
	LastLoaded   *CachedLoadRecord       `json:"last_loaded,omitempty"`
	VerifyErrors []string                `json:"verify_errors,omitempty"`
}

type InstallRequest struct {
	Path         string
	ManifestPath string
	SHA256       string
	Enable       bool
}

type InstallResult struct {
	Name             string
	Kind             pb.PluginKind
	SHA256           string
	AllowlistSnippet string
	Enabled          bool
	Version          string
	PreviousVersion  string
}
