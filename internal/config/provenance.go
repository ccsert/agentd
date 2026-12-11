package config

import (
	"encoding/json"
	"net/url"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/knadh/koanf/v2"
)

type ProvenanceSource string

const (
	SourceDefault    ProvenanceSource = "default"
	SourceConfigFile ProvenanceSource = "config_file"
	SourceEnv        ProvenanceSource = "env"
)

// ProvenanceEntry describes a supported setting and the layer that supplied it.
type ProvenanceEntry struct {
	Key    string           `json:"key"`
	Value  string           `json:"value"`
	Source ProvenanceSource `json:"source"`
	EnvVar string           `json:"env_var,omitempty"`
}

// LoadWithProvenance resolves the same settings as Load and explains each source.
func LoadWithProvenance(profile, configPath string) (*Config, []ProvenanceEntry, error) {
	cfg, entries, err := loadConfig(profile, configPath, true)
	if err != nil {
		return nil, nil, err
	}
	return &cfg, entries, nil
}

func configProvenance(cfg Config, fileLayer, envLayer *koanf.Koanf, envNames map[string]string) []ProvenanceEntry {
	fileValues, envValues := reflect.ValueOf(fileLayer.Raw()), reflect.ValueOf(envLayer.Raw())
	var entries []ProvenanceEntry
	walkConfigValues(reflect.ValueOf(displayConfig(cfg)), nil, func(path []string, value string) {
		key := strings.Join(path, ".")
		entry := ProvenanceEntry{Key: key, Value: value, Source: SourceDefault}
		if layerSets(envValues, path) {
			entry.Source = SourceEnv
			entry.EnvVar = envNames[key]
			if entry.EnvVar == "" {
				entry.EnvVar = envNames[path[0]]
			}
		} else if layerSets(fileValues, path) {
			entry.Source = SourceConfigFile
		}
		entries = append(entries, entry)
	})
	sort.Slice(entries, func(i, j int) bool { return entries[i].Key < entries[j].Key })
	return entries
}

func layerSets(values reflect.Value, path []string) bool {
	for _, part := range path {
		// A null or scalar parent replaces the inherited map, including its children.
		if values.Kind() != reflect.Map {
			return true
		}
		value := values.MapIndex(reflect.ValueOf(part))
		if !value.IsValid() {
			return false
		}
		values = reflect.ValueOf(value.Interface())
	}
	return true
}

// Project operational fallbacks for display without changing the loaded Config.
func displayConfig(cfg Config) Config {
	cfg.DefaultWorkspaceMode = cfg.EffectiveDefaultWorkspaceMode()
	cfg.ScratchDir = cfg.EffectiveScratchDir()
	cfg.ArtifactsDir = cfg.EffectiveArtifactsDir()
	cfg.MaxSnapshotBytes = cfg.EffectiveMaxSnapshotBytes()
	cfg.DefaultStorageDriver = cfg.EffectiveDefaultStorageDriver()
	cfg.MaxRecordPayloadBytes = cfg.EffectiveMaxRecordPayloadBytes()
	cfg.AutoGCIntervalMinutes = int(cfg.AutoGCInterval() / time.Minute)
	cfg.AutoGCRetentionDays = int(cfg.AutoGCRetention() / (24 * time.Hour))
	cfg.LogFile = cfg.EffectiveLogFilePath()
	cfg.LocalSyncMode = cfg.EffectiveLocalSyncMode()
	cfg.RemoteDispatchMode = cfg.EffectiveRemoteDispatchMode()
	cfg.MaxRemoteConcurrentRuns = cfg.EffectiveMaxRemoteConcurrentRuns()
	cfg.HeartbeatProbeLevel = cfg.EffectiveHeartbeatProbeLevel()
	cfg.HeartbeatProbeIntervalSeconds = int(cfg.EffectiveHeartbeatProbeInterval() / time.Second)
	cfg.Telemetry.ServiceName = strings.TrimSpace(cfg.Telemetry.ServiceName)
	if cfg.Telemetry.ServiceName == "" {
		cfg.Telemetry.ServiceName = DefaultTelemetryServiceName
	}
	if cfg.Telemetry.ExportIntervalSeconds <= 0 {
		cfg.Telemetry.ExportIntervalSeconds = DefaultTelemetryExportIntervalSeconds
	}
	cfg.ControlPlaneEndpoint = displayEndpoint(cfg.ControlPlaneEndpoint)
	cfg.Telemetry.OTLPEndpoint = displayEndpoint(cfg.Telemetry.OTLPEndpoint)
	return cfg
}

func displayEndpoint(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	bareHost := !strings.Contains(raw, "://")
	if bareHost {
		raw = "//" + raw
	}
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" {
		return "[invalid endpoint]"
	}
	u.User = nil
	u.RawQuery, u.Fragment, u.RawFragment, u.ForceQuery = "", "", "", false
	if bareHost {
		return strings.TrimPrefix(u.String(), "//")
	}
	return u.String()
}

func walkConfigValues(v reflect.Value, path []string, visit func([]string, string)) {
	switch v.Kind() {
	case reflect.Struct:
		for i := range v.NumField() {
			if key := v.Type().Field(i).Tag.Get("koanf"); key != "" {
				walkConfigValues(v.Field(i), append(path, key), visit)
			}
		}
	case reflect.Map:
		if v.Len() == 0 {
			visit(path, "{}")
		}
		for it := v.MapRange(); it.Next(); {
			walkConfigValues(it.Value(), append(path, it.Key().String()), visit)
		}
	case reflect.Slice:
		if v.Len() == 0 {
			visit(path, "[]")
			return
		}
		value, _ := json.Marshal(v.Interface())
		visit(path, string(value))
	case reflect.Bool:
		visit(path, strconv.FormatBool(v.Bool()))
	case reflect.Int, reflect.Int64:
		visit(path, strconv.FormatInt(v.Int(), 10))
	case reflect.String:
		visit(path, v.String())
	}
}
