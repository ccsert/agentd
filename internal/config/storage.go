package config

import (
	"fmt"
	"math"
	"path/filepath"
	"time"

	"github.com/knadh/koanf/v2"
)

// Koanf's weak decoding would silently convert YAML floats and booleans to integers.
func validateStorageInput(k *koanf.Koanf) error {
	for _, key := range []string{"max_record_payload_bytes", "auto_gc_interval_minutes", "auto_gc_retention_days", "auto_gc_max_bytes"} {
		switch k.Get(key).(type) {
		case int, int64, string: // String values, including environment overrides, are parsed by Koanf.
		default:
			return fmt.Errorf("%s must be an integer", key)
		}
	}
	switch k.Get("auto_gc_enabled").(type) {
	case bool, string:
		return nil
	default:
		return fmt.Errorf("auto_gc_enabled must be a boolean")
	}
}

const (
	defaultMaxRecordPayloadBytes = 256 << 10
	minRecordPayloadBytes        = 64
	defaultAutoGCIntervalMinutes = 360
	defaultAutoGCRetentionDays   = 14
)

func (c Config) validateStorageMaintenance() error {
	if c.MaxRecordPayloadBytes != 0 && c.MaxRecordPayloadBytes < minRecordPayloadBytes {
		return fmt.Errorf("max_record_payload_bytes must be zero or at least %d", minRecordPayloadBytes)
	}
	if c.AutoGCIntervalMinutes < 0 || int64(c.AutoGCIntervalMinutes) > math.MaxInt64/int64(time.Minute) {
		return fmt.Errorf("auto_gc_interval_minutes must be zero or between 1 and %d", math.MaxInt64/int64(time.Minute))
	}
	if c.AutoGCRetentionDays < 0 || int64(c.AutoGCRetentionDays) > math.MaxInt64/int64(24*time.Hour) {
		return fmt.Errorf("auto_gc_retention_days must be zero or between 1 and %d", math.MaxInt64/int64(24*time.Hour))
	}
	if c.AutoGCMaxBytes < 0 {
		return fmt.Errorf("auto_gc_max_bytes must be non-negative")
	}
	return nil
}

func (c Config) EffectiveMaxRecordPayloadBytes() int {
	if c.MaxRecordPayloadBytes == 0 {
		return defaultMaxRecordPayloadBytes
	}
	return c.MaxRecordPayloadBytes
}

func (c Config) AutoGCInterval() time.Duration {
	minutes := c.AutoGCIntervalMinutes
	if minutes == 0 {
		minutes = defaultAutoGCIntervalMinutes
	}
	return time.Duration(minutes) * time.Minute
}

func (c Config) AutoGCRetention() time.Duration {
	days := c.AutoGCRetentionDays
	if days == 0 {
		days = defaultAutoGCRetentionDays
	}
	return time.Duration(days) * (24 * time.Hour)
}

func (c Config) EffectiveScratchDir() string {
	if c.ScratchDir == "" {
		return filepath.Join(c.DataDir, "tmp")
	}
	return c.ScratchDir
}

func (c Config) EffectiveArtifactsDir() string {
	if c.ArtifactsDir == "" {
		return filepath.Join(c.DataDir, "artifacts")
	}
	return c.ArtifactsDir
}

func (c Config) RuntimeSessionsDir() string {
	if c.DataDir == "" {
		return ""
	}
	return filepath.Join(c.DataDir, "runtime-sessions")
}

func (c Config) EffectiveMaxSnapshotBytes() int64 {
	if c.MaxSnapshotBytes <= 0 {
		return 128 << 20
	}
	return c.MaxSnapshotBytes
}

func (c Config) EffectiveDefaultStorageDriver() string {
	if c.DefaultStorageDriver == "" {
		return "localfs"
	}
	return c.DefaultStorageDriver
}

// EffectiveLogFilePath returns the profile's rotating daemon log file path.
func (c Config) EffectiveLogFilePath() string {
	if c.LogFile != "" {
		return c.LogFile
	}
	if c.DataDir == "" {
		return ""
	}
	return filepath.Join(c.DataDir, "logs", "agentd.log")
}
