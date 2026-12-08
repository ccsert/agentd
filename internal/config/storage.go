package config

import "path/filepath"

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
