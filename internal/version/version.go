package version

// Version and Commit are injected via -ldflags during release builds.
var (
	Version = "0.21.0-dev"
	Commit  = "none"
)
