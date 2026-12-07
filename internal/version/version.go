package version

// Version and Commit are injected via -ldflags during release builds.
var (
	Version = "0.6.0"
	Commit  = "none"
)
