package version

// Version and Commit are injected via -ldflags during release builds.
var (
	Version = "0.4.0"
	Commit  = "none"
)
