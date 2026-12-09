package version

// Version and Commit are injected via -ldflags during release builds.
var (
	Version = "0.18.2"
	Commit  = "none"
)
