package version

import "fmt"

// Set at build time with -ldflags "-X .../internal/version.Version=v0.1.0".
var (
	Version = "dev"
	Commit  = "none"
	Date    = "unknown"
)

func String() string {
	return fmt.Sprintf("%s (commit %s, built %s)", Version, Commit, Date)
}
