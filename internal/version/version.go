// Package version reports the version of the command line tools.
package version

import "runtime/debug"

// Of returns the version set by the release build, or the module version.
func Of(released string) string {
	if released != "" {
		return released
	}
	if bi, ok := debug.ReadBuildInfo(); ok && bi.Main.Version != "" {
		return bi.Main.Version
	}
	return "devel"
}
