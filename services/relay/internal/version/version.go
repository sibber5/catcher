// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

// Package version holds build-time version metadata injected via -ldflags.
package version

import "fmt"

// Version is the build version, overridable via -ldflags "-X ...".
var Version = "dev"

// Commit is the build VCS commit, overridable via -ldflags "-X ...".
var Commit = "unknown"

// BuildDate is the build timestamp, overridable via -ldflags "-X ...".
var BuildDate = "unknown"

// Info returns a formatted build version string.
func Info() string {
	return fmt.Sprintf("%s (commit %s, built %s)", Version, Commit, BuildDate)
}
