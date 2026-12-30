// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package version_test

import (
	"strings"
	"testing"

	"github.com/sibber5/catcher/services/relay/internal/version"
)

func TestInfo_FormatsDefaultsAndInjectedValues(t *testing.T) {
	t.Parallel()
	got := version.Info()
	if !strings.Contains(got, version.Version) || !strings.Contains(got, version.Commit) {
		t.Fatalf("Info() = %q, want Version (%q) and Commit (%q)", got, version.Version, version.Commit)
	}
}
