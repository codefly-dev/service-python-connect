package main

import (
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// docs/unverified.md is the list of what this agent has not been proven to
// do. A row nobody can act on is noise, so each one names a known trigger and
// links the issue that holds its definition of done.
func TestEveryUnverifiedItemHasATriggerAndAnIssue(t *testing.T) {
	content, err := os.ReadFile("docs/unverified.md")
	require.NoError(t, err)
	triggers := map[string]bool{"on-deploy": true, "on-browser": true, "on-generate": true, "on-release": true, "on-mesh": true}
	row := regexp.MustCompile("^\\| `([a-z-]+)` \\| (.+) \\| \\[#(\\d+)\\]\\(https://github\\.com/codefly-dev/service-python-connect/issues/(\\d+)\\) \\|$")
	issues := map[string]bool{}
	for _, line := range strings.Split(string(content), "\n") {
		if !strings.HasPrefix(line, "| `") {
			continue
		}
		match := row.FindStringSubmatch(line)
		require.NotNil(t, match, "row is not `trigger` | what | [#issue](url): %s", line)
		require.True(t, triggers[match[1]], "unknown trigger %q: add the verify:%s label and list it here", match[1], match[1])
		require.NotEmpty(t, strings.TrimSpace(match[2]))
		require.Equal(t, match[3], match[4], "the link text and the issue URL disagree: %s", line)
		require.False(t, issues[match[3]], "issue #%s is listed twice", match[3])
		issues[match[3]] = true
	}
}
