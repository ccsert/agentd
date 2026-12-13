package transport

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"agentd.dev/agentd/internal/core"
)

func TestStartupHintRespectsFailureOrigin(t *testing.T) {
	workspace := func(msg string) error { return fmt.Errorf("%w: %s", core.ErrWorkspacePrecondition, msg) }
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"model with digits", errors.New("requested model v401 unavailable"), "requested model"},
		{"runtime account", errors.New("runtime authentication failed, status 403"), ""},
		{"control socket", errors.New("MCP connection refused on port 14031"), "MCP"},
		{"executable", errors.New("exec: executable file not found in PATH: no such file or directory"), "runtime executable"},
		{"workspace", workspace("git: unable to access private-url: The requested URL returned error: 403"), "git repository"},
		{"workspace digits", workspace("cannot prepare directory /tmp/attempt-401"), ""},
		{"branch digits", workspace("couldn't find remote ref refs/heads/work-403"), "requested git branch"},
		{"path", workspace("stat /tmp/fixture-private-path: no such file or directory"), "requested local workspace"},
		{"nil", nil, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := classifyStartupHint(tc.err)
			if (tc.want == "" && got != "") || !strings.Contains(got, tc.want) || strings.Contains(got, "private-") || strings.Contains(got, "refs/heads") {
				t.Fatalf("unexpected hint %q for %s", got, tc.name)
			}
		})
	}
}
