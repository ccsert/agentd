package spi

import (
	"slices"
	"testing"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestMergeRunEnvironment(t *testing.T) {
	spec := &agentdv1.RunSpec{
		AgentVisibility: agentdv1.AgentVisibility_AGENT_VISIBILITY_SIBLINGS_READONLY,
		Workspace: &agentdv1.WorkspaceSpec{
			EnvVars: map[string]string{
				"GITHUB_TOKEN": "tok-123",
				"PATH":         "/custom/bin",
			},
		},
		RunCredentials: map[string]string{
			ScopedRunIDEnv:          "run-1",
			ScopedWorkspaceGroupEnv: "grp-1",
			ScopedRunTokenEnv:       "scoped-tok",
			ScopedEndpointEnv:       "unix:///tmp/agentd.sock",
			"unrelated_secret":      "must-not-be-exported",
		},
	}

	got, err := MergeRunEnvironment([]string{"PATH=/usr/bin", "KEEP=1"}, spec)
	if err != nil {
		t.Fatalf("MergeRunEnvironment: %v", err)
	}
	for _, want := range []string{
		"KEEP=1",
		"PATH=/custom/bin",
		"GITHUB_TOKEN=tok-123",
		"AGENTD_RUN_ID=run-1",
		"AGENTD_WORKSPACE_GROUP=grp-1",
		"AGENTD_RUN_TOKEN=scoped-tok",
		"AGENTD_ENDPOINT=unix:///tmp/agentd.sock",
	} {
		if !slices.Contains(got, want) {
			t.Fatalf("missing %q in %v", want, got)
		}
	}
	if slices.Contains(got, "PATH=/usr/bin") {
		t.Fatalf("stale PATH entry remained in %v", got)
	}
	if slices.Contains(got, "unrelated_secret=must-not-be-exported") {
		t.Fatalf("unrelated run credential leaked into env: %v", got)
	}

	if _, err := MergeRunEnvironment(nil, &agentdv1.RunSpec{
		Workspace: &agentdv1.WorkspaceSpec{EnvVars: map[string]string{"BAD=KEY": "1"}},
	}); err == nil {
		t.Fatal("expected invalid env key to be rejected")
	}
}
