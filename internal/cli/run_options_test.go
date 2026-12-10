package cli_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

func captureRunSpec(t *testing.T, args ...string) *agentdv1.RunSpec {
	t.Helper()
	specs := make(chan *agentdv1.RunSpec, 1)
	addr := serveCLI(t, &mockDaemon{start: func(spec *agentdv1.RunSpec) { specs <- spec }})
	args = append([]string{"run", "--runtime", "codex", "--watch=false", "review"}, args...)
	if _, _, err := execCLI(t, addr, nil, args...); err != nil {
		t.Fatal(err)
	}
	select {
	case spec := <-specs:
		return spec
	default:
		t.Fatal("run did not send StartRun")
		return nil
	}
}

func assertRunOptionError(t *testing.T, want string, args ...string) {
	t.Helper()
	args = append([]string{"run", "--runtime", "codex", "review"}, args...)
	// An invalid endpoint makes unexpected attempts to create a daemon client fail.
	_, _, err := execCLI(t, "invalid://agentd", nil, args...)
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("%v: error = %v, want %q", args, err, want)
	}
}

func writeRunOptionFile(t *testing.T, path, contents string) string {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestRunReliabilityFlags(t *testing.T) {
	const schema = `{"type":"object","properties":{"message":{"type":"string"}}}`
	digest := strings.Repeat("ABCDEF01", 8)
	localSkill := writeRunOptionFile(t, filepath.Join(t.TempDir(), "local-review.md"), "# Local review")
	schemaFile := writeRunOptionFile(t, filepath.Join(t.TempDir(), "output.json"), schema+"\n")
	signedURL := "https://objects.example.test/review.tar.gz?signature=abc%3D&list=a,b"
	spec := captureRunSpec(t, "--idle-timeout", "120", "--tool-idle-timeout", "300", "--interaction-timeout", "60",
		"--output-schema", "@"+schemaFile, "--strict-output-schema", "--skill", localSkill,
		"--skill-bundle", "remote-review@v1.2="+signedURL+"#"+digest,
		"--skill-bundle", "second=https://objects.example.test/second.tar.gz#"+digest)
	if spec.GetIdleTimeoutSeconds() != 120 || spec.GetToolIdleTimeoutSeconds() != 300 || spec.GetInteractionTimeoutSeconds() != 60 ||
		spec.GetOutputSchemaJson() != schema+"\n" || !spec.GetStrictOutputSchema() {
		t.Fatalf("reliability options = %v", spec)
	}
	skills := spec.GetSkills()
	if len(skills) != 3 || skills[0].GetName() != "local-review" || skills[1].GetName() != "remote-review" ||
		skills[1].GetVersion() != "v1.2" || skills[2].GetName() != "second" || skills[2].GetVersion() != "" {
		t.Fatalf("skills = %v", skills)
	}
	if got := skills[1].GetBundleTransfer(); got.GetDownloadUrl() != signedURL || got.GetExpectedSha256() != strings.ToLower(digest) {
		t.Fatalf("bundle transfer = %v", got)
	}
	inline := captureRunSpec(t, "--output-schema", schema)
	if inline.GetOutputSchemaJson() != schema || inline.GetStrictOutputSchema() ||
		inline.GetIdleTimeoutSeconds() != 0 || inline.GetToolIdleTimeoutSeconds() != 0 || inline.GetInteractionTimeoutSeconds() != 0 {
		t.Fatalf("inline schema and timeout defaults = %v", inline)
	}
}

func TestRunReliabilityFlagErrors(t *testing.T) {
	for _, flag := range []string{"--idle-timeout", "--tool-idle-timeout", "--interaction-timeout"} {
		assertRunOptionError(t, flag+" must be non-negative", flag, "-1")
	}
	for _, schema := range []string{"", " ", `{"type":}`} {
		assertRunOptionError(t, "--output-schema requires non-empty valid JSON", "--output-schema", schema)
	}
	assertRunOptionError(t, "file path after @", "--output-schema", "@")
	assertRunOptionError(t, "read --output-schema", "--output-schema", "@"+filepath.Join(t.TempDir(), "missing.json"))
	digest := strings.Repeat("abcdef01", 8)
	assertRunOptionError(t, "name[@version]=url#sha256", "--skill-bundle", "review=https://example.test/archive")
	assertRunOptionError(t, "invalid skill name", "--skill-bundle", "bad/name=https://example.test/archive#"+digest)
	assertRunOptionError(t, "non-empty version", "--skill-bundle", "review@=https://example.test/archive#"+digest)
	assertRunOptionError(t, "valid HTTP(S) URL", "--skill-bundle", "review=file:///archive#"+digest)
	assertRunOptionError(t, "64 hexadecimal digits", "--skill-bundle", "review=https://example.test/archive#bad")
	assertRunOptionError(t, "conflicting sources", "--skill-bundle", "review=https://example.test/archive#"+digest,
		"--skill-bundle", "review=https://example.test/other#"+digest)
}

func TestOrchestratorWorktreeOptions(t *testing.T) {
	t.Chdir(t.TempDir())
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	const git = agentdv1.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE
	const local = agentdv1.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR
	const keep = agentdv1.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_KEEP
	const success = agentdv1.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_ON_SUCCESS
	const always = agentdv1.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_ALWAYS
	tests := []struct {
		name string
		args []string
		want *agentdv1.WorkspaceSpec
	}{
		{"no flags leave workspace defaults to the daemon", nil, nil},
		{"plain workdir stays local", []string{"--workdir", "repo"}, &agentdv1.WorkspaceSpec{Mode: local, LocalPath: filepath.Join(cwd, "repo")}},
		{"profile mode with a worktree destination", []string{"--worktree-path", "dest"}, &agentdv1.WorkspaceSpec{WorktreePath: filepath.Join(cwd, "dest")}},
		{"managed local", []string{"--local-worktree", "--workdir", "repo", "--worktree-path", "dest", "--detach-head", "--worktree-cleanup", "on_success", "--delete-branch-on-cleanup"}, &agentdv1.WorkspaceSpec{
			Mode: git, LocalPath: filepath.Join(cwd, "repo"), WorktreePath: filepath.Join(cwd, "dest"), DetachHead: true, CleanupPolicy: success, DeleteBranchOnCleanup: true,
		}},
		{"managed remote", []string{"--repo", "https://example.test/git", "--worktree-path", "dest", "--worktree-cleanup", "always"}, &agentdv1.WorkspaceSpec{
			Mode: git, RepoUrl: "https://example.test/git", WorktreePath: filepath.Join(cwd, "dest"), CleanupPolicy: always,
		}},
		{"reuse path", []string{"--reuse-worktree", "--worktree-path", "dest", "--worktree-cleanup", "keep"}, &agentdv1.WorkspaceSpec{
			Mode: git, WorktreePath: filepath.Join(cwd, "dest"), ReuseExistingWorktree: true, CleanupPolicy: keep,
		}},
		{"reuse cwd flag", []string{"--reuse-worktree", "--cwd", "repo"}, &agentdv1.WorkspaceSpec{
			Mode: git, LocalPath: filepath.Join(cwd, "repo"), ReuseExistingWorktree: true,
		}},
		{"reuse current dir", []string{"--reuse-worktree"}, &agentdv1.WorkspaceSpec{Mode: git, LocalPath: cwd, ReuseExistingWorktree: true}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := captureRunSpec(t, tc.args...).GetWorkspace()
			if !proto.Equal(got, tc.want) {
				t.Fatalf("workspace = %v, want %v", got, tc.want)
			}
		})
	}
	assertRunOptionError(t, "invalid --worktree-cleanup", "--worktree-cleanup", "sometimes")
	assertRunOptionError(t, "--worktree-cleanup requires a non-empty", "--worktree-cleanup=")
	assertRunOptionError(t, "--worktree-path requires a non-empty", "--worktree-path=")
	assertRunOptionError(t, "worktree options cannot be used", "--docker-image", "image", "--detach-head")
	assertRunOptionError(t, "worktree options cannot be used", "--workspace-plugin", "plugin", "--reuse-worktree")
}

func TestModelProviderOptions(t *testing.T) {
	t.Setenv("CLI_TEST_PROVIDER_KEY", "local-test-key")
	t.Setenv("CLI_TEST_EMPTY_PROVIDER_KEY", "")
	env := captureRunSpec(t, "--provider-base-url", "https://provider.example.test/v1",
		"--provider-wire-api", "openai-chat", "--provider-api-key-env", "CLI_TEST_PROVIDER_KEY",
		"--provider-header", "X-Client=agentd", "--provider-header", "X-Query=a=b,c")
	want := &agentdv1.ModelProviderConfig{
		ProviderId: "custom", BaseUrl: "https://provider.example.test/v1", ApiKey: "local-test-key",
		WireApi: agentdv1.ModelWireAPI_MODEL_WIRE_API_OPENAI_CHAT, Headers: map[string]string{"X-Client": "agentd", "X-Query": "a=b,c"},
	}
	if !proto.Equal(env.GetModelProvider(), want) || len(env.GetMetadata()) != 0 {
		t.Fatal("unexpected provider or vault metadata for environment key")
	}
	vault := captureRunSpec(t, "--provider-id", "magpie", "--provider-base-url", "http://127.0.0.1:3425/v1",
		"--provider-wire-api", "openai_responses", "--provider-api-key-secret", "magpie_key",
		"--secret", "magpie_key", "--secret", "another_key")
	provider := vault.GetModelProvider()
	if provider.GetProviderId() != "magpie" || provider.GetApiKey() != "{{agentd:secret:magpie_key}}" ||
		provider.GetWireApi() != agentdv1.ModelWireAPI_MODEL_WIRE_API_OPENAI_RESPONSES ||
		vault.GetMetadata()["vault_refs"] != "another_key,magpie_key" {
		t.Fatal("unexpected provider settings or vault metadata for alias")
	}
	anthropic := captureRunSpec(t, "--provider-wire-api", "anthropic-messages").GetModelProvider()
	if anthropic.GetWireApi() != agentdv1.ModelWireAPI_MODEL_WIRE_API_ANTHROPIC_MESSAGES {
		t.Fatalf("Anthropic wire API = %v", anthropic.GetWireApi())
	}
	if captureRunSpec(t).GetModelProvider() != nil {
		t.Fatal("run without provider flags must leave ModelProvider unset")
	}
	assertRunOptionError(t, "unset or empty", "--provider-api-key-env", "CLI_TEST_EMPTY_PROVIDER_KEY")
	assertRunOptionError(t, "invalid --provider-wire-api", "--provider-wire-api", "unknown")
	assertRunOptionError(t, "--provider-api-key-secret", "--provider-api-key-secret", "invalid alias")
	assertRunOptionError(t, "none of the others can be", "--provider-api-key-env", "CLI_TEST_PROVIDER_KEY", "--provider-api-key-secret", "alias")
	assertRunOptionError(t, "Key=Value", "--provider-header", "missing_separator")
	assertRunOptionError(t, "Key=Value", "--provider-header", "Bad Header=value")
	assertRunOptionError(t, "unknown flag: --provider-api-key", "--provider-api-key", "should-be-rejected")
}

func TestSkillOptions(t *testing.T) {
	root := t.TempDir()
	t.Chdir(root)
	registry := filepath.Join(root, "registry")
	cfg := writeRunOptionFile(t, filepath.Join(root, "config.yaml"), "skills_dir: "+registry+"\n")
	pack := filepath.Join(root, "package")
	manifest := writeRunOptionFile(t, filepath.Join(pack, "SKILL.md"), "---\r\nname: 'Package-Review'\r\ndescription: >-\r\n  Check the patch\r\n  and report risks.\r\n---\r\n# Review\r\n")
	named := filepath.Join(registry, "registered")
	writeRunOptionFile(t, filepath.Join(named, "SKILL.md"), "# Registered\n")
	writeRunOptionFile(t, filepath.Join(root, "registered", "SKILL.md"), "---\nname: local-copy\n---\n")
	inline := writeRunOptionFile(t, filepath.Join(root, "Inline.md"), "# Inline\n")
	got := captureRunSpec(t, "--config", cfg, "--skill", pack, "--skill", manifest, "--skill", "registered", "--skill", "./registered", "--skill", inline).GetSkills()
	want := []*agentdv1.SkillSpec{
		{Name: "package-review", Description: "Check the patch and report risks.", SourceDir: pack},
		{Name: "registered", SourceDir: named},
		{Name: "local-copy", SourceDir: filepath.Join(root, "registered")},
		{Name: "inline", Content: "# Inline\n"},
	}
	if len(got) != len(want) {
		t.Fatalf("skills = %v, want %v", got, want)
	}
	for i := range got {
		if !proto.Equal(got[i], want[i]) {
			t.Errorf("skill %d = %v, want %v", i, got[i], want[i])
		}
	}
	missingManifest := filepath.Join(root, "missing-manifest")
	if err := os.Mkdir(missingManifest, 0o700); err != nil {
		t.Fatal(err)
	}
	badName := writeRunOptionFile(t, filepath.Join(root, "bad-name", "SKILL.md"), "---\nname: ../invalid\n---\n")
	badYAML := writeRunOptionFile(t, filepath.Join(root, "bad-yaml", "SKILL.md"), "---\nname: [\n---\n")
	unclosed := writeRunOptionFile(t, filepath.Join(root, "unclosed", "SKILL.md"), "---\nname: unclosed\n---not-a-delimiter\n")
	conflict := writeRunOptionFile(t, filepath.Join(root, "other", "inline.md"), "# Different\n")
	assertRunOptionError(t, "named skill not found", "--config", cfg, "--skill", "missing-registered")
	assertRunOptionError(t, "SKILL.md", "--skill", missingManifest)
	assertRunOptionError(t, "invalid skill name", "--skill", badName)
	assertRunOptionError(t, "read SKILL.md frontmatter", "--skill", badYAML)
	assertRunOptionError(t, "missing its closing ---", "--skill", unclosed)
	assertRunOptionError(t, "conflicting sources", "--skill", inline, "--skill", conflict)
	assertRunOptionError(t, "Markdown file", "--skill", cfg)
	assertRunOptionError(t, "inline skill Markdown is empty", "--skill", writeRunOptionFile(t, filepath.Join(root, "empty.md"), "\n"))
}

func TestMCPOptions(t *testing.T) {
	root := t.TempDir()
	single := writeRunOptionFile(t, filepath.Join(root, "single.json"), `{"name":"single","transport":"http","endpoint":"https://example.test/sse","optional":true,"targetRuntimes":["codex"]}`)
	array := writeRunOptionFile(t, filepath.Join(root, "array.json"), `[{"name":"one","command":"formatter","env":{"LANG":"C"}},{"name":"two","transport":"stdio","command":"checker","args":["a,b"],"allowed_tools":["test"]}]`)
	wrapped := writeRunOptionFile(t, filepath.Join(root, "wrapped.json"), `{"mcpServers":{"z-local":{"command":"local","args":["--test"]},"a-remote":{"type":"sse","url":"http://127.0.0.1/events"}}}`)
	got := captureRunSpec(t, "--mcp", "catalog=https://example.test/mcp?k=a,b", "--mcp", "pipes=stdio:/path to/tool,--format,text with spaces",
		"--mcp", "@"+single, "--mcp", "@"+array, "--mcp", "@"+wrapped).GetMcpServers()
	want := []*agentdv1.McpServerSpec{
		{Name: "catalog", Transport: "http", Endpoint: "https://example.test/mcp?k=a,b"},
		{Name: "pipes", Transport: "stdio", Command: "/path to/tool", Args: []string{"--format", "text with spaces"}},
		{Name: "single", Transport: "http", Endpoint: "https://example.test/sse", Optional: true, TargetRuntimes: []string{"codex"}},
		{Name: "one", Transport: "stdio", Command: "formatter", Env: map[string]string{"LANG": "C"}},
		{Name: "two", Transport: "stdio", Command: "checker", Args: []string{"a,b"}, AllowedTools: []string{"test"}},
		{Name: "a-remote", Transport: "http", Endpoint: "http://127.0.0.1/events"},
		{Name: "z-local", Transport: "stdio", Command: "local", Args: []string{"--test"}},
	}
	if len(got) != len(want) {
		t.Fatalf("MCP servers = %v, want %v", got, want)
	}
	for i := range got {
		if !proto.Equal(got[i], want[i]) {
			t.Errorf("MCP server %d = %v, want %v", i, got[i], want[i])
		}
	}
	for _, value := range []string{"no-equals", "=https://example.test", "space name=https://example.test", "name=ftp://example.test",
		"name=https:///path", "name=stdio:,arg", "@", "@" + filepath.Join(root, "missing.json")} {
		assertRunOptionError(t, "want name=https://host/path, name=stdio:command,arg, or @file.json", "--mcp", value)
	}
	for _, badJSON := range []string{`[{}`, `[]`, `null`, `[null]`, `{"mcpServers":[]}`, `{"mcpServers":{"a":{"name":"b","command":"launch"}}}`,
		`{"name":"mixed","transport":"stdio","endpoint":"https://example.test","command":"launch"}`,
		`{"name":"mixed","transport":"http","endpoint":"https://example.test","command":"launch"}`,
		`{"name":"bogus","transport":"bogus","command":"launch"}`, `{"name":"invalid","wat":true}`} {
		bad := writeRunOptionFile(t, filepath.Join(root, "bad.json"), badJSON)
		assertRunOptionError(t, "or @file.json", "--mcp", "@"+bad)
	}
}

type cleanupDaemon struct {
	mockDaemon
}

func (*cleanupDaemon) CleanupRunWorkspace(_ context.Context, req *connect.Request[agentdv1.CleanupRunWorkspaceRequest]) (*connect.Response[agentdv1.CleanupRunWorkspaceResponse], error) {
	switch req.Msg.GetRunId() {
	case "active":
		return nil, connect.NewError(connect.CodeFailedPrecondition, os.ErrPermission)
	case "external":
		return connect.NewResponse(&agentdv1.CleanupRunWorkspaceResponse{Message: "workspace is not managed by agentd"}), nil
	case "managed":
		if req.Msg.GetForce() && req.Msg.GetDeleteBranch() {
			return connect.NewResponse(&agentdv1.CleanupRunWorkspaceResponse{Cleaned: true, BranchDeleted: true, Message: "removed managed worktree"}), nil
		}
	}
	return nil, connect.NewError(connect.CodeInvalidArgument, os.ErrInvalid)
}

func (*cleanupDaemon) CancelRun(_ context.Context, req *connect.Request[agentdv1.CancelRunRequest]) (*connect.Response[agentdv1.CancelRunResponse], error) {
	if req.Msg.GetRunId() == "" || req.Msg.GetCommandId() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, os.ErrInvalid)
	}
	if req.Msg.GetForceKill() && req.Msg.GetCompleteIfIdle() {
		return nil, connect.NewError(connect.CodeInvalidArgument, os.ErrInvalid)
	}
	return connect.NewResponse(&agentdv1.CancelRunResponse{
		Result: &agentdv1.CommandResult{
			CommandId:      req.Msg.GetCommandId(),
			RunId:          req.Msg.GetRunId(),
			Accepted:       true,
			DeliveryStatus: agentdv1.DeliveryStatus_DELIVERY_STATUS_STARTED,
		},
	}), nil
}

func (*cleanupDaemon) GetRun(_ context.Context, req *connect.Request[agentdv1.GetRunRequest]) (*connect.Response[agentdv1.GetRunResponse], error) {
	run := &agentdv1.GetRunResponse{
		RunId: req.Msg.GetRunId(), RuntimeId: "codex", ResolvedWorkdir: "/resolved/workdir", State: agentdv1.RunState_RUN_STATE_SUCCEEDED,
		WorkspaceSummary: &agentdv1.WorkspaceSummary{
			Mode: agentdv1.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE, ManagedWorktree: req.Msg.GetRunId() == "managed",
			CleanupPolicy: agentdv1.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_ON_SUCCESS,
		},
	}
	switch req.Msg.GetRunId() {
	case "usage":
		run.Usage = &agentdv1.UsageMetrics{InputTokens: 120, OutputTokens: 30, ContextUsedTokens: 77700, ContextWindowTokens: 475000}
	case "handoff":
		run.WorkspaceSummary.DiffStats = &agentdv1.WorkspaceDiffStats{FilesChanged: 2, Additions: 5, Deletions: 1, Dirty: true}
		run.AppliedSkills = []*agentdv1.SkillReceipt{{Name: "review"}, {Name: "lint"}}
		run.StructuredOutput = &agentdv1.StructuredOutputResult{Validated: true, ValidationError: "missing result"}
		run.RecoveryHandoff = &agentdv1.RecoveryHandoff{
			Classification: agentdv1.RecoveryClassification_RECOVERY_CLASSIFICATION_DIRTY_WORKSPACE,
			Recommendation: "inspect changes",
		}
	case "validated":
		run.StructuredOutput = &agentdv1.StructuredOutputResult{Validated: true, Valid: true}
	case "unvalidated":
		run.StructuredOutput = &agentdv1.StructuredOutputResult{}
	}
	return connect.NewResponse(run), nil
}

func TestUsageRunStatus(t *testing.T) {
	addr := serveCLI(t, &cleanupDaemon{})
	for _, tc := range []struct{ lang, usage, context string }{
		{"en", "Token usage", "Context window"},
		{"zh", "Token 用量", "上下文占用"},
	} {
		out, _, err := execCLI(t, addr, nil, "--lang", tc.lang, "status", "usage")
		if err != nil {
			t.Fatal(err)
		}
		mustContain(t, out, tc.usage, tc.context, "77.7k / 475k (16%)")
	}
}

func TestRunReliabilityStatusCLI(t *testing.T) {
	addr := serveCLI(t, &cleanupDaemon{})
	out, _, err := execCLI(t, addr, nil, "status", "handoff")
	if err != nil {
		t.Fatal(err)
	}
	mustContain(t, out, "Diff stats", "2 files, +5/-1, dirty=true", "Applied skills", "2 (review, lint)",
		"Structured output", "invalid (missing result)", "Recovery handoff", "dirty_workspace", "inspect changes")
	out, _, err = execCLI(t, addr, nil, "status", "validated")
	if err != nil {
		t.Fatal(err)
	}
	mustContain(t, out, "Structured output", "valid")
	out, _, err = execCLI(t, addr, nil, "status", "unvalidated")
	if err != nil || strings.Contains(out, "Structured output") {
		t.Fatalf("unvalidated output = %q, %v", out, err)
	}
}

func TestWorkspaceCleanupAndRunStatus(t *testing.T) {
	addr := serveCLI(t, &cleanupDaemon{})
	out, _, err := execCLI(t, addr, nil, "workspace-cleanup", "managed", "--force", "--delete-branch", "--json")
	var cleaned agentdv1.CleanupRunWorkspaceResponse
	if err != nil || protojson.Unmarshal([]byte(out), &cleaned) != nil || !cleaned.GetCleaned() || !cleaned.GetBranchDeleted() {
		t.Fatalf("cleanup = %q, %v", out, err)
	}
	out, _, err = execCLI(t, addr, nil, "workspace-cleanup", "external")
	if err != nil {
		t.Fatal(err)
	}
	mustContain(t, out, "Cleaned", "Branch deleted", "false", "workspace is not managed")
	if _, _, err := execCLI(t, addr, nil, "workspace-cleanup", "active"); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("active cleanup error = %v", err)
	}
	if _, _, err := execCLI(t, addr, nil, "workspace-cleanup"); err == nil {
		t.Fatal("cleanup accepted a missing run ID")
	}
	out, _, err = execCLI(t, addr, nil, "status", "external")
	if err != nil {
		t.Fatal(err)
	}
	mustContain(t, out, "external", "Resolved workdir", "/resolved/workdir", "Managed worktree", "false", "Cleanup policy", "on_success")
	out, _, err = execCLI(t, addr, nil, "status", "managed", "--json")
	var run agentdv1.GetRunResponse
	if err != nil || protojson.Unmarshal([]byte(out), &run) != nil || run.GetResolvedWorkdir() != "/resolved/workdir" || !run.GetWorkspaceSummary().GetManagedWorktree() {
		t.Fatalf("status = %q, %v", out, err)
	}
	out, _, err = execCLI(t, addr, nil, "cancel", "managed", "--complete-if-idle", "--reason", "done")
	if err != nil {
		t.Fatalf("cancel --complete-if-idle: %v", err)
	}
	mustContain(t, out, "accepted=true")
	if _, _, err := execCLI(t, addr, nil, "cancel", "managed", "--force", "--complete-if-idle"); err == nil {
		t.Fatal("cancel accepted mutually exclusive --force and --complete-if-idle")
	}
}
