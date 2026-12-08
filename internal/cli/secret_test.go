package cli_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"agentd.dev/agentd/internal/vault"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/encoding/protojson"
)

const (
	vaultFixtureToken = "ghp_0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"
	vaultRotatedToken = "ghp_ZYXWVUTSRQPONMLKJIHGFEDCBA9876543210"
	githubPlaceholder = "{{agentd:secret:github_token}}"
)

type secretCLIFixture struct {
	t      *testing.T
	data   string
	config string
}

func newSecretCLIFixture(t *testing.T) secretCLIFixture {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("HOME", dir)
	t.Setenv("USERPROFILE", dir)
	t.Setenv("AGENTD_DATA_DIR", filepath.Join(dir, "data"))
	f := secretCLIFixture{t: t, data: filepath.Join(dir, "data"), config: filepath.Join(dir, "config.yaml")}
	f.write(f.config, fmt.Sprintf("data_dir: %q\n", f.data))
	return f
}

func (f secretCLIFixture) write(path, value string) {
	f.t.Helper()
	if err := os.WriteFile(path, []byte(value), 0o600); err != nil {
		f.t.Fatal(err)
	}
}

func (f secretCLIFixture) run(addr string, input io.Reader, args ...string) (string, string, error) {
	f.t.Helper()
	return execCLI(f.t, addr, input, append([]string{"--profile", "vault-cli", "--config", f.config}, args...)...)
}

func (f secretCLIFixture) ok(addr string, input io.Reader, args ...string) string {
	f.t.Helper()
	out, stderr, err := f.run(addr, input, args...)
	if err != nil || stderr != "" {
		f.t.Fatalf("%s failed: %v, stderr %q", args[0], err, stderr)
	}
	return out
}

func (f secretCLIFixture) setGitHub() string {
	f.t.Helper()
	return f.ok("", strings.NewReader(vaultFixtureToken+"\r\n"), "secret", "set", "github_token", "--value-stdin",
		"--env", "GITHUB_TOKEN", "--description", "GitHub CI", "--allow-runtime", "example",
		"--allow-host", "api.github.com", "--tag", "ci", "--tag", "github", "--json")
}

func assertNoSecret(t *testing.T, output string, values ...string) {
	t.Helper()
	for _, value := range values {
		if strings.Contains(output, value) {
			t.Fatal("output contains a plaintext secret")
		}
	}
}

func decodeSecretJSON[T any](t *testing.T, output string) T {
	t.Helper()
	var result T
	if err := json.Unmarshal([]byte(output), &result); err != nil {
		t.Fatalf("decode CLI JSON: %v", err)
	}
	return result
}

func TestSecretCLILifecycle(t *testing.T) {
	f := newSecretCLIFixture(t)
	set := f.setGitHub()
	assertNoSecret(t, set, vaultFixtureToken)
	original := decodeSecretJSON[vault.SecretSummary](t, set)
	if original.Name != "github_token" || original.Placeholder != githubPlaceholder || original.EnvVar != "GITHUB_TOKEN" ||
		original.Version != 1 || original.Fingerprint == "" || !original.IsSet || original.Description != "GitHub CI" ||
		!slices.Equal(original.AllowedRuntimes, []string{"example"}) || !slices.Equal(original.AllowedHosts, []string{"api.github.com"}) ||
		!slices.Equal(original.Tags, []string{"ci", "github"}) {
		t.Fatal("set returned incorrect metadata")
	}

	const multiline = "-----BEGIN PRIVATE KEY-----\r\nsynthetic-fixture-line\r\n-----END PRIVATE KEY-----\n\n"
	path := filepath.Join(t.TempDir(), "key.pem")
	f.write(path, multiline)
	setFile := f.ok("", nil, "secret", "set", "pem_key", "--value-file", path)
	assertNoSecret(t, setFile, multiline, "synthetic-fixture-line")
	mustContain(t, setFile, "pem_key", "PEM_KEY", "VERSION", "FINGERPRINT")

	list := f.ok("", nil, "secret", "list")
	assertNoSecret(t, list, vaultFixtureToken, "synthetic-fixture-line")
	mustContain(t, list, "NAME", "IS SET", githubPlaceholder, "pem_key")
	filtered := f.ok("", nil, "secret", "list", "--tag", "ci", "--json")
	assertNoSecret(t, filtered, vaultFixtureToken)
	items := decodeSecretJSON[[]vault.SecretSummary](t, filtered)
	if len(items) != 1 || items[0].Name != original.Name {
		t.Fatal("list did not filter secrets by tag")
	}

	inspect := f.ok("", nil, "secret", "inspect", "github_token")
	assertNoSecret(t, inspect, vaultFixtureToken)
	mustContain(t, inspect, githubPlaceholder, "GitHub CI", "api.github.com", "example", original.Fingerprint)
	inspectJSON := f.ok("", nil, "secret", "inspect", "github_token", "--json")
	assertNoSecret(t, inspectJSON, vaultFixtureToken)
	if got := decodeSecretJSON[vault.SecretSummary](t, inspectJSON); got.Fingerprint != original.Fingerprint || got.Version != original.Version {
		t.Fatal("inspect returned different metadata from set")
	}
	if got := f.ok("", nil, "secret", "reveal", "github_token", "--raw"); got != vaultFixtureToken {
		t.Fatal("stdin value did not lose exactly one CRLF")
	}
	if got := f.ok("", nil, "secret", "reveal", "github_token"); got != vaultFixtureToken+"\n" {
		t.Fatal("reveal did not add a trailing newline")
	}
	for _, raw := range []bool{false, true} {
		args := []string{"secret", "reveal", "pem_key"}
		if raw {
			args = append(args, "--raw")
		}
		if got := f.ok("", nil, args...); got != multiline {
			t.Fatal("file input did not preserve exact PEM bytes")
		}
	}

	rotated := f.ok("", strings.NewReader(vaultRotatedToken+"\n"), "secret", "rotate", "github_token", "--value-stdin", "--json")
	assertNoSecret(t, rotated, vaultFixtureToken, vaultRotatedToken)
	replacement := decodeSecretJSON[vault.SecretSummary](t, rotated)
	if replacement.Version != original.Version+1 || replacement.Fingerprint == "" ||
		replacement.Fingerprint == original.Fingerprint || replacement.UpdatedAt.Before(original.UpdatedAt) {
		t.Fatal("rotate did not advance secret metadata")
	}
	if got := f.ok("", nil, "secret", "reveal", "github_token", "--raw"); got != vaultRotatedToken {
		t.Fatal("rotate did not replace the secret value")
	}
	index, err := os.ReadFile(filepath.Join(f.data, "vault-index.json"))
	if err != nil {
		t.Fatal(err)
	}
	assertNoSecret(t, string(index), vaultFixtureToken, vaultRotatedToken, "synthetic-fixture-line")
	f.ok("", nil, "secret", "rm", "github_token")
	for _, operation := range []string{"inspect", "reveal"} {
		if out, _, err := f.run("", nil, "secret", operation, "github_token"); err == nil || out != "" {
			t.Fatalf("%s succeeded after removal", operation)
		}
	}
}

func TestSecretCLIRejectsInvalidInput(t *testing.T) {
	f := newSecretCLIFixture(t)
	for _, tc := range []struct {
		flags []string
		want  string
	}{
		{nil, "provide exactly one"},
		{[]string{"--value-stdin", "--value-file", "ignored"}, "provide exactly one"},
		{[]string{"--value-stdin", "--value-file="}, "provide exactly one"},
		{[]string{"--value-file", t.TempDir()}, "regular file"},
		{[]string{"--value-stdin", "--env", "LD_PRELOAD"}, "reserved vault environment variable"},
	} {
		out, stderr, err := f.run("", strings.NewReader(vaultFixtureToken+"\n"), append([]string{"secret", "set", "github_token"}, tc.flags...)...)
		assertNoSecret(t, out+stderr, vaultFixtureToken)
		if err == nil || !strings.Contains(err.Error(), tc.want) || out != "" {
			t.Fatalf("set with %v: wanted %q, got %v", tc.flags, tc.want, err)
		}
	}
}

func TestSecretCLITokenizeAndExport(t *testing.T) {
	f := newSecretCLIFixture(t)
	f.setGitHub()

	inputPath := filepath.Join(t.TempDir(), "input.txt")
	f.write(inputPath, "known="+vaultFixtureToken+"\n")
	text := f.ok("", nil, "secret", "tokenize", "--in", inputPath)
	if text != "known="+githubPlaceholder+"\n" {
		t.Fatal("tokenize did not replace the stored value")
	}
	out := f.ok("", strings.NewReader("new="+vaultRotatedToken), "secret", "tokenize", "--auto-store", "--json")
	assertNoSecret(t, out, vaultRotatedToken)
	report := decodeSecretJSON[struct {
		Tokenized  string   `json:"tokenized"`
		Referenced []string `json:"referenced"`
		AutoStored []string `json:"auto_stored"`
	}](t, out)
	if len(report.AutoStored) != 1 || !slices.Equal(report.AutoStored, report.Referenced) ||
		!strings.HasPrefix(report.AutoStored[0], "auto_") ||
		report.Tokenized != "new="+vault.FormatPlaceholder(report.AutoStored[0]) {
		t.Fatal("tokenize did not report the auto-stored alias")
	}
	if got := f.ok("", nil, "secret", "reveal", report.AutoStored[0], "--raw"); got != vaultRotatedToken {
		t.Fatal("auto-stored alias did not resolve to the detected value")
	}

	metadata := f.ok("", nil, "secret", "export-magpie", "--tag", "ci", "--runtime", "example")
	assertNoSecret(t, metadata, vaultFixtureToken, vaultRotatedToken)
	rules := decodeSecretJSON[vault.MagpieExportBundle](t, metadata).Rules
	if len(rules) != 1 || rules[0].Placeholder != githubPlaceholder || rules[0].Value != "" {
		t.Fatal("metadata-only export contains incorrect rules")
	}
	out, stderr, err := f.run("", nil, "secret", "export-magpie", "--include-values", "--json")
	assertNoSecret(t, out+stderr, vaultFixtureToken, vaultRotatedToken)
	if err == nil || !strings.Contains(err.Error(), "--include-values requires --out") || out != "" {
		t.Fatalf("expected export to reject missing destination, got %v", err)
	}

	privatePath := filepath.Join(t.TempDir(), "magpie.json")
	f.write(privatePath, "old contents")
	if runtime.GOOS != "windows" {
		if err := os.Chmod(privatePath, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	out = f.ok("", nil, "secret", "export-magpie", "--include-values", "--out", privatePath, "--tag", "ci", "--json")
	assertNoSecret(t, out, vaultFixtureToken, vaultRotatedToken)
	summary := decodeSecretJSON[struct {
		Path          string `json:"path"`
		RuleCount     int    `json:"rule_count"`
		IncludeValues bool   `json:"include_values"`
	}](t, out)
	if summary.Path != privatePath || summary.RuleCount != 1 || !summary.IncludeValues {
		t.Fatal("export returned an incorrect summary")
	}
	data, err := os.ReadFile(privatePath)
	if err != nil {
		t.Fatal(err)
	}
	rules = decodeSecretJSON[vault.MagpieExportBundle](t, string(data)).Rules
	if len(rules) != 1 || rules[0].Value != vaultFixtureToken {
		t.Fatal("private export did not contain the selected value")
	}
	if runtime.GOOS != "windows" {
		info, err := os.Stat(privatePath)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("private export mode = %o, want 0600", info.Mode().Perm())
		}
	}
}

func TestRunVaultSecretsRPC(t *testing.T) {
	f := newSecretCLIFixture(t)
	f.setGitHub()
	specs := make(chan *agentdv1.RunSpec, 3)
	addr := serveCLI(t, &mockDaemon{start: func(spec *agentdv1.RunSpec) { specs <- spec }})
	run := func(args ...string) {
		t.Helper()
		f.ok(addr, nil, append([]string{"run", "--runtime", "example", "--watch=false"}, args...)...)
	}

	run("--secret", "github_token", "--secret", "github_token", "use "+githubPlaceholder)
	explicit := <-specs
	if explicit.GetMetadata()["vault_secrets"] != "github_token" || explicit.GetPrompt() != "use "+githubPlaceholder {
		t.Fatal("run did not send the deduplicated explicit alias")
	}

	attachment := filepath.Join(t.TempDir(), "notes.txt")
	f.write(attachment, vaultRotatedToken)
	run("--secret", "github_token", "--auto-vault-secrets", "--attach", attachment, "use "+vaultFixtureToken+" and "+vaultRotatedToken)
	auto := <-specs
	assertNoSecret(t, auto.String(), vaultFixtureToken, vaultRotatedToken)
	refs := vault.ExtractReferences(auto.GetPrompt())
	if len(refs) != 2 || !strings.HasPrefix(refs[0], "auto_") || refs[1] != "github_token" ||
		auto.GetPrompt() != "use "+githubPlaceholder+" and "+vault.FormatPlaceholder(refs[0]) ||
		auto.GetMetadata()["vault_secrets"] != strings.Join(refs, ",") {
		t.Fatal("run did not send the tokenized prompt and sorted alias union")
	}
	if parts := auto.GetInputParts(); len(parts) != 1 || parts[0].GetKind() != "file_ref" || parts[0].GetPath() != attachment {
		t.Fatal("run changed the attachment reference")
	}

	out, _, err := f.run(addr, nil, "run", "--runtime", "example", "--watch=false", "--secret", "Invalid Name", "hello")
	if err == nil || !strings.Contains(err.Error(), "invalid vault secret name") || out != "" {
		t.Fatalf("run did not reject an invalid alias: %v", err)
	}
	select {
	case <-specs:
		t.Fatal("run sent an RPC for the invalid alias")
	default:
	}
}

func TestSteerVaultSecretsRPC(t *testing.T) {
	f := newSecretCLIFixture(t)
	inputs := make(chan string, 1)
	addr := serveCLI(t, &mockDaemon{deliver: func(req *agentdv1.DeliverInputRequest) *agentdv1.CommandResult {
		inputs <- req.GetInput().GetContent()
		return &agentdv1.CommandResult{Accepted: true}
	}})
	f.ok(addr, nil, "steer", "run-1", "--auto-vault-secrets", "new token "+vaultRotatedToken)
	content := <-inputs
	assertNoSecret(t, content, vaultRotatedToken)
	refs := vault.ExtractReferences(content)
	if len(refs) != 1 || !strings.HasPrefix(refs[0], "auto_") || content != "new token "+vault.FormatPlaceholder(refs[0]) {
		t.Fatal("steer did not send the tokenized message")
	}
	if got := f.ok("", nil, "secret", "reveal", refs[0], "--raw"); got != vaultRotatedToken {
		t.Fatal("steer did not store the detected value locally")
	}
}

func TestWatchVaultSecretsRPC(t *testing.T) {
	f := newSecretCLIFixture(t)
	f.setGitHub()
	const unknown = "{{agentd:secret:unknown}}"
	fieldJSON := fmt.Sprintf("{\"token\":%q}", githubPlaceholder)
	records := []*agentdv1.RecordEnvelope{
		{Payload: &agentdv1.RecordEnvelope_SemanticEvent{SemanticEvent: &agentdv1.SemanticEvent{
			Kind: agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA,
			Text: githubPlaceholder + " " + unknown, ArgumentsJson: fieldJSON, ResultJson: fieldJSON,
		}}},
		{Payload: &agentdv1.RecordEnvelope_ControlEvent{ControlEvent: &agentdv1.ControlEvent{
			Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED, Message: githubPlaceholder,
			Failure: &agentdv1.FailureDetail{Message: githubPlaceholder}, Interaction: &agentdv1.InteractionRequest{Prompt: githubPlaceholder},
		}}},
		{Payload: &agentdv1.RecordEnvelope_NativeFrame{NativeFrame: &agentdv1.NativeFrame{RawJson: fieldJSON}}},
	}
	addr := serveCLI(t, &mockDaemon{subscribe: func(_ context.Context, _ *agentdv1.SubscribeEventsRequest, stream *connect.ServerStream[agentdv1.SubscribeEventsResponse]) error {
		for _, record := range records {
			if err := stream.Send(&agentdv1.SubscribeEventsResponse{Record: record}); err != nil {
				return err
			}
		}
		return nil
	}})
	watch := func(args ...string) string {
		t.Helper()
		return f.ok(addr, nil, append([]string{"watch", "run-1", "--follow=false"}, args...)...)
	}
	safe := watch()
	assertNoSecret(t, safe, vaultFixtureToken)
	mustContain(t, safe, githubPlaceholder, unknown)
	revealed := watch("--reveal-secrets")
	mustContain(t, revealed, vaultFixtureToken, unknown)
	assertNoSecret(t, revealed, githubPlaceholder)

	safe = watch("--json")
	assertNoSecret(t, safe, vaultFixtureToken)
	if strings.Count(safe, githubPlaceholder) != 7 {
		t.Fatal("default JSON watch changed the placeholders")
	}
	revealed = watch("--reveal-secrets", "--json")
	assertNoSecret(t, revealed, githubPlaceholder)
	if strings.Count(revealed, vaultFixtureToken) != 7 {
		t.Fatal("JSON watch did not reveal all requested fields")
	}
	for line := range strings.SplitSeq(strings.TrimSpace(revealed), "\n") {
		if err := protojson.Unmarshal([]byte(line), &agentdv1.RecordEnvelope{}); err != nil {
			t.Fatalf("revealed JSON record is invalid: %v", err)
		}
	}
}
