package cli_test

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"agentd.dev/agentd/internal/credentials"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
)

const testPluginName = "agentd-driver-demo"

type pluginCLIFixture struct {
	t          *testing.T
	root       string
	data       string
	plugins    string
	config     string
	configYAML string
}

func newPluginCLIFixture(t *testing.T, allowlist string) pluginCLIFixture {
	t.Helper()
	root := t.TempDir()
	t.Setenv("HOME", root)
	t.Setenv("USERPROFILE", root)
	f := pluginCLIFixture{
		t: t, root: root, data: filepath.Join(root, "data"),
		plugins: filepath.Join(root, "plugins"), config: filepath.Join(root, "config.yaml"),
	}
	if err := os.Mkdir(f.plugins, 0o700); err != nil {
		t.Fatal(err)
	}
	f.configYAML = fmt.Sprintf("data_dir: %q\nplugins_dir: %q\nhooks_dir: %q\nruntimes_dir: %q\n%s",
		f.data, f.plugins, filepath.Join(root, "hooks"), filepath.Join(root, "runtimes"), allowlist)
	f.write(f.config, f.configYAML)
	return f
}

func (f pluginCLIFixture) write(path, contents string) {
	f.t.Helper()
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		f.t.Fatal(err)
	}
}

func (f pluginCLIFixture) run(addr string, input io.Reader, args ...string) (string, string, error) {
	f.t.Helper()
	return execCLI(f.t, addr, input, append([]string{"--config", f.config, "plugin"}, args...)...)
}

func (f pluginCLIFixture) ok(args ...string) string {
	f.t.Helper()
	out, diagnostics, err := f.run("", nil, args...)
	if err != nil {
		f.t.Fatalf("%v: %v, %s", args, err, diagnostics)
	}
	return out
}

func (f pluginCLIFixture) assertConfigUnchanged() {
	f.t.Helper()
	if got := readPluginCLIFile(f.t, f.config); got != f.configYAML {
		f.t.Fatalf("config changed to %s", got)
	}
}

func readPluginCLIFile(t *testing.T, path string) string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func pluginManifest(version, options string) string {
	return fmt.Sprintf("apiVersion: agentd.dev/v1\nkind: PluginPackage\nmetadata: {name: %s, version: %q}\nspec:\n  binary: %s\n%s",
		testPluginName, version, testPluginName, options)
}

func packagePluginCLI(t *testing.T, dir, binary, manifest string) string {
	t.Helper()
	path := filepath.Join(dir, "plugin.tar.gz")
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	gz := gzip.NewWriter(file)
	tw := tar.NewWriter(gz)
	for _, entry := range []struct{ name, content string }{
		{testPluginName, binary}, {"plugin-manifest.yaml", manifest},
	} {
		if err := tw.WriteHeader(&tar.Header{Name: entry.name, Mode: 0o600, Size: int64(len(entry.content))}); err != nil {
			t.Fatal(err)
		}
		if _, err := io.WriteString(tw, entry.content); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

func decodePluginCLI[T any](t *testing.T, output string) T {
	t.Helper()
	var value T
	if err := json.Unmarshal([]byte(output), &value); err != nil {
		t.Fatalf("decode %q: %v", output, err)
	}
	return value
}

func TestPluginInstallUpgradeRollbackAndRemove(t *testing.T) {
	const first, second = "first plugin contents", "second plugin contents"
	firstSHA := fmt.Sprintf("%x", sha256.Sum256([]byte(first)))
	secondSHA := fmt.Sprintf("%x", sha256.Sum256([]byte(second)))
	snippet := func(sha string) string {
		return fmt.Sprintf("plugin_sha256_allowlist:\n  %s: %q", testPluginName, sha)
	}
	f := newPluginCLIFixture(t, snippet(firstSHA)+"\n")
	binary, manifest := filepath.Join(f.root, testPluginName), filepath.Join(f.root, "manifest.yaml")
	f.write(binary, first)
	f.write(manifest, pluginManifest("0.1.0", ""))
	result := decodePluginCLI[struct {
		Name, Kind, Version, SHA256 string
		Enabled                     bool
		AllowlistSnippet            string `json:"allowlist_snippet"`
	}](t, f.ok("install", binary, "--manifest", manifest, "--sha256", firstSHA, "--json"))
	if result.Name != testPluginName || result.Kind != "driver" || result.Version != "0.1.0" ||
		result.Enabled || result.SHA256 != firstSHA || result.AllowlistSnippet != snippet(firstSHA) {
		t.Fatalf("install result: %+v", result)
	}
	mustContain(t, f.ok("list"), "false", "disabled", "allowed", firstSHA)
	f.ok("verify")
	f.ok("enable", testPluginName)
	mustContain(t, f.ok("inspect", testPluginName, "--json"), `"enabled":true`)
	f.ok("disable", testPluginName)
	mustContain(t, f.ok("inspect", testPluginName, "--json"), `"enabled":false`)
	f.assertConfigUnchanged()

	archive := packagePluginCLI(t, f.root, second, pluginManifest("0.2.0", ""))
	mustContain(t, f.ok("install", archive, "--enable"), "0.2.0", "0.1.0", "true", snippet(secondSHA))
	detail := f.ok("inspect", testPluginName, "--json")
	mustContain(t, detail, `"enabled":true`, `"installed_version":"0.2.0"`, `"previous_version":"0.1.0"`,
		`"previous_sha256":"`+firstSHA+`"`, `"platform":"`+runtime.GOOS+"/"+runtime.GOARCH+`"`, filepath.Base(archive), "mismatch")
	f.assertConfigUnchanged()
	out, _, err := f.run("", nil, "verify", "--json")
	if err == nil {
		t.Fatal("verify accepted the old allowlist after upgrade")
	}
	mustContain(t, out, "verify_errors", "mismatch")

	mustContain(t, f.ok("rollback", testPluginName, "--json"), `"version":"0.1.0"`, firstSHA, "allowlist_reminder")
	f.ok("verify")
	if got := readPluginCLIFile(t, filepath.Join(f.plugins, testPluginName)); got != first {
		t.Fatalf("rollback binary: %q", got)
	}
	f.ok("remove", testPluginName, "--purge")
	for _, path := range []string{filepath.Join(f.plugins, testPluginName), filepath.Join(f.plugins, ".store", testPluginName)} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("%s still exists or is inaccessible: %v", path, err)
		}
	}
	f.assertConfigUnchanged()
}

func TestPluginOfflineCommands(t *testing.T) {
	f := newPluginCLIFixture(t, "")
	path := filepath.Join(f.plugins, testPluginName)
	f.write(path, "not an executable")
	for _, args := range [][]string{
		{"list"}, {"list", "--json"}, {"inspect", testPluginName}, {"verify"}, {"verify", "--json"}, {"options", "list", testPluginName},
	} {
		if _, _, err := f.run("invalid endpoint", nil, args...); err != nil {
			t.Fatalf("offline %v: %v", args, err)
		}
	}
	f.write(filepath.Join(f.plugins, "registry.json"), "{")
	out, _, err := f.run("", nil, "verify", "--json")
	if err == nil {
		t.Fatal("verify accepted a malformed registry")
	}
	mustContain(t, out, testPluginName)
}

func TestPluginOptionsCommands(t *testing.T) {
	f := newPluginCLIFixture(t, "")
	binary, manifest := filepath.Join(f.root, testPluginName), filepath.Join(f.root, "manifest.yaml")
	f.write(binary, "dummy")
	f.write(manifest, pluginManifest("0.1.0", `  optionSchemas:
    - {key: greeting_prefix, type: STRING, defaultValue: "echo:"}
    - {key: enabled_check, type: BOOL, required: true}
    - {key: api_secret, type: STRING, secret: true}
`))
	f.ok("install", binary, "--manifest", manifest)
	out, _, err := f.run("", nil, "verify")
	if err == nil {
		t.Fatal("verify accepted a missing required option")
	}
	mustContain(t, out, `required option \"enabled_check\" is missing`)
	f.ok("options", "set", testPluginName, "enabled_check=true")
	f.ok("options", "set", testPluginName, "greeting_prefix=hi:= ")
	f.ok("verify")

	const secret = " dummy-secret=secret-sentinel "
	out, diagnostics, err := f.run("", strings.NewReader(secret+"\r\n"), "options", "set", testPluginName, "--key", "api_secret", "--value-stdin")
	if err != nil || strings.Contains(out+diagnostics, "secret-sentinel") {
		t.Fatalf("set from stdin failed or exposed the value: %v", err)
	}
	out, diagnostics, err = f.run("", nil, "options", "set", testPluginName, "--key", "api_secret", "--value-stdin=secret-sentinel")
	if err == nil || strings.Contains(out+diagnostics+err.Error(), "secret-sentinel") {
		t.Fatal("invalid flags were accepted or exposed a value")
	}
	value, err := credentials.NewStore("default", f.data).Get("plugin:" + testPluginName + ":api_secret")
	if err != nil || value != secret {
		t.Fatalf("credential did not preserve value after trimming CR/LF: %v", err)
	}
	for _, args := range [][]string{
		{"inspect", testPluginName}, {"inspect", testPluginName, "--json"},
		{"options", "list", testPluginName}, {"options", "list", testPluginName, "--json"},
	} {
		out := f.ok(args...)
		if strings.Contains(out, "secret-sentinel") {
			t.Fatalf("%v exposed a secret", args)
		}
		if args[len(args)-1] == "--json" {
			mustContain(t, out, `"secret":true`, `"source":"secret-store"`, `"value":""`, `"is_set":true`, "hi:= ")
		} else {
			mustContain(t, out, "<secret:set>", "hi:= ")
		}
	}
	if strings.Contains(readPluginCLIFile(t, filepath.Join(f.data, "plugins-state.json")), "secret-sentinel") {
		t.Fatal("plugin state exposed a secret")
	}
	f.ok("options", "unset", testPluginName, "api_secret")
	f.ok("options", "unset", testPluginName, "greeting_prefix")
	mustContain(t, f.ok("options", "list", testPluginName), "<secret:unset>", "default", "echo:")
	options := decodePluginCLI[[]struct {
		Key, Value string
		IsSet      bool `json:"is_set"`
	}](t, f.ok("options", "list", testPluginName, "--json"))
	if len(options) != 3 || options[0].Key != "api_secret" || options[0].IsSet || options[0].Value != "" {
		t.Fatalf("unset options: %+v", options)
	}
}

type pluginCLIDaemon struct {
	agentdv1connect.UnimplementedDaemonServiceHandler
	statuses []*pb.PluginRuntimeStatus
	reload   func(*pb.ReloadPluginsRequest) *pb.ReloadPluginsResponse
}

func (d pluginCLIDaemon) ListPlugins(context.Context, *connect.Request[pb.ListPluginsRequest]) (*connect.Response[pb.ListPluginsResponse], error) {
	return connect.NewResponse(&pb.ListPluginsResponse{Plugins: d.statuses}), nil
}

func (d pluginCLIDaemon) ReloadPlugins(_ context.Context, req *connect.Request[pb.ReloadPluginsRequest]) (*connect.Response[pb.ReloadPluginsResponse], error) {
	return connect.NewResponse(d.reload(req.Msg)), nil
}

func TestPluginLiveListAndInspect(t *testing.T) {
	f := newPluginCLIFixture(t, "")
	binary, manifest := filepath.Join(f.root, testPluginName), filepath.Join(f.root, "manifest.yaml")
	f.write(binary, "current binary on disk")
	f.write(manifest, pluginManifest("0.3.0", ""))
	f.ok("install", binary, "--manifest", manifest, "--enable")
	addr := serveCLI(t, pluginCLIDaemon{statuses: []*pb.PluginRuntimeStatus{
		{Name: testPluginName, Kind: pb.PluginKind_PLUGIN_KIND_DRIVER, State: pb.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_LOADED,
			Generation: 3, ActiveUses: 1, ApiVersion: "1", PluginVersion: "runtime-v3", Source: "live-source",
			InstalledVersion: "stale-daemon-install", Capabilities: []string{"compact"}, LastError: "recent warning"},
		{Name: testPluginName, Kind: pb.PluginKind_PLUGIN_KIND_DRIVER, State: pb.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_DRAINING,
			Generation: 2, ActiveUses: 4, ApiVersion: "1", PluginVersion: "runtime-v2"},
		{Name: "agentd-hook-removed", Kind: pb.PluginKind_PLUGIN_KIND_HOOK, State: pb.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_DRAINING,
			Generation: 1, ActiveUses: 2},
	}})
	for _, args := range [][]string{{"list"}, {"inspect", testPluginName}} {
		for _, jsonOut := range []bool{false, true} {
			flags := append(append([]string(nil), args...), "--live")
			if jsonOut {
				flags = append(flags, "--json")
			}
			out, _, err := f.run(addr, nil, flags...)
			if err != nil {
				t.Fatal(err)
			}
			mustContain(t, out, "0.3.0", "loaded", "draining", "runtime-v3", "runtime-v2", "recent warning")
			if strings.Contains(out, "stale-daemon-install") || strings.Contains(out, "live-source") {
				t.Fatalf("lost offline provenance: %s", out)
			}
			if jsonOut {
				mustContain(t, out, `"generation":3`, `"generation":2`, `"active_uses":4`, `"api_version":"1"`, `"source":`)
			} else if args[0] == "inspect" {
				mustContain(t, out, "compact", fmt.Sprintf("%q", binary))
			}
		}
	}
	out, _, err := f.run(addr, nil, "inspect", "agentd-hook-removed", "--live", "--json")
	if err != nil {
		t.Fatal(err)
	}
	mustContain(t, out, "agentd-hook-removed", "draining", `"active_uses":2`)
	server := httptest.NewServer(http.NotFoundHandler())
	server.Close()
	for _, args := range [][]string{{"list", "--live"}, {"inspect", testPluginName, "--live"}} {
		_, _, err := f.run(server.URL, nil, args...)
		if err == nil {
			t.Fatalf("%v accepted unreachable daemon", args)
		}
		mustContain(t, err.Error(), "list daemon plugins")
	}
}

func TestPluginReloadCommand(t *testing.T) {
	f := newPluginCLIFixture(t, "")
	requests := make(chan *pb.ReloadPluginsRequest, 2)
	addr := serveCLI(t, pluginCLIDaemon{reload: func(req *pb.ReloadPluginsRequest) *pb.ReloadPluginsResponse {
		requests <- req
		out := &pb.ReloadPluginsResponse{Reloaded: []string{testPluginName}, Draining: []string{testPluginName}}
		if len(req.GetPluginNames()) != 0 {
			out.Errors = []string{"agentd-hook-reject: handshake failed"}
		}
		return out
	}})
	out, _, err := f.run(addr, nil, "reload")
	if err != nil {
		t.Fatal(err)
	}
	mustContain(t, out, "RELOADED", "DRAINING", testPluginName)
	if got := <-requests; got.GetDrainTimeoutSeconds() != 30 || len(got.GetPluginNames()) != 0 {
		t.Fatalf("reload all request: %v", got)
	}
	out, _, err = f.run(addr, nil, "reload", testPluginName, "agentd-hook-reject", "--drain-timeout", "45s", "--json")
	if err == nil {
		t.Fatal("reload succeeded despite a partial failure")
	}
	mustContain(t, out, `"reloaded"`, `"draining"`, `"errors"`, "handshake failed")
	if got := <-requests; got.GetDrainTimeoutSeconds() != 45 || strings.Join(got.GetPluginNames(), ",") != testPluginName+",agentd-hook-reject" {
		t.Fatalf("named reload request: %v", got)
	}
}
