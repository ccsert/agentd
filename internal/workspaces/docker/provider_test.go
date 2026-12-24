package docker

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

const (
	fakeDirEnv  = "AGENTD_TEST_DOCKER_STATE"
	fakeCaseEnv = "AGENTD_TEST_DOCKER_CASE"
	testToken   = "example-secret-with spaces and = signs"
	sessionID   = "session/1|test"
)

var fakeID = strings.Repeat("a", 64)

func TestPrepareContainerLifecycle(t *testing.T) {
	p, fake := newFakeProvider(t, Options{WorkspacesDir: filepath.Join(t.TempDir(), "source,with spaces")})
	spec := &agentdv1.WorkspaceSpec{
		ContainerImage: " alpine:3.22 ",
		EnvVars:        map[string]string{"WORKSPACE_TOKEN": testToken},
	}
	workspace, err := p.Prepare(t.Context(), sessionID, spec)
	if err != nil {
		t.Fatal(err)
	}
	root, err := realDirectory(p.workspacesDir)
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "dk-"+shortHash(sessionID))
	if workspace.Driver != "docker" || workspace.ContainerID != fakeID || workspace.ContainerWorkdir != "/workspace" ||
		workspace.Path != dir || !workspace.ManagedWT || p.Mode() != agentdv1.WorkspaceMode_WORKSPACE_MODE_DOCKER {
		t.Fatalf("unexpected workspace: %+v", workspace)
	}
	if _, err := realDirectory(dir); err != nil {
		t.Fatal(err)
	}
	calls := readCalls(t, fake)
	assertActions(t, calls, "inspect", "run", "inspect")
	run := calls[1]
	name := "agentd-ws-" + shortHash(sessionID)
	for flag, want := range map[string]string{
		"--name": name, "--network": "bridge", "--cap-drop": "ALL",
		"--security-opt": "no-new-privileges:true", "--workdir": "/workspace", "-e": "WORKSPACE_TOKEN",
	} {
		if got := flagValue(run.Args, flag); got != want {
			t.Errorf("%s: got %q, want %q", flag, got, want)
		}
	}
	if workspace.Sandbox == nil || workspace.Sandbox.Workdir() != "/workspace" {
		t.Fatalf("expected isolated SandboxExecutor attached to PreparedWorkspace")
	}
	if !slices.Contains(run.Args, "agentd.managed=true") || !slices.Contains(run.Args, "agentd.session="+sessionID) ||
		!slices.Equal(run.Args[len(run.Args)-3:], []string{"alpine:3.22", "sleep", "infinity"}) {
		t.Fatal("expected session labels and the detached sleep command")
	}
	mount, err := csv.NewReader(strings.NewReader(flagValue(run.Args, "--mount"))).Read()
	if err != nil || !slices.Equal(mount, []string{"type=bind", "source=" + dir, "target=/workspace"}) {
		t.Fatalf("unexpected bind mount: %q, %v", mount, err)
	}
	if run.Token != testToken || strings.Contains(strings.Join(run.Args, "\n"), testToken) {
		t.Fatal("expected token in Docker process environment and absent from argv")
	}

	// A fresh provider instance must discover and reuse the existing container.
	reopened := NewWithOptions(Options{WorkspacesDir: p.workspacesDir, DockerBinary: p.dockerBin})
	reopened.dockerPrefixArgs = p.dockerPrefixArgs
	reused, err := reopened.Prepare(t.Context(), sessionID, spec)
	if err != nil || reused.ContainerID != workspace.ContainerID || reused.Path != workspace.Path || reused.Sandbox == nil {
		t.Fatalf("reuse = %+v, %v", reused, err)
	}
	state := readState(t, fake)
	state.Running = false
	writeJSON(t, fakeStatePath(fake, name), state)
	restarted, err := p.Prepare(t.Context(), sessionID, spec)
	if err != nil || restarted.ContainerID != workspace.ContainerID || restarted.Path != workspace.Path || restarted.Sandbox == nil {
		t.Fatalf("restart = %+v, %v", restarted, err)
	}
	var cleaner spi.WorkspaceCleaner = p
	if err := cleaner.Cleanup(t.Context(), sessionID, workspace); err != nil {
		t.Fatal(err)
	}
	if err := cleaner.Cleanup(t.Context(), sessionID, workspace); err != nil {
		t.Fatalf("repeated cleanup: %v", err)
	}
	calls = readCalls(t, fake)
	assertActions(t, calls, "inspect", "run", "inspect", "inspect", "inspect", "start", "inspect", "inspect", "rm", "inspect")
	if !slices.Equal(calls[5].Args, []string{"start", name}) || !slices.Equal(calls[8].Args, []string{"rm", "-f", workspace.ContainerID}) {
		t.Fatal("expected start and force remove for the session's container")
	}
	if _, err := realDirectory(dir); err != nil {
		t.Fatalf("cleanup removed the host workspace: %v", err)
	}
}

func TestPrepareSerializesSession(t *testing.T) {
	p, fake := newFakeProvider(t, Options{WorkspacesDir: t.TempDir(), DefaultImage: "alpine", DefaultNetworkMode: "bridge"})
	var workers sync.WaitGroup
	for range 6 {
		workers.Go(func() {
			got, err := p.Prepare(t.Context(), sessionID, &agentdv1.WorkspaceSpec{ContainerWorkdir: " /code "})
			if err != nil || got.ContainerID != fakeID || got.ContainerWorkdir != "/code" {
				t.Errorf("prepare = %+v, %v", got, err)
			}
		})
	}
	workers.Wait()
	calls := readCalls(t, fake)
	assertActions(t, calls, "inspect", "run", "inspect", "inspect", "inspect", "inspect", "inspect", "inspect")
	if flagValue(calls[1].Args, "--network") != "bridge" || !slices.Contains(calls[1].Args, "alpine") {
		t.Fatal("configured Docker defaults were ignored")
	}
	if len(p.sessions) != 0 {
		t.Fatal("released session lock was retained")
	}
}

func TestPrepareLocalPath(t *testing.T) {
	parent := t.TempDir()
	allowed, outside := filepath.Join(parent, "allowed"), filepath.Join(parent, "allowed-other")
	for _, dir := range []string{allowed, outside} {
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	p, fake := newFakeProvider(t, Options{AllowedHostRoots: []string{allowed}, DefaultImage: "alpine"})
	workspace, err := p.Prepare(t.Context(), sessionID, &agentdv1.WorkspaceSpec{LocalPath: allowed})
	real, realErr := realDirectory(allowed)
	if err != nil || realErr != nil || workspace.Path != real || workspace.ManagedWT {
		t.Fatalf("local workspace = %+v, %v (%v)", workspace, err, realErr)
	}
	t.Run("sibling with same prefix", func(t *testing.T) {
		_, err := p.Prepare(t.Context(), "another session", &agentdv1.WorkspaceSpec{LocalPath: outside})
		if err == nil || !strings.Contains(err.Error(), "outside configured allowed host roots") {
			t.Fatalf("expected allowlist rejection, got %v", err)
		}
	})
	t.Run("symlink to outside", func(t *testing.T) {
		link := filepath.Join(allowed, "escape")
		if err := os.Symlink(outside, link); err != nil {
			t.Skipf("cannot create test symlink: %v", err)
		}
		_, err := p.Prepare(t.Context(), "symlink session", &agentdv1.WorkspaceSpec{LocalPath: link})
		if err == nil || !strings.Contains(err.Error(), "outside configured allowed host roots") {
			t.Fatalf("expected symlink rejection, got %v", err)
		}
	})
	for _, call := range readCalls(t, fake)[3:] {
		if call.Args[0] != "inspect" {
			t.Fatalf("denied path changed container state: %v", call.Args[0])
		}
	}
}

func TestPrepareGitCheckoutAndRetry(t *testing.T) {
	source := t.TempDir()
	runTestGit(t, source, "init", "--initial-branch=main")
	runTestGit(t, source, "config", "user.name", "Workspace Tester")
	runTestGit(t, source, "config", "user.email", "workspace@example.invalid")
	runTestGit(t, source, "checkout", "-b", "base-side")
	if err := os.WriteFile(filepath.Join(source, "base.txt"), []byte("side branch"), 0o644); err != nil {
		t.Fatal(err)
	}
	runTestGit(t, source, "add", "base.txt")
	runTestGit(t, source, "commit", "-m", "side")
	wantSHA := runTestGit(t, source, "rev-parse", "HEAD")
	runTestGit(t, source, "checkout", "-b", "main")
	runTestGit(t, source, "commit", "--allow-empty", "-m", "main HEAD")

	p, fake := newFakeProvider(t, Options{WorkspacesDir: t.TempDir(), DefaultImage: "alpine"})
	spec := &agentdv1.WorkspaceSpec{RepoUrl: source, BaseRef: "absent", CheckoutBranch: "session/branch"}
	if _, err := p.Prepare(t.Context(), sessionID, spec); err == nil || !strings.Contains(err.Error(), "workspace.base_ref") {
		t.Fatalf("expected Git base error, got %v", err)
	}
	entries, err := os.ReadDir(p.workspacesDir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("failed clone left staged files: %v, %v", entries, err)
	}
	spec.BaseRef = "refs/heads/base-side"
	got, err := p.Prepare(t.Context(), sessionID, spec)
	if err != nil {
		t.Fatal(err)
	}
	if got.Branch != "session/branch" || got.HeadSHA != wantSHA || !got.ManagedWT || filepath.Base(got.Path) != "dk-"+shortHash(sessionID) {
		t.Fatalf("unexpected checkout: %+v", got)
	}
	file := filepath.Join(got.Path, "base.txt")
	if data, err := os.ReadFile(file); err != nil || string(data) != "side branch" {
		t.Fatalf("checkout file = %q, %v", data, err)
	}
	if err := os.WriteFile(file, []byte("local edit"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Prepare(t.Context(), sessionID, spec); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(file); err != nil || string(data) != "local edit" {
		t.Fatalf("local edit = %q, %v", data, err)
	}
	assertActions(t, readCalls(t, fake), "inspect", "inspect", "run", "inspect", "inspect")
}

func TestPrepareRejectsInvalidSpec(t *testing.T) {
	for _, tc := range []struct {
		name string
		spec *agentdv1.WorkspaceSpec
		want string
	}{
		{name: "missing spec", want: "workspace spec is required"},
		{name: "missing image", spec: &agentdv1.WorkspaceSpec{}, want: "workspace.container_image is required for docker"},
		{name: "image flag", spec: &agentdv1.WorkspaceSpec{ContainerImage: "--privileged"}, want: "container_image"},
		{name: "image spaces", spec: &agentdv1.WorkspaceSpec{ContainerImage: "alpine latest"}, want: "container_image"},
		{name: "image shell characters", spec: &agentdv1.WorkspaceSpec{ContainerImage: "alpine;id"}, want: "container_image"},
		{name: "image null", spec: &agentdv1.WorkspaceSpec{ContainerImage: "alpine\x00"}, want: "container_image"},
		{name: "host network", spec: &agentdv1.WorkspaceSpec{ContainerImage: "alpine", NetworkMode: "host"}, want: "network_mode"},
		{name: "container network", spec: &agentdv1.WorkspaceSpec{ContainerImage: "alpine", NetworkMode: "container:foo"}, want: "network_mode"},
		{name: "relative workdir", spec: &agentdv1.WorkspaceSpec{ContainerImage: "alpine", ContainerWorkdir: "../etc"}, want: "container_workdir"},
		{name: "parent traversal", spec: &agentdv1.WorkspaceSpec{ContainerImage: "alpine", ContainerWorkdir: "/work/../etc"}, want: "container_workdir"},
		{name: "invalid env key", spec: &agentdv1.WorkspaceSpec{ContainerImage: "alpine", EnvVars: map[string]string{"K=": testToken}}, want: "env_vars"},
		{name: "Docker routing env", spec: &agentdv1.WorkspaceSpec{ContainerImage: "alpine", EnvVars: map[string]string{"DOCKER_HOST": testToken}}, want: "env_vars"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, fake := newFakeProvider(t, Options{WorkspacesDir: t.TempDir()})
			_, err := p.Prepare(t.Context(), sessionID, tc.spec)
			if err == nil || !strings.Contains(err.Error(), tc.want) || strings.Contains(err.Error(), testToken) {
				t.Fatal("expected validation failure without secret data")
			}
			assertActions(t, readCalls(t, fake))
		})
	}
	p := New(t.TempDir(), nil)
	if _, err := p.Prepare(t.Context(), "", &agentdv1.WorkspaceSpec{ContainerImage: "alpine"}); err == nil {
		t.Fatal("accepted empty session ID")
	}
}

func TestPrepareAndCleanupFailClosed(t *testing.T) {
	t.Run("Docker daemon failure", func(t *testing.T) {
		p, fake := newFakeProvider(t, Options{WorkspacesDir: t.TempDir(), DefaultImage: "alpine"})
		t.Setenv(fakeCaseEnv, "unavailable")
		_, err := p.Prepare(t.Context(), sessionID, &agentdv1.WorkspaceSpec{})
		if err == nil || !strings.Contains(err.Error(), "inspect Docker container") || strings.Contains(err.Error(), testToken) {
			t.Fatal("daemon failure must be reported without stderr")
		}
		assertActions(t, readCalls(t, fake), "inspect")
	})
	t.Run("Docker rejected creation", func(t *testing.T) {
		p, fake := newFakeProvider(t, Options{WorkspacesDir: t.TempDir(), DefaultImage: "alpine"})
		t.Setenv(fakeCaseEnv, "run fails")
		_, err := p.Prepare(t.Context(), sessionID, &agentdv1.WorkspaceSpec{EnvVars: map[string]string{"WORKSPACE_TOKEN": testToken}})
		if err == nil || !strings.Contains(err.Error(), "run Docker container") || strings.Contains(err.Error(), testToken) {
			t.Fatal("creation failure must be reported without stderr")
		}
		assertActions(t, readCalls(t, fake), "inspect", "run", "inspect")
	})
	t.Run("foreign container", func(t *testing.T) {
		p, fake := newFakeProvider(t, Options{WorkspacesDir: t.TempDir(), DefaultImage: "alpine"})
		writeJSON(t, fakeStatePath(fake, "agentd-ws-"+shortHash(sessionID)), fakeContainer{
			Running: true, Labels: map[string]string{"agentd.managed": "true", "agentd.session": "other"},
		})
		if _, err := p.Prepare(t.Context(), sessionID, &agentdv1.WorkspaceSpec{}); err == nil {
			t.Fatal("reused a foreign container")
		}
		if err := p.Cleanup(t.Context(), sessionID, spi.PreparedWorkspace{ContainerID: fakeID}); err == nil {
			t.Fatal("removed a foreign container")
		}
		assertActions(t, readCalls(t, fake), "inspect", "inspect")
	})
	t.Run("same session in another workspace root", func(t *testing.T) {
		p, fake := newFakeProvider(t, Options{WorkspacesDir: t.TempDir(), DefaultImage: "alpine"})
		spec := &agentdv1.WorkspaceSpec{}
		prepared, err := p.Prepare(t.Context(), sessionID, spec)
		if err != nil {
			t.Fatal(err)
		}
		other := NewWithOptions(Options{WorkspacesDir: t.TempDir(), DockerBinary: p.dockerBin, DefaultImage: "alpine"})
		other.dockerPrefixArgs = p.dockerPrefixArgs
		if _, err := other.Prepare(t.Context(), sessionID, spec); err == nil {
			t.Fatal("reused a container from another workspace root")
		}
		if err := other.Cleanup(t.Context(), sessionID, prepared); err == nil {
			t.Fatal("removed a container from another workspace root")
		}
		assertActions(t, readCalls(t, fake), "inspect", "run", "inspect", "inspect", "inspect")
	})
	t.Run("changed bind and network settings", func(t *testing.T) {
		p, fake := newFakeProvider(t, Options{WorkspacesDir: t.TempDir(), DefaultImage: "alpine"})
		if _, err := p.Prepare(t.Context(), sessionID, &agentdv1.WorkspaceSpec{}); err != nil {
			t.Fatal(err)
		}
		for _, spec := range []*agentdv1.WorkspaceSpec{{ContainerWorkdir: "/new"}, {NetworkMode: "none"}} {
			if _, err := p.Prepare(t.Context(), sessionID, spec); err == nil || !strings.Contains(err.Error(), "settings differ") {
				t.Fatalf("accepted incompatible workspace settings: %v", err)
			}
		}
		assertActions(t, readCalls(t, fake), "inspect", "run", "inspect", "inspect", "inspect")
	})
	t.Run("canceled context", func(t *testing.T) {
		p, fake := newFakeProvider(t, Options{WorkspacesDir: t.TempDir(), DefaultImage: "alpine"})
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := p.Prepare(ctx, sessionID, &agentdv1.WorkspaceSpec{}); !errors.Is(err, context.Canceled) {
			t.Fatalf("prepare = %v, want context.Canceled", err)
		}
		assertActions(t, readCalls(t, fake))
	})
	t.Run("Docker command canceled", func(t *testing.T) {
		p, fake := newFakeProvider(t, Options{WorkspacesDir: t.TempDir(), DefaultImage: "alpine"})
		t.Setenv(fakeCaseEnv, "wait for cancellation")
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if _, err := p.Prepare(ctx, sessionID, &agentdv1.WorkspaceSpec{}); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("prepare = %v, want context.DeadlineExceeded", err)
		}
		assertActions(t, readCalls(t, fake), "inspect")
	})
}

type fakeCall struct {
	Args  []string
	Token string
	Env   map[string]string
}

type fakeContainer struct {
	ID      string
	Running bool
	Labels  map[string]string
}

func newFakeProvider(t *testing.T, opts Options) (*Provider, string) {
	t.Helper()
	dir := t.TempDir()
	t.Setenv(fakeDirEnv, dir)
	t.Setenv(fakeCaseEnv, "")
	t.Setenv("GORACE", "atexit_sleep_ms=0")
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	opts.DockerBinary = bin
	p := NewWithOptions(opts)
	p.dockerPrefixArgs = []string{"-test.run=^TestDockerFakeCLI$", "--"}
	return p, dir
}

func TestDockerFakeCLI(t *testing.T) {
	dir := os.Getenv(fakeDirEnv)
	separator := slices.Index(os.Args, "--")
	if dir == "" || separator < 0 {
		return
	}
	args := os.Args[separator+1:]
	log, err := os.OpenFile(filepath.Join(dir, "calls.jsonl"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	capturedEnv := make(map[string]string)
	for i := 0; i+1 < len(args); i++ {
		if args[i] == "-e" && !strings.Contains(args[i+1], "=") {
			capturedEnv[args[i+1]] = os.Getenv(args[i+1])
		}
	}
	if err := json.NewEncoder(log).Encode(fakeCall{Args: args, Token: os.Getenv("WORKSPACE_TOKEN"), Env: capturedEnv}); err != nil {
		t.Fatal(err)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	if os.Getenv(fakeCaseEnv) == "wait for cancellation" {
		time.Sleep(10 * time.Second)
		t.Fatal("expected Docker command to be canceled")
	}
	switch args[0] {
	case "inspect":
		if os.Getenv(fakeCaseEnv) == "unavailable" {
			fmt.Fprintln(os.Stderr, "daemon unavailable:", testToken)
			os.Exit(1)
		}
		name := args[len(args)-1]
		path := fakeContainerName(t, dir, name)
		if _, err := os.Stat(fakeStatePath(dir, path)); errors.Is(err, os.ErrNotExist) {
			fmt.Fprintln(os.Stderr, "Error response from daemon: No such container:", name)
			os.Exit(1)
		}
		if os.Getenv(fakeCaseEnv) == "inspect once fails" {
			marker := filepath.Join(dir, "inspect-failed")
			if _, err := os.Stat(marker); errors.Is(err, os.ErrNotExist) {
				if err := os.WriteFile(marker, nil, 0600); err != nil {
					t.Fatal(err)
				}
				fmt.Fprintln(os.Stderr, "inspect interrupted")
				os.Exit(1)
			}
		}
		state := readStateFor(t, dir, path)
		labels, err := json.Marshal(state.Labels)
		if err != nil {
			t.Fatal(err)
		}
		cid := state.ID
		if cid == "" {
			cid = fakeID
		}
		fmt.Printf("%s|%t|%s\n", cid, state.Running, labels)
	case "run":
		if os.Getenv(fakeCaseEnv) == "run fails" {
			fmt.Fprintln(os.Stderr, "backend rejected env:", os.Getenv("WORKSPACE_TOKEN"))
			os.Exit(125)
		}
		state := fakeContainer{Running: true, Labels: make(map[string]string)}
		for i, arg := range args {
			if arg == "--label" {
				k, v, _ := strings.Cut(args[i+1], "=")
				state.Labels[k] = v
			}
		}
		name := flagValue(args, "--name")
		cid := fakeID
		if strings.HasPrefix(name, "agentd-sb-standby-") || (os.Getenv(fakeCaseEnv) == "unique-id" && name != "") {
			sum := shortHash(name)
			cid = strings.Repeat(sum[:8], 8)
		}
		state.ID = cid
		if name != "" {
			writeJSON(t, fakeStatePath(dir, name), state)
		}
		fmt.Println(cid)
	case "start":
		name := args[1]
		state := readStateFor(t, dir, name)
		state.Running = true
		writeJSON(t, fakeStatePath(dir, name), state)
	case "exec":
		fmt.Printf("EXEC_OK|TOKEN=%s|ARGS=%s\n", os.Getenv("EXEC_SECRET"), strings.Join(args, " "))
		buf := make([]byte, 64)
		n, _ := os.Stdin.Read(buf)
		if n > 0 {
			fmt.Printf("ECHO=%s", string(buf[:n]))
		}
	case "ps":
		entries, _ := filepath.Glob(filepath.Join(dir, "agentd-*.json"))
		for _, p := range entries {
			st := readStateFor(t, dir, strings.TrimSuffix(filepath.Base(p), ".json"))
			if st.ID != "" {
				fmt.Println(st.ID)
			} else {
				fmt.Println(fakeID)
			}
		}
	case "image":
		if len(args) >= 2 && args[1] == "inspect" {
			if os.Getenv(fakeCaseEnv) == "image missing" {
				fmt.Fprintln(os.Stderr, "Error: No such image")
				os.Exit(1)
			}
			fmt.Println("sha256:1111222233334444")
		}
	case "pull":
		fmt.Println("Pulled")
	case "rm":
		name := fakeContainerName(t, dir, args[2])
		if err := os.Remove(fakeStatePath(dir, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
	default:
		t.Fatalf("unexpected command %q", args[0])
	}
	os.Exit(0)
}

func fakeContainerName(t *testing.T, dir, name string) string {
	t.Helper()
	if containerID.MatchString(name) {
		entries, err := filepath.Glob(filepath.Join(dir, "agentd-*.json"))
		if err != nil {
			t.Fatalf("cannot resolve fake container ID: %v %v", entries, err)
		}
		for _, p := range entries {
			data, err := os.ReadFile(p)
			if err != nil {
				continue
			}
			var st fakeContainer
			if json.Unmarshal(data, &st) != nil {
				continue
			}
			base := strings.TrimSuffix(filepath.Base(p), ".json")
			if st.ID == name || (st.ID == "" && name == fakeID) {
				return base
			}
		}
		if len(entries) == 1 {
			return strings.TrimSuffix(filepath.Base(entries[0]), ".json")
		}
	}
	return name
}

func flagValue(args []string, flag string) string {
	for i, arg := range args[:len(args)-1] {
		if arg == flag {
			return args[i+1]
		}
	}
	return ""
}

func readState(t *testing.T, dir string) fakeContainer {
	t.Helper()
	return readStateFor(t, dir, "agentd-ws-"+shortHash(sessionID))
}

func fakeStatePath(dir, name string) string { return filepath.Join(dir, name+".json") }

func readStateFor(t *testing.T, dir, name string) fakeContainer {
	t.Helper()
	var state fakeContainer
	data, err := os.ReadFile(fakeStatePath(dir, name))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &state); err != nil {
		t.Fatal(err)
	}
	return state
}

func writeJSON(t *testing.T, path string, value fakeContainer) {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func readCalls(t *testing.T, dir string) []fakeCall {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "calls.jsonl"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	var calls []fakeCall
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		var call fakeCall
		if err := json.Unmarshal([]byte(line), &call); err != nil {
			t.Fatal(err)
		}
		calls = append(calls, call)
	}
	return calls
}

func assertActions(t *testing.T, calls []fakeCall, want ...string) {
	t.Helper()
	got := make([]string, 0, len(calls))
	for _, call := range calls {
		got = append(got, call.Args[0])
	}
	if !slices.Equal(got, want) {
		t.Fatalf("Docker actions = %v, want %v", got, want)
	}
}

func runTestGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull)
	out, stderr, err := runCommand(t.Context(), cmd)
	if err != nil {
		t.Fatalf("git %s: %v\n%s", args[0], err, stderr)
	}
	return strings.TrimSpace(out)
}

func TestPrepareRemovesOwnedContainerAfterInspectFailure(t *testing.T) {
	p, dir := newFakeProvider(t, Options{WorkspacesDir: t.TempDir(), DefaultImage: "alpine"})
	t.Setenv(fakeCaseEnv, "inspect once fails")
	if _, err := p.Prepare(t.Context(), "orphan", &agentdv1.WorkspaceSpec{}); err == nil || !strings.Contains(err.Error(), "inspect Docker container") {
		t.Fatalf("Prepare: %v", err)
	}
	calls := readCalls(t, dir)
	assertActions(t, calls, "inspect", "run", "inspect", "inspect", "rm")
	if calls[4].Args[2] != fakeID {
		t.Fatal("cleanup did not use the inspected container ID")
	}
	if _, err := os.Stat(fakeStatePath(dir, "agentd-ws-"+shortHash("orphan"))); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("container remains: %v", err)
	}
}
