package chaos_test

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/runtimes/codex"
	"agentd.dev/agentd/internal/runtimes/cursor"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	"agentd.dev/agentd/internal/workspaces/docker"
	"agentd.dev/agentd/internal/workspaces/localdir"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

const chaosFakeDockerEnv = "AGENTD_CHAOS_FAKE_DOCKER_DIR"

type chaosFakeDockerCall struct {
	Args    []string          `json:"args"`
	EnvKeys []string          `json:"env_keys,omitempty"`
	Secret  string            `json:"secret,omitempty"`
	Vars    map[string]string `json:"vars,omitempty"`
}

type chaosFakeContainer struct {
	ID      string            `json:"id"`
	Name    string            `json:"name"`
	Running bool              `json:"running"`
	Labels  map[string]string `json:"labels"`
	Mounts  map[string]string `json:"mounts"` // containerPath -> hostPath
}

func runChaosFakeDockerCLI() int {
	dir := os.Getenv(chaosFakeDockerEnv)
	args := os.Args[1:]
	if len(args) == 0 {
		return 1
	}
	// Record every CLI invocation for post-hoc security and lifecycle assertions.
	call := chaosFakeDockerCall{
		Args:   append([]string(nil), args...),
		Secret: os.Getenv("CHAOS_USER_SECRET"),
	}
	if f, err := os.OpenFile(filepath.Join(dir, "calls.jsonl"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600); err == nil {
		_ = json.NewEncoder(f).Encode(call)
		_ = f.Close()
	}

	switch args[0] {
	case "inspect":
		// Handle image inspect vs container inspect.
		target := args[len(args)-1]
		if slices.Contains(args, "--type=image") || (slices.Contains(args, "--type") && slices.Contains(args, "image")) {
			fmt.Printf("sha256:%064x\n", sha256.Sum256([]byte(target)))
			return 0
		}
		statePath := chaosFakeStatePath(dir, target)
		data, err := os.ReadFile(statePath)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error: No such container: %s\n", target)
			return 1
		}
		var state chaosFakeContainer
		if json.Unmarshal(data, &state) != nil {
			return 1
		}
		if slices.Contains(args, "{{.Id}}") {
			fmt.Println(state.ID)
			return 0
		}
		labelsJSON, _ := json.Marshal(state.Labels)
		fmt.Printf("%s|%t|%s\n", state.ID, state.Running, string(labelsJSON))
		return 0

	case "image":
		if len(args) >= 3 && args[1] == "inspect" {
			target := args[len(args)-1]
			fmt.Printf("sha256:%064x\n", sha256.Sum256([]byte(target)))
			return 0
		}
		return 0

	case "pull":
		return 0

	case "run":
		// Handle one-shot image runtime probing (--rm ... <image> <binary> --version)
		if slices.Contains(args, "--rm") {
			if len(args) >= 2 && args[len(args)-1] == "--version" {
				bin := args[len(args)-2]
				switch bin {
				case "codex", "claude", "dsh", "pi", "opencode":
					fmt.Printf("%s 1.2.3-sandbox\n", bin)
					return 0
				default:
					return 127
				}
			}
			return 0
		}
		name := ""
		labels := map[string]string{}
		mounts := map[string]string{}
		for i := 1; i < len(args); i++ {
			switch args[i] {
			case "--name":
				if i+1 < len(args) {
					name = args[i+1]
					i++
				}
			case "--label":
				if i+1 < len(args) {
					if k, v, ok := strings.Cut(args[i+1], "="); ok {
						labels[k] = v
					}
					i++
				}
			case "--mount":
				if i+1 < len(args) {
					var src, dst string
					for part := range strings.SplitSeq(args[i+1], ",") {
						if k, v, ok := strings.Cut(part, "="); ok {
							switch k {
							case "source":
								src = v
							case "target":
								dst = v
							}
						}
					}
					if src != "" && dst != "" {
						mounts[dst] = src
					}
					i++
				}
			}
		}
		if name == "" {
			return 1
		}
		sum := sha256.Sum256([]byte(name))
		id := hex.EncodeToString(sum[:])
		state := chaosFakeContainer{ID: id, Name: name, Running: true, Labels: labels, Mounts: mounts}
		raw, _ := json.Marshal(state)
		_ = os.WriteFile(chaosFakeStatePath(dir, name), raw, 0o600)
		_ = os.WriteFile(chaosFakeStatePath(dir, id), raw, 0o600)
		fmt.Println(id)
		return 0

	case "start":
		target := args[len(args)-1]
		if data, err := os.ReadFile(chaosFakeStatePath(dir, target)); err == nil {
			var state chaosFakeContainer
			if json.Unmarshal(data, &state) == nil {
				state.Running = true
				raw, _ := json.Marshal(state)
				_ = os.WriteFile(chaosFakeStatePath(dir, state.Name), raw, 0o600)
				_ = os.WriteFile(chaosFakeStatePath(dir, state.ID), raw, 0o600)
			}
		}
		return 0

	case "ps":
		entries, _ := os.ReadDir(dir)
		filterLabels := map[string]string{}
		for i := 1; i < len(args); i++ {
			if args[i] == "--filter" && i+1 < len(args) {
				if rest, ok := strings.CutPrefix(args[i+1], "label="); ok {
					if k, v, hasEq := strings.Cut(rest, "="); hasEq {
						filterLabels[k] = v
					} else {
						filterLabels[rest] = ""
					}
				}
				i++
			}
		}
		seen := map[string]bool{}
		for _, ent := range entries {
			if !strings.HasSuffix(ent.Name(), ".json") {
				continue
			}
			data, err := os.ReadFile(filepath.Join(dir, ent.Name()))
			if err != nil {
				continue
			}
			var state chaosFakeContainer
			if json.Unmarshal(data, &state) != nil || state.ID == "" || seen[state.ID] {
				continue
			}
			match := true
			for k, want := range filterLabels {
				got, ok := state.Labels[k]
				if !ok || (want != "" && got != want) {
					match = false
					break
				}
			}
			if match {
				seen[state.ID] = true
				fmt.Println(state.ID)
			}
		}
		return 0

	case "rm":
		for i := 1; i < len(args); i++ {
			if strings.HasPrefix(args[i], "-") {
				continue
			}
			target := args[i]
			if data, err := os.ReadFile(chaosFakeStatePath(dir, target)); err == nil {
				var state chaosFakeContainer
				if json.Unmarshal(data, &state) == nil {
					_ = os.Remove(chaosFakeStatePath(dir, state.Name))
					_ = os.Remove(chaosFakeStatePath(dir, state.ID))
					continue
				}
			}
			_ = os.Remove(chaosFakeStatePath(dir, target))
		}
		return 0

	case "exec":
		return runChaosFakeDockerExec(dir, args[1:])
	}
	return 0
}

func runChaosFakeDockerExec(dir string, args []string) int {
	// Parse `docker exec -i [-u U] [-w DIR] [-e KEY]... <container> <binary> [args...]`
	i := 0
	for i < len(args) {
		switch args[i] {
		case "-i", "--interactive":
			i++
		case "-u", "--user", "-w", "--workdir", "-e", "--env":
			i += 2
		default:
			if strings.HasPrefix(args[i], "-") {
				i++
			} else {
				goto parsed
			}
		}
	}
parsed:
	if i+2 > len(args) {
		return 1
	}
	container := args[i]
	binary := args[i+1]

	var state chaosFakeContainer
	if data, err := os.ReadFile(chaosFakeStatePath(dir, container)); err == nil {
		_ = json.Unmarshal(data, &state)
	}
	sessionHost := state.Mounts["/run/agentd/session"]
	sharedHost := state.Mounts["/shared"]
	if binary == "codex" || strings.HasSuffix(binary, "codex") {
		return runChaosFakeCodexInContainer(sessionHost, sharedHost)
	}
	return 0
}

func runChaosFakeCodexInContainer(sessionHost, sharedHost string) int {
	markerPath := ""
	if sessionHost != "" {
		markerPath = filepath.Join(sessionHost, "codex", "resume-marker.txt")
	}
	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 0, 64<<10), 4<<20)
	for sc.Scan() {
		var req struct {
			ID     any            `json:"id"`
			Method string         `json:"method"`
			Params map[string]any `json:"params"`
		}
		if json.Unmarshal(sc.Bytes(), &req) != nil {
			continue
		}
		switch req.Method {
		case "initialize":
			fmt.Fprintf(os.Stdout, `{"jsonrpc":"2.0","id":%v,"result":{"userAgent":"codex-sandbox-chaos"}}`+"\n", req.ID)
		case "thread/start":
			if markerPath != "" {
				_ = os.MkdirAll(filepath.Dir(markerPath), 0o700)
				_ = os.WriteFile(markerPath, []byte("persisted-from-turn-1:"+os.Getenv("CODEX_HOME")), 0o600)
			}
			if sharedHost != "" {
				_ = os.WriteFile(filepath.Join(sharedHost, "seen-"+os.Getenv("CHAOS_USER_TAG")+".txt"), []byte(os.Getenv("CHAOS_USER_TAG")), 0o600)
			}
			fmt.Fprintf(os.Stdout, `{"jsonrpc":"2.0","id":%v,"result":{"thread":{"id":"th-sandbox-1"}}}`+"\n", req.ID)
		case "thread/resume":
			restored := "missing"
			if markerPath != "" {
				if data, err := os.ReadFile(markerPath); err == nil {
					restored = string(data)
				}
			}
			fmt.Fprintf(os.Stdout, `{"jsonrpc":"2.0","id":%v,"result":{"thread":{"id":"th-sandbox-1","restored":%q}}}`+"\n", req.ID, restored)
		case "turn/start":
			reply := "cwd=" + os.Getenv("CODEX_HOME") + " secret=" + os.Getenv("CHAOS_USER_SECRET")
			if markerPath != "" {
				if data, err := os.ReadFile(markerPath); err == nil {
					reply += " marker=" + string(data)
				}
			}
			fmt.Fprintf(os.Stdout, `{"jsonrpc":"2.0","id":%v,"result":{"turn":{"id":"turn-1"}}}`+"\n", req.ID)
			delta, _ := json.Marshal(map[string]any{
				"jsonrpc": "2.0",
				"method":  "item/agentMessage/delta",
				"params":  map[string]any{"delta": reply},
			})
			fmt.Fprintln(os.Stdout, string(delta))
			fmt.Fprintln(os.Stdout, `{"jsonrpc":"2.0","method":"turn/completed","params":{"turn":{"id":"turn-1","status":"completed"}}}`)
		}
	}
	return 0
}

func chaosFakeStatePath(dir, ref string) string {
	sum := sha256.Sum256([]byte(ref))
	return filepath.Join(dir, hex.EncodeToString(sum[:12])+".json")
}

func readChaosFakeCalls(t *testing.T, dir string) []chaosFakeDockerCall {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "calls.jsonl"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	var out []chaosFakeDockerCall
	for line := range strings.SplitSeq(strings.TrimSpace(string(data)), "\n") {
		if line == "" {
			continue
		}
		var c chaosFakeDockerCall
		if err := json.Unmarshal([]byte(line), &c); err != nil {
			t.Fatal(err)
		}
		out = append(out, c)
	}
	return out
}

func newSandboxChaosKernel(t *testing.T, fakeDir string, dockerOpts docker.Options) (*core.Kernel, *sqlite.Store, *docker.Provider) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(chaosFakeDockerEnv, fakeDir)
	t.Setenv("GORACE", "atexit_sleep_ms=0")

	dataDir := t.TempDir()
	st, err := sqlite.Open(t.Context(), filepath.Join(dataDir, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	dockerOpts.DockerBinary = exe
	if dockerOpts.WorkspacesDir == "" {
		dockerOpts.WorkspacesDir = filepath.Join(dataDir, "workspaces")
	}
	if dockerOpts.DefaultImage == "" {
		dockerOpts.DefaultImage = "agentd-sandbox:test"
	}
	if len(dockerOpts.AllowedImages) == 0 {
		dockerOpts.AllowedImages = []string{"agentd-sandbox:*"}
	}
	if dockerOpts.ContainerUser == "" {
		dockerOpts.ContainerUser = "1000:1000"
	}
	dp := docker.NewWithOptions(dockerOpts)

	rtReg := spi.NewRuntimeRegistry()
	rtReg.MustRegister(codex.New("codex"))
	rtReg.MustRegister(cursor.New("cursor"))

	wsReg := spi.NewWorkspaceRegistry(pb.WorkspaceMode_WORKSPACE_MODE_UNSPECIFIED)
	wsReg.MustRegister(dp)
	wsReg.MustRegister(localdir.New(dockerOpts.AllowedHostRoots))

	k := core.NewKernel(rtReg, wsReg, st, nil)
	k.WithStorage(core.StorageConfig{
		ScratchDir:         filepath.Join(dataDir, "scratch"),
		SandboxSessionsDir: filepath.Join(dataDir, "sandbox-sessions"),
	})
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := k.Shutdown(ctx); err != nil {
			t.Errorf("kernel shutdown: %v", err)
		}
	})
	return k, st, dp
}

func waitForChaosTerminal(t *testing.T, st *sqlite.Store, streamID string) []*pb.RecordEnvelope {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		recs, err := st.ListRecordsAfter(t.Context(), streamID, 0, 200)
		if err != nil {
			t.Fatal(err)
		}
		for _, rec := range recs {
			if rec.GetControlEvent().GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL {
				return recs
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for RUN_TERMINAL on stream %s", streamID)
	return nil
}

func TestChaosSandboxMultiUserIsolationAndSharedMount(t *testing.T) {
	fakeDir := t.TempDir()
	root := t.TempDir()
	aliceDir := filepath.Join(root, "alice")
	bobDir := filepath.Join(root, "bob")
	sharedDir := filepath.Join(root, "team-shared")
	for _, d := range []string{aliceDir, bobDir, sharedDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	k, st, _ := newSandboxChaosKernel(t, fakeDir, docker.Options{
		AllowedHostRoots: []string{root},
		AllowedNetworks:  []string{"bridge", "team-net", "none"},
	})

	aliceSecret := "sk-alice-top-secret-99999"
	bobSecret := "sk-bob-top-secret-88888"

	var wg sync.WaitGroup
	errs := make(chan error, 2)
	streams := make([]string, 2)
	users := []struct {
		idx     int
		runID   string
		scopeID string
		dir     string
		tag     string
		secret  string
	}{
		{0, "run-alice", "user:alice", aliceDir, "alice", aliceSecret},
		{1, "run-bob", "user:bob", bobDir, "bob", bobSecret},
	}

	for _, u := range users {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := k.StartRun(t.Context(), &pb.RunSpec{
				RunId: u.runID, SessionId: "sess-" + u.tag, RuntimeId: "codex",
				Prompt: "work in sandbox", CloseAfterTurn: true,
				Skills:         []*pb.SkillSpec{{Name: "team-rule", Content: "rule body"}},
				RunCredentials: map[string]string{"CHAOS_USER_SECRET": u.secret, "CHAOS_USER_TAG": u.tag},
				Workspace: &pb.WorkspaceSpec{
					Mode:           pb.WorkspaceMode_WORKSPACE_MODE_DOCKER,
					LocalPath:      u.dir,
					ContainerImage: "agentd-sandbox:test",
					NetworkMode:    "team-net",
					Sandbox: &pb.ContainerSandboxSpec{
						LifecycleMode:  pb.SandboxLifecycleMode_SANDBOX_LIFECYCLE_MODE_PER_RUN,
						SandboxScopeId: u.scopeID,
						ExtraMounts: []*pb.SandboxMount{
							{HostPath: sharedDir, ContainerPath: "/shared", ReadOnly: false},
						},
					},
				},
			}, 1)
			if err != nil {
				errs <- fmt.Errorf("%s StartRun: %w", u.tag, err)
				return
			}
			streams[u.idx] = resp.GetStreamId()
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	// Verify both runs completed, shared directory received both outputs, and secrets are redacted in WAL.
	for i, u := range users {
		recs := waitForChaosTerminal(t, st, streams[i])
		var foundReply bool
		for _, rec := range recs {
			text := rec.GetSemanticEvent().GetText()
			if strings.Contains(text, u.secret) {
				t.Fatalf("secret leaked in WAL record for %s: %q", u.tag, text)
			}
			if strings.Contains(text, "cwd=/run/agentd/session/codex") {
				foundReply = true
			}
		}
		if !foundReply {
			t.Fatalf("expected sandbox codex reply in WAL for %s", u.tag)
		}
		if _, err := os.Stat(filepath.Join(sharedDir, "seen-"+u.tag+".txt")); err != nil {
			t.Fatalf("expected shared team mount file for %s: %v", u.tag, err)
		}
	}

	// Verify security flags, isolated session directories, and zero secret exposure in docker argv.
	calls := readChaosFakeCalls(t, fakeDir)
	runMounts := make([]string, 0, 2)
	var execCount, rmCount int
	for _, call := range calls {
		joined := strings.Join(call.Args, " ")
		if strings.Contains(joined, aliceSecret) || strings.Contains(joined, bobSecret) {
			t.Fatalf("secret leaked into docker CLI argv: %v", call.Args)
		}
		switch call.Args[0] {
		case "run":
			for _, required := range []string{"--cap-drop ALL", "--security-opt no-new-privileges:true", "--read-only", "--user 1000:1000", "--network team-net"} {
				if !strings.Contains(joined, required) {
					t.Errorf("docker run missing required hardening flag %q: %s", required, joined)
				}
			}
			// Extract session mount source to prove Alice and Bob have distinct isolated session dirs.
			for idx, a := range call.Args {
				if a == "--mount" && idx+1 < len(call.Args) && strings.Contains(call.Args[idx+1], "target=/run/agentd/session") {
					runMounts = append(runMounts, call.Args[idx+1])
				}
			}
		case "exec":
			execCount++
		case "rm":
			rmCount++
		}
	}
	if len(runMounts) != 2 || runMounts[0] == runMounts[1] {
		t.Fatalf("expected two distinct isolated session mounts, got %v", runMounts)
	}
	if execCount < 2 || rmCount < 2 {
		t.Fatalf("expected >=2 exec and >=2 PER_RUN rm calls, got exec=%d rm=%d", execCount, rmCount)
	}
}

func TestChaosSandboxFailClosedAndPolicyGuardrails(t *testing.T) {
	fakeDir := t.TempDir()
	root := t.TempDir()
	outside := t.TempDir()
	linkInside := filepath.Join(root, "escape-link")
	if err := os.Symlink(outside, linkInside); err != nil {
		t.Fatal(err)
	}

	k, _, _ := newSandboxChaosKernel(t, fakeDir, docker.Options{
		AllowedHostRoots: []string{root},
		AllowedImages:    []string{"agentd-sandbox:*"},
		AllowedRuntimes:  []string{"runc"},
		AllowedNetworks:  []string{"bridge", "none"},
	})
	if err := k.ApplyCapabilityBundle(t.Context(), &pb.CapabilityBundle{
		BundleVersion: "v-sandbox-chaos",
		Policy: &pb.PolicyGuardrails{
			RequireIsolatedRuntimeForRemote: true,
			AllowedContainerImages:          []string{"agentd-sandbox:*"},
			AllowedContainerRuntimes:        []string{"runc"},
		},
	}); err != nil {
		t.Fatal(err)
	}

	// 1. Remote non-isolated LOCAL_DIR run is rejected by RequireIsolatedRuntimeForRemote.
	_, err := k.StartRun(t.Context(), &pb.RunSpec{
		RunId: "r-remote-local", SessionId: "s-remote-local", RuntimeId: "codex", Prompt: "hi",
		Workspace: &pb.WorkspaceSpec{Mode: pb.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR, LocalPath: root},
	}, 1)
	var policyErr *core.PolicyError
	if !errors.As(err, &policyErr) || policyErr.Code != pb.FailureCode_FAILURE_CODE_POLICY_REJECTED {
		t.Fatalf("expected policy rejection for remote non-isolated run, got %v", err)
	}

	// 2. Unadapted driver (cursor) fails closed with UNSUPPORTED_OPTION and starts zero containers.
	_, err = k.StartRun(t.Context(), &pb.RunSpec{
		RunId: "r-cursor-docker", SessionId: "s-cursor-docker", RuntimeId: "cursor", Prompt: "hi",
		Workspace: &pb.WorkspaceSpec{
			Mode: pb.WorkspaceMode_WORKSPACE_MODE_DOCKER, LocalPath: root, ContainerImage: "agentd-sandbox:test",
		},
	}, 1)
	if !errors.As(err, &policyErr) || policyErr.Code != pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION {
		t.Fatalf("expected UNSUPPORTED_OPTION for unadapted driver, got %v", err)
	}

	// 3. Disallowed image, disallowed OCI runtime, host/container network, symlink extra mount, reserved path.
	rejectedSpecs := []struct {
		name string
		ws   *pb.WorkspaceSpec
	}{
		{
			name: "disallowed image",
			ws:   &pb.WorkspaceSpec{Mode: pb.WorkspaceMode_WORKSPACE_MODE_DOCKER, LocalPath: root, ContainerImage: "evil/image:latest"},
		},
		{
			name: "disallowed oci runtime",
			ws: &pb.WorkspaceSpec{
				Mode: pb.WorkspaceMode_WORKSPACE_MODE_DOCKER, LocalPath: root, ContainerImage: "agentd-sandbox:test",
				Sandbox: &pb.ContainerSandboxSpec{ContainerRuntime: "kata"},
			},
		},
		{
			name: "host network",
			ws:   &pb.WorkspaceSpec{Mode: pb.WorkspaceMode_WORKSPACE_MODE_DOCKER, LocalPath: root, ContainerImage: "agentd-sandbox:test", NetworkMode: "host"},
		},
		{
			name: "container network sharing",
			ws:   &pb.WorkspaceSpec{Mode: pb.WorkspaceMode_WORKSPACE_MODE_DOCKER, LocalPath: root, ContainerImage: "agentd-sandbox:test", NetworkMode: "container:victim"},
		},
		{
			name: "symlink escaping allowed roots",
			ws: &pb.WorkspaceSpec{
				Mode: pb.WorkspaceMode_WORKSPACE_MODE_DOCKER, LocalPath: root, ContainerImage: "agentd-sandbox:test",
				Sandbox: &pb.ContainerSandboxSpec{ExtraMounts: []*pb.SandboxMount{{HostPath: linkInside, ContainerPath: "/shared"}}},
			},
		},
		{
			name: "reserved staging mount destination",
			ws: &pb.WorkspaceSpec{
				Mode: pb.WorkspaceMode_WORKSPACE_MODE_DOCKER, LocalPath: root, ContainerImage: "agentd-sandbox:test",
				Sandbox: &pb.ContainerSandboxSpec{ExtraMounts: []*pb.SandboxMount{{HostPath: root, ContainerPath: "/run/agentd/cfg"}}},
			},
		},
	}
	for i, tc := range rejectedSpecs {
		t.Run(tc.name, func(t *testing.T) {
			_, err := k.StartRun(t.Context(), &pb.RunSpec{
				RunId: fmt.Sprintf("r-reject-%d", i), SessionId: fmt.Sprintf("s-reject-%d", i),
				RuntimeId: "codex", Prompt: "hi", Workspace: tc.ws,
			}, 1)
			if err == nil {
				t.Fatalf("expected rejection for %s", tc.name)
			}
		})
	}

	// Confirm not a single docker run was ever invoked by any rejected request.
	for _, call := range readChaosFakeCalls(t, fakeDir) {
		if call.Args[0] == "run" {
			t.Fatalf("rejected guardrail case unexpectedly launched a container: %v", call.Args)
		}
	}
}

func TestChaosSandboxPerSessionIdleReclaimAndColdResume(t *testing.T) {
	fakeDir := t.TempDir()
	root := t.TempDir()
	k, st, _ := newSandboxChaosKernel(t, fakeDir, docker.Options{
		AllowedHostRoots:      []string{root},
		DefaultSessionIdleTTL: time.Second,
	})

	// Run 1: PER_SESSION container with 1s idle TTL.
	r1, err := k.StartRun(t.Context(), &pb.RunSpec{
		RunId: "r-carol-1", SessionId: "s-carol", RuntimeId: "codex",
		Prompt: "turn 1", CloseAfterTurn: true,
		Workspace: &pb.WorkspaceSpec{
			Mode: pb.WorkspaceMode_WORKSPACE_MODE_DOCKER, LocalPath: root, ContainerImage: "agentd-sandbox:test",
			Sandbox: &pb.ContainerSandboxSpec{
				LifecycleMode:  pb.SandboxLifecycleMode_SANDBOX_LIFECYCLE_MODE_PER_SESSION,
				IdleTtlSeconds: 1,
				SandboxScopeId: "user:carol",
			},
		},
	}, 1)
	if err != nil {
		t.Fatalf("run 1 StartRun: %v", err)
	}
	waitForChaosTerminal(t, st, r1.GetStreamId())

	// Container must NOT be removed immediately after PER_SESSION run ends.
	for _, c := range readChaosFakeCalls(t, fakeDir) {
		if c.Args[0] == "rm" {
			t.Fatalf("PER_SESSION container removed prematurely before idle TTL: %v", c.Args)
		}
	}

	// Run 1b: second PER_SESSION turn reuses the exact same parked container (no new docker run).
	callsBeforeReuse := len(readChaosFakeCalls(t, fakeDir))
	r1b, err := k.StartRun(t.Context(), &pb.RunSpec{
		RunId: "r-carol-1b", SessionId: "s-carol", RuntimeId: "codex",
		NativeSessionHandle: "th-sandbox-1", Prompt: "turn 1b reuse", CloseAfterTurn: true,
		Workspace: &pb.WorkspaceSpec{
			Mode: pb.WorkspaceMode_WORKSPACE_MODE_DOCKER, LocalPath: root, ContainerImage: "agentd-sandbox:test",
			Sandbox: &pb.ContainerSandboxSpec{
				LifecycleMode:  pb.SandboxLifecycleMode_SANDBOX_LIFECYCLE_MODE_PER_SESSION,
				IdleTtlSeconds: 1,
				SandboxScopeId: "user:carol",
			},
		},
	}, 1)
	if err != nil {
		t.Fatalf("run 1b PER_SESSION reuse StartRun: %v", err)
	}
	waitForChaosTerminal(t, st, r1b.GetStreamId())
	for _, c := range readChaosFakeCalls(t, fakeDir)[callsBeforeReuse:] {
		if c.Args[0] == "run" {
			t.Fatalf("PER_SESSION turn 1b unexpectedly created a new container instead of reusing: %v", c.Args)
		}
	}

	// Wait past 1s TTL and trigger idle reclamation.
	time.Sleep(1150 * time.Millisecond)
	if reaped, err := k.ReclaimIdleSandboxes(t.Context()); err != nil || reaped != 1 {
		t.Fatalf("ReclaimIdleSandboxes = (%d, %v), want (1, nil)", reaped, err)
	}

	// Run 2: cold resume with native_session_handle in a recreated container.
	r2, err := k.StartRun(t.Context(), &pb.RunSpec{
		RunId: "r-carol-2", SessionId: "s-carol", RuntimeId: "codex",
		NativeSessionHandle: "th-sandbox-1", Prompt: "turn 2 after reclaim", CloseAfterTurn: true,
		Workspace: &pb.WorkspaceSpec{
			Mode: pb.WorkspaceMode_WORKSPACE_MODE_DOCKER, LocalPath: root, ContainerImage: "agentd-sandbox:test",
			Sandbox: &pb.ContainerSandboxSpec{
				LifecycleMode:  pb.SandboxLifecycleMode_SANDBOX_LIFECYCLE_MODE_PER_RUN,
				SandboxScopeId: "user:carol",
			},
		},
	}, 1)
	if err != nil {
		t.Fatalf("run 2 cold resume StartRun: %v", err)
	}
	recs := waitForChaosTerminal(t, st, r2.GetStreamId())
	var sawRestored bool
	for _, rec := range recs {
		if strings.Contains(rec.GetSemanticEvent().GetText(), "marker=persisted-from-turn-1:/run/agentd/session/codex") {
			sawRestored = true
		}
	}
	if !sawRestored {
		t.Fatalf("cold resume in recreated container did not read persisted isolated SessionStoreDir")
	}
}

func TestChaosSandboxCrashOrphanReconciliationAndProvisioning(t *testing.T) {
	fakeDir := t.TempDir()
	root := t.TempDir()
	wsDir := filepath.Join(t.TempDir(), "workspaces")
	if err := os.MkdirAll(wsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	_, _, dp := newSandboxChaosKernel(t, fakeDir, docker.Options{
		WorkspacesDir:        wsDir,
		AllowedHostRoots:     []string{root},
		MaxSandboxContainers: 4,
	})

	// Seed an orphan container owned by THIS provider plus a foreign-profile container.
	ownerHash := func() string {
		// Provision 1 standby, inspect its owner label, then re-seed orphan & foreign containers.
		res, err := dp.Provision(t.Context(), spi.SandboxProvisionRequest{
			ContainerImage: "agentd-sandbox:test", Count: 1, TTL: time.Minute, PullIfMissing: true,
		})
		if err != nil || res.PreparedCount != 1 {
			t.Fatalf("seed Provision: %+v, %v", res, err)
		}
		entries, _ := os.ReadDir(fakeDir)
		for _, e := range entries {
			if !strings.HasSuffix(e.Name(), ".json") {
				continue
			}
			data, _ := os.ReadFile(filepath.Join(fakeDir, e.Name()))
			var c chaosFakeContainer
			if json.Unmarshal(data, &c) == nil && c.Labels["agentd.owner"] != "" {
				return c.Labels["agentd.owner"]
			}
		}
		t.Fatal("failed to read owner label")
		return ""
	}()

	orphan := chaosFakeContainer{
		ID: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", Name: "agentd-ws-orphan",
		Running: true, Labels: map[string]string{"agentd.managed": "true", "agentd.owner": ownerHash, "agentd.session": "crashed-sess"},
	}
	foreign := chaosFakeContainer{
		ID: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", Name: "agentd-ws-foreign",
		Running: true, Labels: map[string]string{"agentd.managed": "true", "agentd.owner": "other-profile-owner", "agentd.session": "other-sess"},
	}
	for _, c := range []chaosFakeContainer{orphan, foreign} {
		raw, _ := json.Marshal(c)
		_ = os.WriteFile(chaosFakeStatePath(fakeDir, c.Name), raw, 0o600)
		_ = os.WriteFile(chaosFakeStatePath(fakeDir, c.ID), raw, 0o600)
	}

	// Simulate daemon restart with a fresh Kernel + docker.Provider pointing at the same workspacesDir:
	// ReconcileSandboxes must reap both the crashed orphan and pre-restart standby while sparing the foreign profile.
	k2, _, _ := newSandboxChaosKernel(t, fakeDir, docker.Options{
		WorkspacesDir:        wsDir,
		AllowedHostRoots:     []string{root},
		MaxSandboxContainers: 4,
	})
	if reaped, err := k2.ReconcileSandboxes(t.Context()); err != nil || reaped < 2 {
		t.Fatalf("ReconcileSandboxes = (%d, %v), want (>= 2, nil)", reaped, err)
	}
	if _, err := os.Stat(chaosFakeStatePath(fakeDir, orphan.ID)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected orphan container to be reaped, err=%v", err)
	}
	if _, err := os.Stat(chaosFakeStatePath(fakeDir, foreign.ID)); err != nil {
		t.Fatalf("foreign profile container must NOT be reaped: %v", err)
	}

	// Control-plane node-level PrepareRuntime command (empty run_id) provisions bounded standby containers.
	cmdRes, err := k2.ExecuteCommand(t.Context(), &pb.CommandEnvelope{
		CommandId: "cmd-prep-1",
		Command: &pb.CommandEnvelope_PrepareRuntime{
			PrepareRuntime: &pb.PrepareRuntimeCommand{
				RuntimeId:      "codex",
				ContainerImage: "agentd-sandbox:test",
				Count:          2,
				TtlSeconds:     60,
				PullIfMissing:  true,
			},
		},
	})
	if err != nil || !cmdRes.GetAccepted() {
		t.Fatalf("PrepareRuntime command failed: res=%+v err=%v", cmdRes, err)
	}

	// NodeResources telemetry reports host CPU, memory, and max/active sandbox capacity.
	res := k2.NodeResources(t.Context())
	if res.GetCpuCount() <= 0 || res.GetMaxSandboxContainers() != 4 || res.GetActiveSandboxContainers() != 2 {
		t.Fatalf("unexpected NodeResources: %+v", res)
	}

	// Digest-cached image probing enriches codex with container execution_target and digest, while leaving cursor host-only.
	probed, err := k2.ProbeRuntimesWithSandboxes(t.Context(), pb.ProbeLevel_PROBE_LEVEL_LOCAL, nil)
	if err != nil {
		t.Fatalf("ProbeRuntimesWithSandboxes: %v", err)
	}
	var codexDesc, cursorDesc *pb.RuntimeDescriptor
	for _, d := range probed {
		switch d.GetRuntimeId() {
		case "codex":
			codexDesc = d
		case "cursor":
			cursorDesc = d
		}
	}
	if codexDesc == nil || !slices.Contains(codexDesc.GetExecutionTargets(), "container") || !strings.HasPrefix(codexDesc.GetSandboxImageDigest(), "sha256:") {
		t.Fatalf("expected codex descriptor to advertise container target & image digest, got %+v", codexDesc)
	}
	if cursorDesc == nil || slices.Contains(cursorDesc.GetExecutionTargets(), "container") {
		t.Fatalf("unadapted cursor must NOT advertise container execution target, got %+v", cursorDesc)
	}
}

func TestChaosSandboxRealDockerIsolationAndTreeKill(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("real Docker non-root Unix isolation test runs on Unix hosts")
	}
	if _, err := exec.LookPath("docker"); err != nil {
		t.Skip("docker binary not found")
	}
	checkCtx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := exec.CommandContext(checkCtx, "docker", "info", "--format", "{{.ServerVersion}}").Run(); err != nil {
		t.Skipf("docker daemon unavailable: %v", err)
	}
	image := pickLocalTestImage(t)
	if image == "" {
		t.Skip("no locally cached POSIX image available for real Docker isolation test")
	}

	root := t.TempDir()
	userADir := filepath.Join(root, "user-a")
	userBDir := filepath.Join(root, "user-b")
	sharedDir := filepath.Join(root, "shared")
	stageA := filepath.Join(root, "stage-a")
	stageB := filepath.Join(root, "stage-b")
	for _, d := range []string{
		userADir, userBDir, sharedDir,
		filepath.Join(stageA, "cfg"), filepath.Join(stageA, "skills"), filepath.Join(stageA, "session"), filepath.Join(stageA, "tmp"),
		filepath.Join(stageB, "cfg"), filepath.Join(stageB, "skills"), filepath.Join(stageB, "session"), filepath.Join(stageB, "tmp"),
	} {
		if err := os.MkdirAll(d, 0o777); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(userADir, "secret-a.txt"), []byte("only-a"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(userBDir, "secret-b.txt"), []byte("only-b"), 0o644); err != nil {
		t.Fatal(err)
	}

	p := docker.NewWithOptions(docker.Options{
		WorkspacesDir:    filepath.Join(root, "ws"),
		AllowedHostRoots: []string{root},
		AllowedImages:    []string{image},
		AllowedNetworks:  []string{"none", "bridge"},
		ContainerUser:    fmt.Sprintf("%d:%d", max(os.Getuid(), 1000), max(os.Getgid(), 1000)),
	})
	defer p.CloseSandboxes(context.Background())

	ctxA := spi.WithSandboxStaging(t.Context(), spi.SandboxStagingPaths{
		RunID:      "real-run-a",
		ConfigDir:  filepath.Join(stageA, "cfg"),
		SkillsDir:  filepath.Join(stageA, "skills"),
		SessionDir: filepath.Join(stageA, "session"),
		TmpDir:     filepath.Join(stageA, "tmp"),
	})
	wsA, err := p.Prepare(ctxA, "real-sess-a", &pb.WorkspaceSpec{
		Mode: pb.WorkspaceMode_WORKSPACE_MODE_DOCKER, LocalPath: userADir,
		ContainerImage: image, NetworkMode: "none",
		Sandbox: &pb.ContainerSandboxSpec{
			ExtraMounts: []*pb.SandboxMount{{HostPath: sharedDir, ContainerPath: "/shared", ReadOnly: false}},
		},
	})
	if err != nil {
		t.Fatalf("Prepare container A: %v", err)
	}
	defer func() { _ = p.Cleanup(context.Background(), "real-sess-a", wsA) }()

	ctxB := spi.WithSandboxStaging(t.Context(), spi.SandboxStagingPaths{
		RunID:      "real-run-b",
		ConfigDir:  filepath.Join(stageB, "cfg"),
		SkillsDir:  filepath.Join(stageB, "skills"),
		SessionDir: filepath.Join(stageB, "session"),
		TmpDir:     filepath.Join(stageB, "tmp"),
	})
	wsB, err := p.Prepare(ctxB, "real-sess-b", &pb.WorkspaceSpec{
		Mode: pb.WorkspaceMode_WORKSPACE_MODE_DOCKER, LocalPath: userBDir,
		ContainerImage: image, NetworkMode: "none",
		Sandbox: &pb.ContainerSandboxSpec{
			ExtraMounts: []*pb.SandboxMount{{HostPath: sharedDir, ContainerPath: "/shared", ReadOnly: false}},
		},
	})
	if err != nil {
		t.Fatalf("Prepare container B: %v", err)
	}
	defer func() { _ = p.Cleanup(context.Background(), "real-sess-b", wsB) }()

	// Verify non-root execution, workspace isolation, and shared team directory collaboration.
	outA := runInRealSandbox(t, wsA.Sandbox, "sh", "-c", "id -u; cat /workspace/secret-a.txt; echo from-a > /shared/hello.txt; test ! -e /workspace/secret-b.txt && echo isolated")
	if !strings.Contains(outA, "only-a") || !strings.Contains(outA, "isolated") {
		t.Fatalf("unexpected container A output: %q", outA)
	}
	if strings.HasPrefix(strings.TrimSpace(outA), "0\n") {
		t.Fatalf("container A unexpectedly ran as root: %q", outA)
	}
	outB := runInRealSandbox(t, wsB.Sandbox, "sh", "-c", "cat /workspace/secret-b.txt; cat /shared/hello.txt; test ! -e /workspace/secret-a.txt && echo isolated")
	if !strings.Contains(outB, "only-b") || !strings.Contains(outB, "from-a") || !strings.Contains(outB, "isolated") {
		t.Fatalf("unexpected container B output: %q", outB)
	}

	// Spawn a background descendant inside container A, then tear down container A and confirm total destruction.
	proc, err := wsA.Sandbox.StartProcess(t.Context(), spi.SandboxProcessSpec{
		Binary: "sh",
		Args:   []string{"-c", "sleep 300 & echo spawned; wait"},
		Dir:    wsA.Sandbox.Workdir(),
	})
	if err != nil {
		t.Fatalf("StartProcess descendant in container A: %v", err)
	}
	line, err := bufio.NewReader(proc.Stdout()).ReadString('\n')
	if err != nil || !strings.Contains(line, "spawned") {
		t.Fatalf("expected descendant spawn line, got %q, %v", line, err)
	}
	if err := p.Cleanup(t.Context(), "real-sess-a", wsA); err != nil {
		t.Fatalf("Cleanup container A: %v", err)
	}
	_ = proc.Terminate(0)
	_ = proc.Wait()
	if err := exec.CommandContext(t.Context(), "docker", "inspect", wsA.ContainerID).Run(); err == nil {
		t.Fatalf("container %s still exists after Cleanup", wsA.ContainerID)
	}
}

func runInRealSandbox(t *testing.T, sb spi.SandboxExecutor, bin string, args ...string) string {
	t.Helper()
	proc, err := sb.StartProcess(t.Context(), spi.SandboxProcessSpec{
		Binary: bin,
		Args:   args,
		Dir:    sb.Workdir(),
	})
	if err != nil {
		t.Fatalf("StartProcess %s: %v", bin, err)
	}
	out, _ := io.ReadAll(proc.Stdout())
	errOut, _ := io.ReadAll(proc.Stderr())
	if err := proc.Wait(); err != nil {
		t.Fatalf("sandbox command %s %v failed: %v (stderr=%q)", bin, args, err, string(errOut))
	}
	return string(out)
}

func pickLocalTestImage(t *testing.T) string {
	t.Helper()
	out, err := exec.CommandContext(t.Context(), "docker", "images", "--format", "{{.Repository}}:{{.Tag}}").Output()
	if err != nil {
		return ""
	}
	candidates := strings.Split(strings.TrimSpace(string(out)), "\n")
	preferred := []string{"alpine:", "busybox:", "debian:", "ubuntu:", "golang:", "node:", "-alpine"}
	for _, pref := range preferred {
		for _, img := range candidates {
			if strings.Contains(img, pref) && !strings.HasSuffix(img, ":<none>") {
				if exec.CommandContext(t.Context(), "docker", "run", "--rm", "--entrypoint", "sh", img, "-c", "id -u").Run() == nil {
					return img
				}
			}
		}
	}
	return ""
}

func TestChaosSandboxRealDockerCapacityAndCAProxy(t *testing.T) {
	if os.Getenv("AGENTD_TEST_REAL_DOCKER") != "1" {
		t.Skip("set AGENTD_TEST_REAL_DOCKER=1 to run real Docker sandbox capacity & CA/proxy verification")
	}
	if _, err := exec.LookPath("docker"); err != nil {
		t.Skip("docker binary not found")
	}
	image := pickLocalTestImage(t)
	if image == "" {
		t.Skip("no suitable local Docker image with sh found")
	}

	root := t.TempDir()
	caFile := filepath.Join(root, "corp-ca.pem")
	if err := os.WriteFile(caFile, []byte("-----BEGIN CERTIFICATE-----\nCORP-CA-CHAOS\n-----END CERTIFICATE-----\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	p := docker.NewWithOptions(docker.Options{
		WorkspacesDir:        filepath.Join(root, "ws"),
		DefaultImage:         image,
		AllowedImages:        []string{image},
		DefaultNetworkMode:   "none",
		AllowedNetworks:      []string{"none"},
		MaxSandboxContainers: 2,
		DefaultMemoryMB:      256,
		DefaultCPUs:          0.5,
		DefaultPidsLimit:     64,
		CABundlePath:         caFile,
		ProxyEnv: map[string]string{
			"HTTPS_PROXY": "http://proxy.corp:8080",
			"NO_PROXY":    "localhost,127.0.0.1,.corp.internal",
		},
	})
	t.Cleanup(func() { _ = p.CloseSandboxes(context.Background()) })

	prov, err := p.Provision(t.Context(), spi.SandboxProvisionRequest{
		ContainerImage: image, Count: 2, TTL: time.Minute,
	})
	if err != nil || prov.PreparedCount != 2 {
		t.Fatalf("Provision standbys = (%+v, %v), want 2", prov, err)
	}

	// 5 concurrent Prepares with max=2 must evict both standbys, admit exactly 2, and reject 3.
	type outcome struct {
		sid string
		ws  spi.PreparedWorkspace
		err error
	}
	const callers = 5
	results := make([]outcome, callers)
	var wg sync.WaitGroup
	for i := range callers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			sid := fmt.Sprintf("real-cap-%d", idx)
			ws, err := p.Prepare(t.Context(), sid, &pb.WorkspaceSpec{
				Mode: pb.WorkspaceMode_WORKSPACE_MODE_DOCKER,
				Sandbox: &pb.ContainerSandboxSpec{
					LifecycleMode:  pb.SandboxLifecycleMode_SANDBOX_LIFECYCLE_MODE_PER_SESSION,
					IdleTtlSeconds: 60,
				},
			})
			results[idx] = outcome{sid: sid, ws: ws, err: err}
		}(i)
	}
	wg.Wait()

	var okList []outcome
	var limitErrs int
	for _, r := range results {
		if r.err == nil {
			okList = append(okList, r)
			t.Cleanup(func() { _ = p.Cleanup(context.Background(), r.sid, r.ws) })
		} else if strings.Contains(r.err.Error(), "sandbox container limit (2) reached") {
			limitErrs++
		} else {
			t.Fatalf("unexpected Prepare error: %v", r.err)
		}
	}
	if len(okList) != 2 || limitErrs != callers-2 {
		t.Fatalf("concurrent capacity: succeeded=%d limitErrs=%d, want 2 and %d", len(okList), limitErrs, callers-2)
	}

	// Verify all 5 CA bundle env vars + dual-case proxy env inside the real container.
	envOut := runInRealSandbox(t, okList[0].ws.Sandbox, "sh", "-c",
		`printf 'SSL=%s|NODE=%s|GIT=%s|CURL=%s|REQ=%s|HP=%s|hp=%s|NP=%s|np=%s' "$SSL_CERT_FILE" "$NODE_EXTRA_CA_CERTS" "$GIT_SSL_CAINFO" "$CURL_CA_BUNDLE" "$REQUESTS_CA_BUNDLE" "$HTTPS_PROXY" "$https_proxy" "$NO_PROXY" "$no_proxy"`)
	const wantCA = "/run/agentd/certs/ca-bundle.crt"
	for _, want := range []string{
		"SSL=" + wantCA, "NODE=" + wantCA, "GIT=" + wantCA, "CURL=" + wantCA, "REQ=" + wantCA,
		"HP=http://proxy.corp:8080", "hp=http://proxy.corp:8080",
		"NP=localhost,127.0.0.1,.corp.internal", "np=localhost,127.0.0.1,.corp.internal",
	} {
		if !strings.Contains(envOut, want) {
			t.Fatalf("missing %q in real container env: %q", want, envOut)
		}
	}

	// Park 1 PER_SESSION container to idle; a 3rd live run must evict it cleanly.
	if err := p.Cleanup(t.Context(), okList[0].sid, okList[0].ws); err != nil {
		t.Fatalf("Cleanup to idle: %v", err)
	}
	ws3, err := p.Prepare(t.Context(), "real-cap-evict", &pb.WorkspaceSpec{
		Mode: pb.WorkspaceMode_WORKSPACE_MODE_DOCKER,
		Sandbox: &pb.ContainerSandboxSpec{
			LifecycleMode: pb.SandboxLifecycleMode_SANDBOX_LIFECYCLE_MODE_PER_RUN,
		},
	})
	if err != nil {
		t.Fatalf("expected idle eviction to admit live run, got: %v", err)
	}
	if err := p.Cleanup(t.Context(), "real-cap-evict", ws3); err != nil {
		t.Fatalf("Cleanup replacement: %v", err)
	}
}
