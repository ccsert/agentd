package chaos_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/app"
	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/credentials"
	"agentd.dev/agentd/internal/localnet"
	"agentd.dev/agentd/internal/procgroup"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"github.com/zalando/go-keyring"
)

const (
	profileRuntimeID   = "chaos-profile"
	chaosCredentialEnv = "AGENTD_CHAOS_CREDENTIAL_HELPER"
)

func TestChaos7DualProfileStrictIsolation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	root := chaosProfileTempDir(t)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("GIT_TERMINAL_PROMPT", "0")
	repo := initChaosGitRepo(t, ctx, root)
	alpha := launchChaosProfile(t, ctx, root, "alpha")
	beta := launchChaosProfile(t, ctx, root, "beta")
	profiles := []*chaosProfile{alpha, beta}
	for _, p := range profiles {
		p.connect(t, ctx)
	}

	if alpha.app.MachineID == "" || beta.app.MachineID == "" || alpha.app.MachineID == beta.app.MachineID {
		t.Fatalf("expected distinct machine identities: alpha=%q beta=%q", alpha.app.MachineID, beta.app.MachineID)
	}
	if alpha.address == beta.address || alpha.token == beta.token {
		t.Fatal("profiles share a daemon endpoint or bearer token")
	}
	assertDifferentProfileFiles(t, alpha.app.Config.StateDBPath(), beta.app.Config.StateDBPath(), 0)
	assertDifferentProfileFiles(t, alpha.app.Config.LocalTokenPath(), beta.app.Config.LocalTokenPath(), 0)
	if runtime.GOOS != "windows" {
		assertDifferentProfileFiles(t, alpha.app.Config.SocketPath(), beta.app.Config.SocketPath(), os.ModeSocket)
	}
	for i, p := range profiles {
		peer := profiles[1-i]
		res, err := p.client.GetStatus(ctx, chaosAuth(&pb.GetStatusRequest{}, p.token))
		if err != nil || res.Msg.GetMachine().GetMachineId() != p.app.MachineID ||
			res.Msg.GetMachine().GetProfileName() != p.app.Config.Profile {
			t.Fatalf("status for %s: %v, %v", p.app.Config.Profile, res, err)
		}
		_, err = p.client.GetStatus(ctx, chaosAuth(&pb.GetStatusRequest{}, peer.token))
		if connect.CodeOf(err) != connect.CodeUnauthenticated {
			t.Fatalf("%s accepted peer bearer token: %v", p.app.Config.Profile, err)
		}
	}

	t.Setenv(chaosCredentialEnv, root)
	_ = runProfileCommand(t, ctx, root, os.Args[0], "-test.run=^TestChaosProfileCredentialHelper$")
	assertDifferentProfileFiles(t,
		filepath.Join(alpha.app.Config.DataDir, "credentials", "control_plane_token.secret"),
		filepath.Join(beta.app.Config.DataDir, "credentials", "control_plane_token.secret"), 0)

	assertProfileRootRejected(t, ctx, alpha, beta.workspaceRoot)
	t.Run("symlink-traversal", func(t *testing.T) {
		link := filepath.Join(alpha.workspaceRoot, "peer")
		if err := os.Symlink(beta.workspaceRoot, link); err != nil {
			if chaosSymlinkUnavailable(err) {
				t.Skipf("creating directory symlinks requires Windows privileges: %v", err)
			}
			t.Fatal(err)
		}
		assertProfileRootRejected(t, ctx, alpha, link)
	})

	for i, p := range profiles {
		peer := profiles[1-i]
		localRun := p.startRun(t, ctx, "local", &pb.WorkspaceSpec{
			Mode: pb.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR, LocalPath: p.workspaceRoot,
		})
		p.assertRunIsolation(t, ctx, peer, localRun, "local")
	}

	worktreeRuns := make([]*pb.StartRunResponse, 0, len(profiles))
	worktrees := make([]string, 0, len(profiles))
	repoCaches := make([]string, 0, len(profiles))
	for i, p := range profiles {
		run := p.startRun(t, ctx, "git", &pb.WorkspaceSpec{
			Mode: pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE, RepoUrl: repo,
		})
		worktreeRuns = append(worktreeRuns, run)
		worktrees = append(worktrees, p.worktree(t, ctx, run.GetRunId()))
		gitDir := runProfileCommand(t, ctx, worktrees[i], "git", "rev-parse", "--git-common-dir")
		repoCaches = append(repoCaches, assertProfileChild(t, p.app.Config.RepoCacheDir(), filepath.FromSlash(strings.TrimSpace(gitDir)), ""))
	}
	for i, p := range profiles {
		p.assertRunIsolation(t, ctx, profiles[1-i], worktreeRuns[i], "git")
	}
	assertDifferentProfileFiles(t, worktrees[0], worktrees[1], os.ModeDir)
	assertDifferentProfileFiles(t, repoCaches[0], repoCaches[1], os.ModeDir)
	verifyIndependentCheckouts(t, worktrees)

	alpha.cancel()
	beta.cancel()
	for i, p := range profiles {
		select {
		case <-p.done:
		case <-ctx.Done():
			t.Fatalf("wait for profile %s to shut down: %v", p.app.Config.Profile, ctx.Err())
		}
		if p.runErr != nil {
			t.Fatalf("stop profile %s: %v", p.app.Config.Profile, p.runErr)
		}
		if runtime.GOOS != "windows" {
			assertProfileFileGone(t, p.app.Config.SocketPath())
		}
		_, err := p.app.Store.GetRun(ctx, worktreeRuns[i].GetRunId())
		if err == nil || !strings.Contains(err.Error(), "database is closed") {
			t.Fatalf("profile %s SQLite handle after shutdown: %v", p.app.Config.Profile, err)
		}
		assertProfileFileGone(t, p.app.Config.StateDBPath()+"-wal")
		store, err := sqlite.Open(ctx, p.app.Config.StateDBPath())
		if err != nil {
			t.Fatal(err)
		}
		records, readErr := store.ListRecordsAfter(ctx, worktreeRuns[i].GetStreamId(), 0, 16)
		if err := errors.Join(readErr, store.Close()); err != nil {
			t.Fatal(err)
		}
		p.assertProfileRecords(t, worktreeRuns[i], "git", records)
	}
}

type chaosProfile struct {
	app           *app.Application
	workspaceRoot string
	secret        string
	listening     <-chan string
	address       string
	token         string
	client        agentdv1connect.DaemonServiceClient
	cancel        context.CancelFunc
	done          chan struct{}
	runErr        error
}

// The daemon's readiness log includes the bound address after port-zero
// allocation on Windows as well as after UDS binding on Unix.
type profileReadyLog struct {
	slog.Handler
	address chan<- string
}

func (l profileReadyLog) Handle(ctx context.Context, entry slog.Record) error {
	if entry.Message == "agentd listening (Connect + gRPC h2c)" {
		entry.Attrs(func(attr slog.Attr) bool {
			if attr.Key == "addr" {
				l.address <- attr.Value.String()
				return false
			}
			return true
		})
	}
	return l.Handler.Handle(ctx, entry)
}

func launchChaosProfile(t *testing.T, ctx context.Context, root, name string) *chaosProfile {
	t.Helper()
	dataDir, workspaceRoot := filepath.Join(root, name), filepath.Join(root, "root-"+name)
	if err := os.Mkdir(workspaceRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{
		Profile: name, DataDir: dataDir, LocalAuth: true,
		AllowedWorkspaceRoot: []string{workspaceRoot},
		RuntimesDir:          filepath.Join(dataDir, "runtimes.d"),
		PluginsDir:           filepath.Join(dataDir, "plugins"),
	}
	cfg.ListenAddr = cfg.DefaultLocalSocketAddr()
	if runtime.GOOS == "windows" {
		cfg.ListenAddr = "127.0.0.1:0"
	}
	listening := make(chan string, 1)
	application, err := app.Compose(ctx, cfg, slog.New(profileReadyLog{
		Handler: slog.NewTextHandler(io.Discard, nil), address: listening,
	}))
	if err != nil {
		t.Fatal(err)
	}
	runCtx, cancel := context.WithCancel(ctx)
	p := &chaosProfile{
		app: application, workspaceRoot: workspaceRoot, secret: "fixture-private-" + name,
		listening: listening, cancel: cancel, done: make(chan struct{}),
	}
	application.Runtimes.MustRegister(isolationDriver{id: profileRuntimeID, open: p.open})
	t.Cleanup(func() {
		cancel()
		select {
		case <-p.done:
			if p.runErr != nil {
				t.Errorf("profile %s: %v", name, p.runErr)
			}
		case <-time.After(15 * time.Second):
			t.Errorf("profile %s did not shut down", name)
		}
	})
	go func() {
		defer close(p.done)
		p.runErr = application.Run(runCtx, true)
	}()
	return p
}

func (p *chaosProfile) connect(t *testing.T, ctx context.Context) {
	t.Helper()
	select {
	case p.address = <-p.listening:
	case <-p.done:
		t.Fatalf("profile %s stopped before listening: %v", p.app.Config.Profile, p.runErr)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	endpoint := p.app.Config.ListenAddr
	if runtime.GOOS == "windows" {
		endpoint = p.address
	}
	httpClient, baseURL, err := localnet.NewHTTPClient(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(httpClient.CloseIdleConnections)
	p.client = agentdv1connect.NewDaemonServiceClient(httpClient, baseURL)
	p.token, err = localnet.ReadLocalToken(p.app.Config.LocalTokenPath())
	if err != nil {
		t.Fatalf("read token for %s: %v", p.app.Config.Profile, err)
	}
}

func chaosAuth[T any](msg *T, token string) *connect.Request[T] {
	req := connect.NewRequest(msg)
	req.Header().Set("Authorization", "Bearer "+token)
	return req
}

func (p *chaosProfile) open(_ context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	req.Host.RegisterSecret(p.secret)
	records := make(chan *pb.RecordEnvelope, 1)
	records <- isolationText(p.app.Config.Profile + "/" + req.Spec.GetPrompt() + " " + p.secret)
	close(records)
	return isolationSession{events: records}, nil
}

func (p *chaosProfile) startRun(t *testing.T, ctx context.Context, kind string, ws *pb.WorkspaceSpec) *pb.StartRunResponse {
	t.Helper()
	resp, err := p.client.StartRun(ctx, chaosAuth(&pb.StartRunRequest{Spec: &pb.RunSpec{
		RuntimeId: profileRuntimeID,
		SessionId: "shared-session-" + kind,
		Prompt:    kind, Workspace: ws,
	}}, p.token))
	if err != nil {
		t.Fatalf("start %s %s: %v", p.app.Config.Profile, kind, err)
	}
	return resp.Msg
}

func assertProfileRootRejected(t *testing.T, ctx context.Context, p *chaosProfile, path string) {
	t.Helper()
	_, err := p.client.StartRun(ctx, chaosAuth(&pb.StartRunRequest{Spec: &pb.RunSpec{
		RuntimeId: profileRuntimeID,
		Workspace: &pb.WorkspaceSpec{Mode: pb.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR, LocalPath: path},
	}}, p.token))
	if connect.CodeOf(err) != connect.CodeFailedPrecondition ||
		!strings.Contains(err.Error(), "outside configured allowed_workspace_roots") {
		t.Fatalf("%s workspace should fail the allowed-root check for %q: %v", p.app.Config.Profile, path, err)
	}
}

func (p *chaosProfile) assertRunIsolation(t *testing.T, ctx context.Context, peer *chaosProfile, run *pb.StartRunResponse, kind string) {
	t.Helper()
	_, err := peer.client.GetRun(ctx, chaosAuth(&pb.GetRunRequest{RunId: run.GetRunId()}, peer.token))
	if connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("%s can retrieve %s run %s: %v", peer.app.Config.Profile, p.app.Config.Profile, run.GetRunId(), err)
	}
	records, err := readProfileStream(ctx, peer, &pb.SubscribeEventsRequest{RunId: run.GetRunId()})
	if connect.CodeOf(err) != connect.CodeNotFound || len(records) != 0 {
		t.Fatalf("%s can subscribe to peer run %s: %v (%d records)", peer.app.Config.Profile, run.GetRunId(), err, len(records))
	}
	records, err = readProfileStream(ctx, peer, &pb.SubscribeEventsRequest{StreamId: run.GetStreamId()})
	if err != nil || len(records) != 0 {
		t.Fatalf("%s stream lookup for foreign stream %s: %v (%d records)", peer.app.Config.Profile, run.GetStreamId(), err, len(records))
	}
	records, err = readProfileStream(ctx, p, &pb.SubscribeEventsRequest{RunId: run.GetRunId(), Follow: true})
	if err != nil {
		t.Fatal(err)
	}
	p.assertProfileRecords(t, run, kind, records)
}

func readProfileStream(ctx context.Context, p *chaosProfile, req *pb.SubscribeEventsRequest) ([]*pb.RecordEnvelope, error) {
	stream, err := p.client.SubscribeEvents(ctx, chaosAuth(req, p.token))
	if err != nil {
		return nil, err
	}
	defer stream.Close()
	var records []*pb.RecordEnvelope
	for stream.Receive() {
		records = append(records, stream.Msg().GetRecord())
	}
	return records, stream.Err()
}

func (p *chaosProfile) assertProfileRecords(t *testing.T, run *pb.StartRunResponse, kind string, records []*pb.RecordEnvelope) {
	t.Helper()
	var inputs, markers, terminals int
	for i, rec := range records {
		if rec.GetRunId() != run.GetRunId() || rec.GetStreamId() != run.GetStreamId() ||
			rec.GetSessionId() != run.GetSessionId() || rec.GetSeq() != uint64(i+1) {
			t.Fatalf("foreign or out-of-order record on profile %s: %v", p.app.Config.Profile, rec)
		}
		if ev := rec.GetSemanticEvent(); ev != nil {
			switch ev.GetKind() {
			case pb.SemanticEventKind_SEMANTIC_EVENT_KIND_USER_INPUT:
				inputs++
				if ev.GetText() != kind {
					t.Fatalf("unexpected user input in %s stream: %v", p.app.Config.Profile, rec)
				}
			default:
				markers++
				if text := p.app.Config.Profile + "/" + kind + " [REDACTED]"; ev.GetText() != text || !rec.GetRedacted() {
					t.Fatalf("unexpected event in %s stream: %v", p.app.Config.Profile, rec)
				}
			}
		}
		if rec.GetControlEvent().GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL {
			terminals++
		}
	}
	if inputs != 1 || markers != 1 || terminals != 1 {
		t.Fatalf("%s %s: expected one user input, one profile marker, and one terminal, got %d, %d, and %d", p.app.Config.Profile, kind, inputs, markers, terminals)
	}
}

func (p *chaosProfile) worktree(t *testing.T, ctx context.Context, runID string) string {
	t.Helper()
	rec, err := p.app.Store.GetRun(ctx, runID)
	if err != nil {
		t.Fatal(err)
	}
	return assertProfileChild(t, p.app.Config.WorktreesDir(), rec.Workdir, "wt-")
}

func assertProfileChild(t *testing.T, root, path, prefix string) string {
	t.Helper()
	realRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}
	realPath, err := filepath.EvalSymlinks(path)
	if err != nil {
		t.Fatal(err)
	}
	rel, err := filepath.Rel(realRoot, realPath)
	if err != nil || rel == "." || rel == ".." || filepath.Base(rel) != rel || !strings.HasPrefix(rel, prefix) {
		t.Fatalf("resolved path %q is not a %q child of %q: %v", realPath, prefix, realRoot, err)
	}
	return realPath
}

func assertDifferentProfileFiles(t *testing.T, alpha, beta string, kind os.FileMode) {
	t.Helper()
	info := make([]os.FileInfo, 0, 2)
	for _, path := range []string{alpha, beta} {
		stat, err := os.Lstat(path)
		if err != nil {
			t.Fatal(err)
		}
		if stat.Mode().Type() != kind {
			t.Fatalf("%s: unexpected file mode %v", path, stat.Mode())
		}
		if runtime.GOOS != "windows" && (kind == os.ModeSocket || strings.HasSuffix(path, ".token") || strings.HasSuffix(path, ".secret")) &&
			stat.Mode().Perm() != 0o600 {
			t.Fatalf("%s: permissions %04o, want 0600", path, stat.Mode().Perm())
		}
		info = append(info, stat)
	}
	if os.SameFile(info[0], info[1]) {
		t.Fatalf("profiles share a file: %s and %s", alpha, beta)
	}
}

func assertProfileFileGone(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("%s still present after shutdown: %v", path, err)
	}
}

func initChaosGitRepo(t *testing.T, ctx context.Context, root string) string {
	t.Helper()
	repo := filepath.Join(root, "origin-repo")
	if err := os.Mkdir(repo, 0o700); err != nil {
		t.Fatal(err)
	}
	runProfileCommand(t, ctx, repo, "git", "init", "--quiet", "--template=")
	if err := os.WriteFile(filepath.Join(repo, "tracked.txt"), []byte("origin"), 0o600); err != nil {
		t.Fatal(err)
	}
	runProfileCommand(t, ctx, repo, "git", "add", "tracked.txt")
	runProfileCommand(t, ctx, repo, "git", "-c", "user.name=Chaos Test", "-c", "user.email=chaos@example.invalid",
		"commit", "--quiet", "-m", "seed worktrees")
	return repo
}

func verifyIndependentCheckouts(t *testing.T, worktrees []string) {
	t.Helper()
	alpha, beta := filepath.Join(worktrees[0], "tracked.txt"), filepath.Join(worktrees[1], "tracked.txt")
	assertDifferentProfileFiles(t, alpha, beta, 0)
	if err := os.WriteFile(alpha, []byte("alpha-only"), 0o600); err != nil {
		t.Fatal(err)
	}
	if content, err := os.ReadFile(beta); err != nil || string(content) != "origin" {
		t.Fatalf("beta checkout changed by alpha: %q, %v", content, err)
	}
}

func runProfileCommand(t *testing.T, ctx context.Context, dir, exe string, args ...string) string {
	t.Helper()
	cmd := exec.CommandContext(ctx, exe, args...)
	cmd.Dir = dir
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr = &output, &output
	procgroup.Configure(cmd)
	cmd.Cancel = func() error {
		procgroup.Terminate(cmd, 0)
		return nil
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	if err := procgroup.Assign(cmd); err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatal(err)
	}
	defer procgroup.Release(cmd)
	if err := cmd.Wait(); err != nil {
		t.Fatalf("%s %v: %v\n%s", filepath.Base(exe), args, err, output.String())
	}
	return output.String()
}

func TestChaosProfileCredentialHelper(t *testing.T) {
	root := os.Getenv(chaosCredentialEnv)
	if root == "" {
		return
	}
	keyring.MockInitWithError(errors.New("test keyring unavailable"))
	const key = "control_plane_token"
	alpha := credentials.NewStore("alpha", filepath.Join(root, "alpha"))
	beta := credentials.NewStore("beta", filepath.Join(root, "beta"))
	for _, pair := range []struct {
		writer, peer *credentials.Store
		value        string
	}{{alpha, beta, "alpha-test-credential"}, {beta, alpha, "beta-test-credential"}} {
		if _, err := pair.writer.Get(key); !errors.Is(err, credentials.ErrNotFound) {
			t.Fatalf("profile can read a peer credential before setting its own: %v", err)
		}
		if err := pair.writer.Set(key, pair.value); err != nil {
			t.Fatal(err)
		}
	}
	for _, pair := range []struct {
		store *credentials.Store
		want  string
	}{{alpha, "alpha-test-credential"}, {beta, "beta-test-credential"}} {
		if got, err := pair.store.Get(key); err != nil || got != pair.want {
			t.Fatalf("profile failed to read its own credential: %v", err)
		}
	}
}
