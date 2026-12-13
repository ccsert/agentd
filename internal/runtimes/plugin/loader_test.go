package plugin_test

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/runtimes/plugin"
	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	goplugin "github.com/hashicorp/go-plugin"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestPluginLoader(t *testing.T) {
	name := "agentd-driver-echo"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	buildCtx, cancelBuild := context.WithTimeout(t.Context(), time.Minute)
	defer cancelBuild()
	bin := filepath.Join(t.TempDir(), name)
	cmd := exec.CommandContext(buildCtx, "go", "build", "-mod=readonly", "-o", bin, "./examples/plugins/go-echo")
	cmd.Dir = "../../.."
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0", "GOPROXY=off", "GOSUMDB=off", "GOTOOLCHAIN=local")
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build Go echo plugin offline: %v\n%s", err, output)
	}
	executable, err := os.ReadFile(bin)
	if err != nil {
		t.Fatal(err)
	}
	digest := fmt.Sprintf("%x", sha256.Sum256(executable))

	t.Run("round trip and replay", func(t *testing.T) {
		dir := filepath.Dir(bin)
		// Discovery would fail if it tried to execute this unlisted entry.
		writeExecutable(t, filepath.Join(dir, name+"-unlisted"), []byte("not an executable"))
		loaded := loadEcho(t, dir, map[string]string{name: strings.ToUpper(digest)})
		testRoundTrip(t, loaded)
	})

	t.Run("allowlist rejects tampered and empty digests before launch", func(t *testing.T) {
		dir := t.TempDir()
		writeExecutable(t, filepath.Join(dir, name), []byte("tampered, deliberately not executable"))
		for _, tc := range []struct {
			hash string
			want string
		}{
			{digest, "sha256 mismatch"},
			{"", "empty sha256 allowlist entry"},
		} {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			loaded, err := plugin.DiscoverAndLoad(ctx, dir, map[string]string{name: tc.hash})
			cancel()
			for _, p := range loaded {
				p.Close()
			}
			if len(loaded) != 0 || err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("tampered plugin loaded or incorrect failure: loaded=%d, err=%v, want %q", len(loaded), err, tc.want)
			}
		}
	})

	t.Run("explicit close with a live stream", func(t *testing.T) {
		loaded := loadEcho(t, filepath.Dir(bin), map[string]string{name: digest})
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		sess := openEcho(t, ctx, loaded.Drivers[0], &agentdv1.RunSpec{RuntimeId: "echo"}, "")
		control(t, nextRecord(t, ctx, sess.Events()), agentdv1.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED)
		closeConcurrently(t, ctx, sess, agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED)
		terminal := control(t, nextRecord(t, ctx, sess.Events()), agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL)
		if terminal.GetRunState() != agentdv1.RunState_RUN_STATE_SUCCEEDED {
			t.Fatalf("unexpected terminal record: %v", terminal)
		}
		expectClosed(t, ctx, sess.Events())
	})

	for _, abrupt := range []bool{false, true} {
		testName := "client kill"
		if abrupt {
			testName = "abrupt process exit"
		}
		t.Run(testName, func(t *testing.T) {
			loaded := loadEcho(t, filepath.Dir(bin), map[string]string{name: digest})
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			spec := &agentdv1.RunSpec{RuntimeId: "echo", RunId: "crash-run", SessionId: "crash-session", Prompt: "before exit"}
			sess := openEcho(t, ctx, loaded.Drivers[0], spec, "")
			control(t, nextRecord(t, ctx, sess.Events()), agentdv1.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED)
			control(t, nextRecord(t, ctx, sess.Events()), agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED)
			closedTurn := nextRecord(t, ctx, sess.Events())
			assertText(t, closedTurn, "before exit", "")
			last := nextRecord(t, ctx, sess.Events())
			control(t, last, agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED)

			if abrupt {
				process, err := os.FindProcess(loaded.Client.ReattachConfig().Pid)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = process.Release() }()
				if err := process.Kill(); err != nil {
					t.Fatal(err)
				}
			} else {
				loaded.Client.Kill()
			}

			rec := nextRecord(t, ctx, sess.Events())
			event := control(t, rec, agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL)
			if event.GetRunState() != agentdv1.RunState_RUN_STATE_FAILED ||
				event.GetFailure().GetCode() != agentdv1.FailureCode_FAILURE_CODE_PROCESS_CRASHED ||
				event.GetCleanupState() != agentdv1.CleanupState_CLEANUP_STATE_UNKNOWN ||
				rec.GetSeq() != last.GetSeq()+1 || rec.GetRunId() != spec.GetRunId() ||
				rec.GetSessionId() != spec.GetSessionId() || rec.GetStreamId() != sess.StreamID() || rec.GetTurnId() != last.GetTurnId() {
				t.Fatalf("unexpected crash record: %v", rec)
			}
			expectClosed(t, ctx, sess.Events())
			closeConcurrently(t, ctx, sess, agentdv1.CleanupState_CLEANUP_STATE_UNKNOWN)
		})
	}
}

func testRoundTrip(t *testing.T, loaded *plugin.LoadedPlugin) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	manifest, err := loaded.RPC.GetPluginManifest(ctx, &agentdv1.GetPluginManifestRequest{})
	if err != nil || manifest.GetPluginName() != "echo" || manifest.GetApiVersion() != "1" || manifest.GetPluginVersion() == "" {
		t.Fatalf("manifest = %v, %v", manifest, err)
	}
	connection, err := loaded.Client.Client()
	if err != nil {
		t.Fatal(err)
	}
	if err := connection.Ping(); err != nil {
		t.Fatalf("gRPC health check: %v", err)
	}

	registry := spi.NewRuntimeRegistry()
	if len(loaded.Drivers) != 1 {
		t.Fatalf("expected one driver: %v", loaded.Drivers)
	}
	registry.MustRegister(loaded.Drivers[0])
	driver, ok := registry.Get("echo")
	if !ok || driver.ID() != "echo" || driver.Family() != agentdv1.ProtocolFamily_PROTOCOL_FAMILY_PLUGIN || driver.Source() != "plugin" {
		t.Fatalf("unexpected registered driver: %v", driver)
	}
	probe, err := driver.Probe(ctx, agentdv1.ProbeLevel_PROBE_LEVEL_LOCAL)
	caps := probe.GetCapabilities()
	if err != nil || !probe.GetInstalled() || probe.GetRuntimeId() != driver.ID() ||
		probe.GetProtocolFamily() != driver.Family() || probe.GetSource() != driver.Source() ||
		probe.GetVersion() != manifest.GetPluginVersion() || !caps.GetSupportsSteer() ||
		!caps.GetSupportsWithdraw() || !caps.GetSupportsUserQuestions() || caps.GetSupportsResume() || caps.GetDurableNativeQueue() {
		t.Fatalf("unexpected probe: %v, %v", probe, err)
	}

	sender := &agentdv1.ActorRef{ActorId: "actor", DisplayName: "Example actor"}
	spec := &agentdv1.RunSpec{
		RuntimeId: "echo", RunId: "run", SessionId: "session", InputId: "initial", Prompt: "hello", Sender: sender,
		UserQuestionsMode: "host",
	}
	workdir := t.TempDir()
	sess := openEcho(t, ctx, driver, spec, workdir)
	if !proto.Equal(sess.EffectiveCapabilities(), caps) || sess.StreamID() == "" {
		t.Fatalf("bad open response: stream=%q, caps=%v", sess.StreamID(), sess.EffectiveCapabilities())
	}

	var seq uint64
	recv := func() *agentdv1.RecordEnvelope {
		rec := nextRecord(t, ctx, sess.Events())
		seq++
		if rec.GetSeq() != seq || rec.GetRunId() != spec.GetRunId() ||
			rec.GetSessionId() != spec.GetSessionId() || rec.GetStreamId() != sess.StreamID() || !rec.GetObservedAt().IsValid() {
			t.Fatalf("unexpected envelope: %v", rec)
		}
		return rec
	}
	if opened := control(t, recv(), agentdv1.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED); opened.GetMessage() != workdir {
		t.Fatalf("resolved workdir = %q, want %q", opened.GetMessage(), workdir)
	}
	started := control(t, recv(), agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED)
	if started.GetInputId() != spec.GetInputId() || !proto.Equal(started.GetSender(), sender) {
		t.Fatalf("opening RunSpec did not arrive intact: %v", started)
	}
	assertText(t, recv(), spec.Prompt, sender.GetActorId())
	control(t, recv(), agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED)

	deliver := func(id, content string, mode agentdv1.DeliveryMode, wait agentdv1.DeliveryStatus, accepted bool) {
		t.Helper()
		result, err := sess.Deliver(ctx, "cmd-"+id, sender, &agentdv1.DeliverInputCommand{InputId: id, Content: content, Mode: mode})
		if err != nil || result.GetAccepted() != accepted || result.GetDeliveryStatus() != wait ||
			result.GetCommandId() != "cmd-"+id || result.GetRunId() != spec.GetRunId() || !result.GetProcessedAt().IsValid() {
			t.Fatalf("command %s: got %v, %v, want %s (accepted=%v)", id, result, err, wait, accepted)
		}
	}
	const after = agentdv1.DeliveryMode_DELIVERY_MODE_AFTER_TURN
	const idle = agentdv1.DeliveryMode_DELIVERY_MODE_WHEN_IDLE
	const now = agentdv1.DeliveryMode_DELIVERY_MODE_NOW
	deliver("idle-now", "refused", now, agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_NO_ACTIVE_TURN, false)
	deliver("question", "/ask", idle, agentdv1.DeliveryStatus_DELIVERY_STATUS_STARTED, true)
	control(t, recv(), agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED)
	question := control(t, recv(), agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED).GetInteraction().GetRequestId()
	if question == "" {
		t.Fatal("echo question missing request ID")
	}
	deliver("steer", "injected", now, agentdv1.DeliveryStatus_DELIVERY_STATUS_INJECTED, true)
	assertText(t, recv(), "injected", sender.GetActorId())
	deliver("busy", "refused", idle, agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY, false)
	deliver("withdraw", "must never run", after, agentdv1.DeliveryStatus_DELIVERY_STATUS_QUEUED_NATIVE, true)
	deliver("queue", "queued", after, agentdv1.DeliveryStatus_DELIVERY_STATUS_QUEUED_NATIVE, true)
	if err := sess.Withdraw(ctx, "withdraw"); err != nil {
		t.Fatal(err)
	}
	requireRejection(t, sess.Withdraw(ctx, "withdraw"), "input is not queued")
	requireFailure(t, sess.AnswerInteraction(ctx, &agentdv1.AnswerInteractionCommand{RequestId: "wrong"}), "plugin interaction is not pending", agentdv1.FailureCode_FAILURE_CODE_POLICY_REJECTED)
	if err := sess.AnswerInteraction(ctx, &agentdv1.AnswerInteractionCommand{RequestId: question, AnswerText: "answered"}); err != nil {
		t.Fatal(err)
	}
	control(t, recv(), agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED)
	assertText(t, recv(), "answered", "")
	control(t, recv(), agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED)
	if started := control(t, recv(), agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED); started.GetInputId() != "queue" {
		t.Fatalf("wrong queued input started: %v", started)
	}
	assertText(t, recv(), "queued", sender.GetActorId())
	control(t, recv(), agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED)

	testReplay(t, ctx, loaded.RPC, spec)
	deliver("abort", "/ask", after, agentdv1.DeliveryStatus_DELIVERY_STATUS_STARTED, true)
	control(t, recv(), agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED)
	aborted := control(t, recv(), agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED).GetInteraction().GetRequestId()
	if err := sess.Abort(ctx, "test abort reason"); err != nil {
		t.Fatal(err)
	}
	if got := control(t, recv(), agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED).GetInteraction().GetRequestId(); got != aborted {
		t.Fatalf("abort settled %q, want %q", got, aborted)
	}
	if ended := control(t, recv(), agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED); ended.GetRunState() != agentdv1.RunState_RUN_STATE_CANCELLED || ended.GetMessage() != "test abort reason" {
		t.Fatalf("unexpected abort event: %v", ended)
	}
	requireRejection(t, sess.Abort(ctx, "idle"), "no active echo turn")
	deliver("finish", "/finish", idle, agentdv1.DeliveryStatus_DELIVERY_STATUS_STARTED, true)
	control(t, recv(), agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED)
	control(t, recv(), agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED)
	terminal := control(t, recv(), agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL)
	if terminal.GetRunState() != agentdv1.RunState_RUN_STATE_SUCCEEDED || terminal.GetFailure() != nil {
		t.Fatalf("unexpected terminal: %v", terminal)
	}
	expectClosed(t, ctx, sess.Events())
	closeConcurrently(t, ctx, sess, agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED)
}

func testReplay(t *testing.T, ctx context.Context, rpc agentdv1.DriverPluginServiceClient, spec *agentdv1.RunSpec) {
	t.Helper()
	session, err := rpc.OpenPluginSession(ctx, &agentdv1.OpenPluginSessionRequest{Spec: spec})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_, _ = rpc.ClosePluginSession(ctx, &agentdv1.ClosePluginSessionRequest{PluginSessionId: session.GetPluginSessionId()})
	}()
	stream, err := rpc.StreamPluginRecords(ctx, &agentdv1.StreamPluginRecordsRequest{PluginSessionId: session.GetPluginSessionId(), AfterSeq: 3})
	if err != nil {
		t.Fatal(err)
	}
	msg, err := stream.Recv()
	if err != nil || msg.GetRecord().GetSeq() != 4 {
		t.Fatalf("resume after seq=3: %v, %v", msg, err)
	}
	control(t, msg.GetRecord(), agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED)
	_, err = rpc.DeliverPluginInput(ctx, &agentdv1.DeliverPluginInputRequest{
		PluginSessionId: session.GetPluginSessionId(),
		Input:           &agentdv1.DeliverInputCommand{InputId: "end", Content: "/finish", Mode: agentdv1.DeliveryMode_DELIVERY_MODE_WHEN_IDLE},
	})
	if err != nil {
		t.Fatal(err)
	}
	for seq, kind := range []agentdv1.ControlEventKind{
		agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED,
		agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED,
		agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL,
	} {
		msg, err := stream.Recv()
		if err != nil || msg.GetRecord().GetSeq() != uint64(seq+5) {
			t.Fatalf("live record: %v, %v", msg, err)
		}
		control(t, msg.GetRecord(), kind)
	}
	if _, err := stream.Recv(); err != io.EOF {
		t.Fatalf("stream completion = %v, want EOF", err)
	}
}

func requireRejection(t *testing.T, err error, message string) {
	t.Helper()
	requireFailure(t, err, message, agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION)
}

func requireFailure(t *testing.T, err error, message string, code agentdv1.FailureCode) {
	t.Helper()
	result := status.Convert(err)
	if result.Code() != codes.FailedPrecondition || result.Message() != message {
		t.Fatalf("expected structured rejection %q, got %v", message, err)
	}
	details := result.Details()
	if len(details) != 1 {
		t.Fatalf("missing failure details: %v", details)
	}
	failure, ok := details[0].(*agentdv1.FailureDetail)
	if !ok || failure.GetCode() != code {
		t.Fatalf("unexpected failure details: %v", details)
	}
}

func closeConcurrently(t *testing.T, ctx context.Context, sess spi.RuntimeSession, want agentdv1.CleanupState) {
	t.Helper()
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			if got := sess.Close(ctx, false); got != want {
				t.Errorf("Close = %s, want %s", got, want)
			}
		})
	}
	wg.Wait()
}

func writeExecutable(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o700); err != nil {
		t.Fatal(err)
	}
}

func loadEcho(t *testing.T, dir string, list map[string]string) *plugin.LoadedPlugin {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	loaded, err := plugin.DiscoverAndLoad(ctx, dir, list)
	for _, p := range loaded {
		t.Cleanup(p.Close)
	}
	if err != nil || len(loaded) != 1 {
		t.Fatalf("discover echo: loaded %d plugin(s), error %v", len(loaded), err)
	}
	return loaded[0]
}

func openEcho(t *testing.T, ctx context.Context, driver spi.RuntimeDriver, spec *agentdv1.RunSpec, workdir string) spi.RuntimeSession {
	t.Helper()
	session, err := driver.OpenSession(ctx, spi.OpenRequest{Spec: spec, ResolvedWorkdir: workdir})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		session.Close(ctx, true)
	})
	return session
}

func nextRecord(t *testing.T, ctx context.Context, events <-chan *agentdv1.RecordEnvelope) *agentdv1.RecordEnvelope {
	t.Helper()
	select {
	case rec, ok := <-events:
		if !ok || rec == nil {
			t.Fatal("record stream closed unexpectedly")
		}
		return rec
	case <-ctx.Done():
		t.Fatalf("wait for record: %v", ctx.Err())
		return nil
	}
}

func expectClosed(t *testing.T, ctx context.Context, events <-chan *agentdv1.RecordEnvelope) {
	t.Helper()
	select {
	case rec, ok := <-events:
		if ok {
			t.Fatalf("expected closed record stream, got %v", rec)
		}
	case <-ctx.Done():
		t.Fatalf("wait for closed stream: %v", ctx.Err())
	}
}

func control(t *testing.T, rec *agentdv1.RecordEnvelope, want agentdv1.ControlEventKind) *agentdv1.ControlEvent {
	t.Helper()
	event := rec.GetControlEvent()
	if event.GetKind() != want {
		t.Fatalf("expected %s, got %v", want, rec)
	}
	return event
}

func assertText(t *testing.T, rec *agentdv1.RecordEnvelope, text, actor string) {
	t.Helper()
	event := rec.GetSemanticEvent()
	if event.GetKind() != agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA ||
		event.GetText() != text || event.GetSender().GetActorId() != actor || rec.GetTurnId() == "" {
		t.Fatalf("expected text %q from actor %q in a turn, got %v", text, actor, rec)
	}
}

type parityFixture struct {
	agentdv1.UnimplementedDriverPluginServiceServer
	scenario     string
	closeRecords chan struct{}
}

func TestMain(m *testing.M) {
	if os.Getenv(plugin.HandshakeConfig.MagicCookieKey) == plugin.HandshakeConfig.MagicCookieValue {
		goplugin.Serve(&goplugin.ServeConfig{
			HandshakeConfig: plugin.HandshakeConfig, GRPCServer: goplugin.DefaultGRPCServer,
			Plugins: map[string]goplugin.Plugin{
				plugin.PluginKey: &plugin.GRPCPlugin{Impl: parityFixture{
					scenario: os.Getenv("AGENTD_RUNTIME_TEST_SCENARIO"), closeRecords: make(chan struct{}),
				}},
			},
		})
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func (f parityFixture) GetPluginManifest(context.Context, *agentdv1.GetPluginManifestRequest) (*agentdv1.GetPluginManifestResponse, error) {
	version := "1"
	if value, ok := os.LookupEnv("AGENTD_RUNTIME_TEST_VERSION"); ok {
		version = value
	}
	return &agentdv1.GetPluginManifestResponse{ApiVersion: version,
		RuntimeIds: []string{"fixture"}, SupportsCompact: f.scenario != "legacy", SupportsSessionList: f.scenario == "full",
	}, nil
}

func (f parityFixture) OpenPluginSession(_ context.Context, req *agentdv1.OpenPluginSessionRequest) (*agentdv1.OpenPluginSessionResponse, error) {
	handle := "original"
	if req.GetSpec().GetForkSession() {
		handle = "forked"
	}
	return &agentdv1.OpenPluginSessionResponse{PluginSessionId: "plugin-session", NativeSessionHandle: handle}, nil
}

func (f parityFixture) ClosePluginSession(_ context.Context, req *agentdv1.ClosePluginSessionRequest) (*agentdv1.ClosePluginSessionResponse, error) {
	if req.GetPluginSessionId() != "plugin-session" || (!req.GetForce() && f.scenario != "close-drain") {
		return nil, status.Error(codes.InvalidArgument, "unexpected close request")
	}
	if f.scenario == "close-drain" {
		close(f.closeRecords)
	}
	return &agentdv1.ClosePluginSessionResponse{CleanupState: agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED}, nil
}

func (f parityFixture) StreamPluginRecords(req *agentdv1.StreamPluginRecordsRequest, stream agentdv1.DriverPluginService_StreamPluginRecordsServer) error {
	if f.scenario != "close-drain" {
		return status.Error(codes.Unimplemented, "no fixture records")
	}
	if req.GetPluginSessionId() != "plugin-session" {
		return status.Error(codes.InvalidArgument, "unexpected stream request")
	}
	send := func(seq uint64, event *agentdv1.ControlEvent) error {
		return stream.Send(&agentdv1.StreamPluginRecordsResponse{Record: &agentdv1.RecordEnvelope{
			Seq: seq, Payload: &agentdv1.RecordEnvelope_ControlEvent{ControlEvent: event},
		}})
	}
	if err := send(1, &agentdv1.ControlEvent{Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED}); err != nil {
		return err
	}
	select {
	case <-f.closeRecords:
	case <-stream.Context().Done():
		return stream.Context().Err()
	}
	if err := send(2, &agentdv1.ControlEvent{
		Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, RunState: agentdv1.RunState_RUN_STATE_SUCCEEDED,
		Usage: &agentdv1.UsageMetrics{InputTokens: 12, OutputTokens: 7},
	}); err != nil {
		return err
	}
	return send(3, &agentdv1.ControlEvent{Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_SESSION_CLOSED})
}

func TestPluginCloseDrainsTerminalAndUsage(t *testing.T) {
	t.Setenv("AGENTD_RUNTIME_TEST_SCENARIO", "close-drain")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := plugin.LoadFromBinary(ctx, bin, "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(loaded.Close)
	driver := loaded.Drivers[0]
	s := openEcho(t, ctx, driver, &agentdv1.RunSpec{RuntimeId: driver.ID()}, t.TempDir())
	control(t, nextRecord(t, ctx, s.Events()), agentdv1.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED)
	closeConcurrently(t, ctx, s, agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED)
	terminal := control(t, nextRecord(t, ctx, s.Events()), agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL)
	if terminal.GetRunState() != agentdv1.RunState_RUN_STATE_SUCCEEDED ||
		!proto.Equal(terminal.GetUsage(), &agentdv1.UsageMetrics{InputTokens: 12, OutputTokens: 7}) {
		t.Fatalf("final plugin record: %v", terminal)
	}
	control(t, nextRecord(t, ctx, s.Events()), agentdv1.ControlEventKind_CONTROL_EVENT_KIND_SESSION_CLOSED)
	expectClosed(t, ctx, s.Events())
}

func (f parityFixture) ListPluginSessions(_ context.Context, req *agentdv1.ListPluginSessionsRequest) (*agentdv1.ListPluginSessionsResponse, error) {
	if req.GetRuntimeId() != "fixture" || req.GetWorkdir() != "/repo" || req.GetLimit() != 1 {
		return nil, status.Error(codes.InvalidArgument, "unexpected list request")
	}
	switch req.GetCursor() {
	case "":
		return &agentdv1.ListPluginSessionsResponse{
			Sessions: []*agentdv1.RuntimeSessionInfo{{RuntimeId: "fixture", NativeSessionHandle: "a"}}, NextCursor: "page2",
		}, nil
	case "page2":
		return &agentdv1.ListPluginSessionsResponse{
			Sessions: []*agentdv1.RuntimeSessionInfo{{RuntimeId: "fixture", NativeSessionHandle: "b"}},
		}, nil
	default:
		return nil, status.Error(codes.InvalidArgument, "unexpected cursor")
	}
}

func (f parityFixture) CompactPluginSession(_ context.Context, req *agentdv1.CompactPluginSessionRequest) (*agentdv1.CompactPluginSessionResponse, error) {
	if f.scenario == "unimplemented" {
		return nil, status.Error(codes.Unimplemented, "compact")
	}
	if req.GetPluginSessionId() != "plugin-session" || req.GetCommandId() != "compact-id" || req.GetInstructions() != "summarize" {
		return nil, status.Error(codes.InvalidArgument, "unexpected compact request")
	}
	return &agentdv1.CompactPluginSessionResponse{Result: &agentdv1.CommandResult{Accepted: true, CommandId: req.GetCommandId()}}, nil
}

func TestRuntimePluginParity(t *testing.T) {
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, scenario := range []string{"full", "legacy", "unimplemented"} {
		t.Run(scenario, func(t *testing.T) {
			t.Setenv("AGENTD_RUNTIME_TEST_SCENARIO", scenario)
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			loaded, err := plugin.LoadFromBinary(ctx, bin, "")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(loaded.Close)
			driver := loaded.Drivers[0]
			lister, canList := driver.(spi.SessionLister)
			if canList != (scenario == "full") {
				t.Fatalf("list capability = %v", canList)
			}
			if canList {
				items, next, err := lister.ListSessions(ctx, "/repo", 1, "")
				if err != nil || len(items) != 1 || items[0].GetNativeSessionHandle() != "a" || next != "page2" {
					t.Fatalf("first page = %v, %q, %v", items, next, err)
				}
				items, next, err = lister.ListSessions(ctx, "/repo", 1, next)
				if err != nil || len(items) != 1 || items[0].GetNativeSessionHandle() != "b" || next != "" {
					t.Fatalf("second page = %v, %q, %v", items, next, err)
				}
			}
			session := openEcho(t, ctx, driver, &agentdv1.RunSpec{RuntimeId: driver.ID(), ForkSession: true}, "/repo")
			if session.NativeSessionHandle() != "forked" {
				t.Fatalf("native session handle = %q", session.NativeSessionHandle())
			}
			compactor, canCompact := session.(spi.CompactingSession)
			if canCompact != (scenario != "legacy") {
				t.Fatalf("compact capability = %v", canCompact)
			}
			if canCompact {
				result, err := compactor.Compact(ctx, "compact-id", "summarize")
				if err != nil {
					t.Fatal(err)
				}
				if scenario == "full" && (!result.GetAccepted() || result.GetCommandId() != "compact-id") {
					t.Fatalf("compact result = %v", result)
				}
				if scenario == "unimplemented" && (result.GetDeliveryStatus() != agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED ||
					result.GetFailure().GetCode() != agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION ||
					result.GetFailure().GetMessage() != "plugin runtime does not support native compaction") {
					t.Fatalf("compact rejection = %v", result)
				}
			}
			if got := session.Close(ctx, true); got != agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
				t.Fatalf("close = %v", got)
			}
		})
	}
}

func TestRejectsUnsupportedAPIVersion(t *testing.T) {
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, version := range []string{"", "2"} {
		t.Run("version="+version, func(t *testing.T) {
			t.Setenv("AGENTD_RUNTIME_TEST_VERSION", version)
			loaded, err := plugin.LoadFromBinary(t.Context(), bin, "")
			if loaded != nil {
				loaded.Close()
			}
			if loaded != nil || err == nil || !strings.Contains(err.Error(), "api_version mismatch") {
				t.Fatalf("expected api_version mismatch, got %v, %v", loaded, err)
			}
		})
	}
}
