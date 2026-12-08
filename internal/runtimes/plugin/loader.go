package plugin

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"agentd.dev/agentd/internal/procgroup"
	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/hashicorp/go-hclog"
	goplugin "github.com/hashicorp/go-plugin"
	"github.com/hashicorp/go-plugin/runner"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const PluginKey = "agentd_driver"

// HandshakeConfig defines the magic cookie shared between agentd and polyglot
// gRPC driver plugins (Go, TypeScript/Node, Python, Rust).
var HandshakeConfig = goplugin.HandshakeConfig{
	ProtocolVersion:  1,
	MagicCookieKey:   "AGENTD_DRIVER_PLUGIN",
	MagicCookieValue: "agentd-v1-driver-spi",
}

// GRPCPlugin adapts agentd.v1.DriverPluginService onto hashicorp/go-plugin.
type GRPCPlugin struct {
	goplugin.NetRPCUnsupportedPlugin
	Impl agentdv1.DriverPluginServiceServer
}

func (p *GRPCPlugin) GRPCServer(_ *goplugin.GRPCBroker, s *grpc.Server) error {
	agentdv1.RegisterDriverPluginServiceServer(s, p.Impl)
	return nil
}

func (p *GRPCPlugin) GRPCClient(_ context.Context, _ *goplugin.GRPCBroker, c *grpc.ClientConn) (any, error) {
	return agentdv1.NewDriverPluginServiceClient(c), nil
}

// LoadedPlugin holds a running out-of-process gRPC plugin client and its drivers.
type LoadedPlugin struct {
	SHA256   string
	Manifest *agentdv1.GetPluginManifestResponse
	Path     string
	Client   *goplugin.Client
	RPC      agentdv1.DriverPluginServiceClient
	Drivers  []spi.RuntimeDriver
}

func (l *LoadedPlugin) Close() {
	if l.Client != nil {
		l.Client.Kill()
	}
}

func LoadFromBinary(ctx context.Context, binPath, expectedSHA256 string) (*LoadedPlugin, error) {
	return LoadFromBinaryWithEnv(ctx, binPath, expectedSHA256, nil)
}

// LoadFromBinaryWithEnv sets options on the child process only. A non-nil
// environment slice opts into isolation from inherited plugin options.
func LoadFromBinaryWithEnv(ctx context.Context, binPath, expectedSHA256 string, extraEnv []string) (*LoadedPlugin, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cmd := exec.Command(binPath)
	if cmd.Err != nil {
		return nil, cmd.Err
	}
	actual, err := fileSHA256(cmd.Path)
	if err != nil {
		return nil, fmt.Errorf("hash plugin %s: %w", binPath, err)
	}
	if expectedSHA256 != "" && !strings.EqualFold(actual, expectedSHA256) {
		return nil, fmt.Errorf("plugin %s sha256 mismatch: got %s want %s", binPath, actual, expectedSHA256)
	}
	cmd.Env = os.Environ()
	if extraEnv != nil {
		cmd.Env = slices.DeleteFunc(cmd.Env, func(entry string) bool {
			return strings.HasPrefix(strings.ToUpper(entry), "AGENTD_PLUGIN_OPT_")
		})
		cmd.Env = append(cmd.Env, extraEnv...)
	}

	startupTimeout := time.Minute
	if deadline, ok := ctx.Deadline(); ok {
		startupTimeout = min(startupTimeout, time.Until(deadline))
		if startupTimeout <= 0 {
			return nil, context.DeadlineExceeded
		}
	}
	var stopStartup func() bool
	defer func() {
		if stopStartup != nil {
			stopStartup()
		}
	}()
	clientConfig := &goplugin.ClientConfig{
		HandshakeConfig:  HandshakeConfig,
		Plugins:          map[string]goplugin.Plugin{PluginKey: &GRPCPlugin{}},
		AllowedProtocols: []goplugin.Protocol{goplugin.ProtocolGRPC},
		SkipHostEnv:      true,
		StartTimeout:     startupTimeout,
		Logger:           hclog.NewNullLogger(),
		// Bound graceful shutdown so a hung peer cannot block Kill.
		GRPCDialOptions: []grpc.DialOption{grpc.WithDefaultServiceConfig(`{"methodConfig":[{"name":[{"service":"plugin.GRPCController","method":"Shutdown"}],"timeout":"1s"}]}`)},
	}
	if socketTmp := procgroup.PluginSocketTempDir(); socketTmp != "" {
		clientConfig.UnixSocketConfig = &goplugin.UnixSocketConfig{TempDir: socketTmp}
	}
	if extraEnv == nil {
		// Keep the legacy client's process and reattach information available.
		checksum, err := hex.DecodeString(actual)
		if err != nil {
			return nil, fmt.Errorf("decode plugin sha256: %w", err)
		}
		clientConfig.Cmd = cmd
		clientConfig.SecureConfig = &goplugin.SecureConfig{Checksum: checksum, Hash: sha256.New()}
	} else {
		clientConfig.RunnerFunc = func(_ hclog.Logger, protocol *exec.Cmd, socketDir string) (runner.Runner, error) {
			cmd.Env = append(cmd.Env, protocol.Env...)
			cmd.Stdin = protocol.Stdin
			proc := &pluginProcess{cmd: cmd, socketDir: socketDir, digest: actual}
			stopStartup = context.AfterFunc(ctx, func() { _ = proc.Kill(ctx) })
			return proc, nil
		}
	}
	client := goplugin.NewClient(clientConfig)

	rpcClient, err := client.Client()
	if err != nil {
		client.Kill()
		return nil, fmt.Errorf("connect plugin %s: %w", binPath, err)
	}
	raw, err := rpcClient.Dispense(PluginKey)
	if err != nil {
		client.Kill()
		return nil, fmt.Errorf("dispense plugin %s: %w", binPath, err)
	}
	svc, ok := raw.(agentdv1.DriverPluginServiceClient)
	if !ok {
		client.Kill()
		return nil, fmt.Errorf("unexpected plugin client type from %s", binPath)
	}

	manifest, err := svc.GetPluginManifest(ctx, &agentdv1.GetPluginManifestRequest{})
	if err != nil {
		client.Kill()
		return nil, fmt.Errorf("query plugin manifest %s: %w", binPath, err)
	}
	if version := strings.TrimSpace(manifest.GetApiVersion()); version != "1" {
		client.Kill()
		return nil, fmt.Errorf("plugin %s api_version mismatch: got %q, want %q", binPath, version, "1")
	}

	loaded := &LoadedPlugin{Path: binPath, SHA256: actual, Manifest: manifest, Client: client, RPC: svc}
	for _, rid := range manifest.GetRuntimeIds() {
		driver := &remoteDriver{runtimeID: rid, rpc: svc, supportsCompact: manifest.GetSupportsCompact()}
		if manifest.GetSupportsSessionList() {
			loaded.Drivers = append(loaded.Drivers, &listingDriver{driver})
		} else {
			loaded.Drivers = append(loaded.Drivers, driver)
		}
	}
	return loaded, nil
}

func DiscoverAndLoad(ctx context.Context, pluginsDir string, allowlist map[string]string) ([]*LoadedPlugin, error) {
	entries, err := os.ReadDir(pluginsDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read plugins dir %s: %w", pluginsDir, err)
	}
	var loaded []*LoadedPlugin
	for _, e := range entries {
		if e.IsDir() || !strings.HasPrefix(e.Name(), "agentd-driver-") {
			continue
		}
		binPath := filepath.Join(pluginsDir, e.Name())
		expectedHash := ""
		if len(allowlist) > 0 {
			h, ok := allowlist[e.Name()]
			if !ok {
				continue
			}
			if h == "" {
				for _, p := range loaded {
					p.Close()
				}
				return nil, fmt.Errorf("plugin %s has an empty sha256 allowlist entry", binPath)
			}
			expectedHash = h
		}
		p, err := LoadFromBinary(ctx, binPath, expectedHash)
		if err != nil {
			for _, p := range loaded {
				p.Close()
			}
			return nil, err
		}
		loaded = append(loaded, p)
	}
	return loaded, nil
}

type remoteDriver struct {
	runtimeID       string
	supportsCompact bool
	rpc             agentdv1.DriverPluginServiceClient
}

func (r *remoteDriver) ID() string { return r.runtimeID }
func (r *remoteDriver) Family() agentdv1.ProtocolFamily {
	return agentdv1.ProtocolFamily_PROTOCOL_FAMILY_PLUGIN
}
func (r *remoteDriver) Source() string { return "plugin" }

func (r *remoteDriver) Probe(ctx context.Context, level agentdv1.ProbeLevel) (*agentdv1.RuntimeDescriptor, error) {
	resp, err := r.rpc.ProbePluginRuntime(ctx, &agentdv1.ProbePluginRuntimeRequest{
		Level:     level,
		RuntimeId: r.runtimeID,
	})
	if err != nil {
		return nil, err
	}
	return resp.GetRuntime(), nil
}

func (r *remoteDriver) OpenSession(ctx context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	resp, err := r.rpc.OpenPluginSession(ctx, &agentdv1.OpenPluginSessionRequest{
		Spec:            req.Spec,
		ResolvedWorkdir: req.ResolvedWorkdir,
	})
	if err != nil {
		return nil, err
	}
	sctx, cancel := context.WithCancel(context.Background())
	sess := &remoteSession{
		id:           resp.GetPluginSessionId(),
		streamID:     resp.GetStreamId(),
		runID:        req.Spec.GetRunId(),
		sessionID:    req.Spec.GetSessionId(),
		nativeHandle: resp.GetNativeSessionHandle(),
		caps:         resp.GetEffectiveCapabilities(),
		rpc:          r.rpc,
		events:       make(chan *agentdv1.RecordEnvelope, 64),
		cancel:       cancel,
	}
	sess.wg.Add(1)
	go sess.pump(sctx)
	if r.supportsCompact {
		return &compactingSession{sess}, nil
	}
	return sess, nil
}

type remoteSession struct {
	id           string
	streamID     string
	runID        string
	sessionID    string
	nativeHandle string
	caps         *agentdv1.RuntimeCapabilities
	rpc          agentdv1.DriverPluginServiceClient
	events       chan *agentdv1.RecordEnvelope
	cancel       context.CancelFunc
	wg           sync.WaitGroup
	closeOnce    sync.Once
	cleanup      agentdv1.CleanupState
}

func (s *remoteSession) StreamID() string            { return s.streamID }
func (s *remoteSession) NativeSessionHandle() string { return s.nativeHandle }
func (s *remoteSession) EffectiveCapabilities() *agentdv1.RuntimeCapabilities {
	return s.caps
}
func (s *remoteSession) Events() <-chan *agentdv1.RecordEnvelope { return s.events }

func (s *remoteSession) pump(ctx context.Context) {
	defer s.wg.Done()
	defer close(s.events)
	var lastSeq uint64
	var lastTurnID string
	var terminalSeen bool
	defer func() {
		if terminalSeen || ctx.Err() != nil {
			return
		}
		s.emit(ctx, &agentdv1.RecordEnvelope{
			StreamId: s.streamID, RunId: s.runID, SessionId: s.sessionID, NativeSessionId: s.nativeHandle,
			TurnId: lastTurnID, Seq: lastSeq + 1, ObservedAt: timestamppb.Now(),
			Payload: &agentdv1.RecordEnvelope_ControlEvent{ControlEvent: &agentdv1.ControlEvent{
				Kind:         agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL,
				RunState:     agentdv1.RunState_RUN_STATE_FAILED,
				CleanupState: agentdv1.CleanupState_CLEANUP_STATE_UNKNOWN,
				Failure: &agentdv1.FailureDetail{
					Code: agentdv1.FailureCode_FAILURE_CODE_PROCESS_CRASHED, Message: "plugin record stream ended without a run terminal record",
				},
			}},
		})
	}()
	stream, err := s.rpc.StreamPluginRecords(ctx, &agentdv1.StreamPluginRecordsRequest{
		PluginSessionId: s.id,
		AfterSeq:        0,
	})
	if err != nil {
		return
	}
	for {
		msg, err := stream.Recv()
		if err != nil {
			return
		}
		if rec := msg.GetRecord(); rec != nil {
			lastSeq, lastTurnID = rec.GetSeq(), rec.GetTurnId()
			terminalSeen = terminalSeen || rec.GetControlEvent().GetKind() == agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL
			if !s.emit(ctx, rec) {
				return
			}
		}
	}
}

func (s *remoteSession) emit(ctx context.Context, rec *agentdv1.RecordEnvelope) bool {
	select {
	case s.events <- rec:
		return true
	case <-ctx.Done():
		return false
	}
}

func (s *remoteSession) Deliver(ctx context.Context, commandID string, sender *agentdv1.ActorRef, cmd *agentdv1.DeliverInputCommand) (*agentdv1.CommandResult, error) {
	resp, err := s.rpc.DeliverPluginInput(ctx, &agentdv1.DeliverPluginInputRequest{
		PluginSessionId: s.id,
		CommandId:       commandID,
		Sender:          sender,
		Input:           cmd,
	})
	if err != nil {
		return nil, err
	}
	return resp.GetResult(), nil
}

func (s *remoteSession) Abort(ctx context.Context, reason string) error {
	resp, err := s.rpc.AbortPluginSession(ctx, &agentdv1.AbortPluginSessionRequest{
		PluginSessionId: s.id,
		Reason:          reason,
	})
	return controlResult(err, resp.GetAccepted(), resp.GetFailure())
}

func (s *remoteSession) Withdraw(ctx context.Context, inputID string) error {
	resp, err := s.rpc.WithdrawPluginInput(ctx, &agentdv1.WithdrawPluginInputRequest{
		PluginSessionId: s.id,
		InputId:         inputID,
	})
	return controlResult(err, resp.GetAccepted(), resp.GetFailure())
}

func (s *remoteSession) AnswerInteraction(ctx context.Context, cmd *agentdv1.AnswerInteractionCommand) error {
	resp, err := s.rpc.AnswerPluginInteraction(ctx, &agentdv1.AnswerPluginInteractionRequest{
		PluginSessionId: s.id,
		Answer:          cmd,
	})
	return controlResult(err, resp.GetAccepted(), resp.GetFailure())
}

func controlResult(err error, accepted bool, failure *agentdv1.FailureDetail) error {
	if err != nil || accepted {
		return err
	}
	message := failure.GetMessage()
	if message == "" {
		message = "plugin rejected the command"
	}
	result := status.New(codes.FailedPrecondition, message)
	if failure != nil {
		withDetails, err := result.WithDetails(failure)
		if err == nil {
			result = withDetails
		}
	}
	return result.Err()
}

func (s *remoteSession) Close(ctx context.Context, force bool) agentdv1.CleanupState {
	s.closeOnce.Do(func() {
		s.cancel()
		resp, err := s.rpc.ClosePluginSession(ctx, &agentdv1.ClosePluginSessionRequest{
			PluginSessionId: s.id,
			Force:           force,
		})
		s.wg.Wait()
		s.cleanup = agentdv1.CleanupState_CLEANUP_STATE_UNKNOWN
		if err == nil {
			s.cleanup = resp.GetCleanupState()
		}
	})
	return s.cleanup
}

func fileSHA256(path string) (string, error) {
	return procgroup.ExecutableSHA256(path)
}

type listingDriver struct{ *remoteDriver }

func (r *listingDriver) ListSessions(ctx context.Context, workdir string, limit int, cursor string) ([]*agentdv1.RuntimeSessionInfo, string, error) {
	resp, err := r.rpc.ListPluginSessions(ctx, &agentdv1.ListPluginSessionsRequest{
		RuntimeId: r.runtimeID, Workdir: workdir, Limit: int32(limit), Cursor: cursor,
	})
	if err != nil {
		return nil, "", err
	}
	return resp.GetSessions(), resp.GetNextCursor(), nil
}

type compactingSession struct{ *remoteSession }

func (s *compactingSession) Compact(ctx context.Context, commandID, instructions string) (*agentdv1.CommandResult, error) {
	resp, err := s.rpc.CompactPluginSession(ctx, &agentdv1.CompactPluginSessionRequest{
		PluginSessionId: s.id, CommandId: commandID, Instructions: instructions,
	})
	if status.Code(err) == codes.Unimplemented {
		return &agentdv1.CommandResult{
			DeliveryStatus: agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED,
			Failure: &agentdv1.FailureDetail{
				Code:    agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION,
				Message: "plugin runtime does not support native compaction",
			},
		}, nil
	}
	if err != nil {
		return nil, err
	}
	return resp.GetResult(), nil
}
