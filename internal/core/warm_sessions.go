package core

import (
	"context"
	"crypto/sha256"
	"errors"
	"log/slog"
	"reflect"
	"sync"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

const (
	maxWarmIdleSeconds = 600
	warmCapacity       = 4
)

type warmKey struct {
	sessionID string
	origin    pb.RunOrigin
}

type warmPool struct {
	mu               sync.Mutex
	entries          map[warmKey]*warmSession
	closed, draining bool
	factory          spi.WarmMCPBridgeFactory
}

type warmSession struct {
	key         warmKey
	driver      spi.RuntimeDriver
	session     spi.WarmRuntimeSession
	host        *sessionHost
	skills      *spi.MaterializedSkills
	bridge      spi.WarmMCPBridge
	fingerprint [32]byte
	ttl         time.Duration
	parked      time.Time
	timer       *time.Timer
}

func (k *Kernel) WithWarmMCPBridge(factory spi.WarmMCPBridgeFactory) *Kernel {
	k.warm.factory = factory
	return k
}

// SetRemoteWarmDrain closes idle remote sessions and prevents further remote
// retention while the control plane has placed this machine in drain.
func (k *Kernel) SetRemoteWarmDrain(draining bool) {
	for _, entry := range k.detachWarmSessions(false, draining) {
		k.closeWarm(entry)
	}
}

func (k *Kernel) detachWarmSessions(shutdown, draining bool) []*warmSession {
	p := &k.warm
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = p.closed || shutdown
	p.draining = draining
	var retired []*warmSession
	for key, entry := range p.entries {
		if p.closed || (draining && key.origin == originRemote) {
			k.removeWarmLocked(entry)
			retired = append(retired, entry)
		}
	}
	return retired
}

func (p *warmPool) permits(key warmKey) bool {
	return !p.closed && (!p.draining || key.origin != originRemote)
}

func (k *Kernel) removeWarmLocked(entry *warmSession) {
	delete(k.warm.entries, entry.key)
	if entry.timer.Stop() {
		k.wg.Done()
	}
}

// putWarmLocked runs under the same gate as terminal persistence so that
// a successor starting after the terminal commits can find the parked session.
func (k *Kernel) putWarmLocked(entry *warmSession) []*warmSession {
	p := &k.warm
	if !p.permits(entry.key) {
		return []*warmSession{entry}
	}
	var retired []*warmSession
	if existing := p.entries[entry.key]; existing != nil {
		k.removeWarmLocked(existing)
		retired = append(retired, existing)
	}
	if len(p.entries) >= warmCapacity {
		var oldest *warmSession
		for _, candidate := range p.entries {
			if oldest == nil || candidate.parked.Before(oldest.parked) {
				oldest = candidate
			}
		}
		k.removeWarmLocked(oldest)
		retired = append(retired, oldest)
	}
	if p.entries == nil {
		p.entries = make(map[warmKey]*warmSession)
	}
	p.entries[entry.key] = entry
	entry.parked = time.Now()
	k.wg.Add(1)
	entry.timer = time.AfterFunc(entry.ttl, func() {
		defer k.wg.Done()
		p.mu.Lock()
		current := p.entries[entry.key] == entry
		if current {
			delete(p.entries, entry.key)
		}
		p.mu.Unlock()
		if current {
			k.closeWarm(entry)
		}
	})
	return retired
}

func (entry *warmSession) canPark() bool {
	entry.host.mu.Lock()
	defer entry.host.mu.Unlock()
	return !entry.host.secretLimitReached
}

func (k *Kernel) closeWarm(entry *warmSession) pb.CleanupState {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if entry.bridge != nil {
		entry.bridge.Revoke()
	}
	entry.host.mu.Lock()
	clear(entry.host.processSecrets)
	entry.host.retainSecrets = false
	entry.host.mu.Unlock()
	cleanup := entry.session.Close(ctx, true)
	if entry.bridge != nil {
		if err := entry.bridge.Close(ctx); err != nil {
			slog.Warn("warm MCP bridge cleanup failed")
		}
	}
	k.cleanupSkills(context.Background(), entry.skills)
	if cleanup != pb.CleanupState_CLEANUP_STATE_CONFIRMED {
		slog.Warn("warm runtime cleanup unconfirmed", "cleanup_state", cleanup.String())
	}
	return cleanup
}

func (k *Kernel) takeWarm(key warmKey, driver spi.RuntimeDriver, handle string, fingerprint [32]byte, eligible bool) *warmSession {
	p := &k.warm
	p.mu.Lock()
	entry := p.entries[key]
	if entry != nil {
		k.removeWarmLocked(entry)
	}
	permitted := p.permits(key)
	p.mu.Unlock()
	if entry == nil {
		return nil
	}
	if !eligible || !permitted || handle == "" || entry.session.NativeSessionHandle() != handle ||
		!reflect.ValueOf(driver).Comparable() || driver != entry.driver || entry.fingerprint != fingerprint ||
		time.Since(entry.parked) >= entry.ttl {
		k.closeWarm(entry)
		return nil
	}
	return entry
}

// Warm workspaces must outlive the Run without delaying workspace cleanup.
func warmEligible(spec *pb.RunSpec, driver spi.RuntimeDriver, req spi.OpenRequest) bool {
	warm, ok := driver.(spi.WarmRuntimeDriver)
	if !ok || !warm.SupportsWarmReuse() || !spec.GetCloseAfterTurn() || spec.GetWarmIdleSeconds() == 0 ||
		spec.GetForkSession() || spec.GetWorkspace().GetMode() != localDir || req.ResolvedWorkdir == "" || hasWorkspaceRestore(spec.GetWorkspace()) ||
		len(spec.GetRunCredentials()) != 0 || len(spec.GetWorkspace().GetEnvVars()) != 0 ||
		spec.GetModelProvider().GetApiKey() != "" || len(spec.GetModelProvider().GetHeaders()) != 0 {
		return false
	}
	for _, server := range spec.GetMcpServers() {
		if server.GetAllowEphemeralBearerToken() || !server.GetLocked() || server.GetTransport() != "http" || server.GetOptional() {
			return false
		}
	}
	return true
}

func warmFingerprint(spec *pb.RunSpec, req spi.OpenRequest) ([32]byte, error) {
	start := &pb.RunSpec{
		RuntimeId: spec.GetRuntimeId(), Model: spec.GetModel(), ReasoningEffort: spec.GetReasoningEffort(), ServiceTier: spec.GetServiceTier(),
		ApprovalMode: spec.GetApprovalMode(), UserQuestionsMode: spec.GetUserQuestionsMode(),
		UserConfigurationMode: spec.GetUserConfigurationMode(), SystemInstructions: spec.GetSystemInstructions(),
		ModelProvider: spec.GetModelProvider(), WorkspaceGroup: spec.GetWorkspaceGroup(),
		Workspace: &pb.WorkspaceSpec{Mode: spec.GetWorkspace().GetMode(), LocalPath: req.ResolvedWorkdir},
		Skills:    spec.GetSkills(),
	}
	for _, original := range spec.GetMcpServers() {
		server := proto.CloneOf(original)
		server.Endpoint, server.BearerToken = "", ""
		start.McpServers = append(start.McpServers, server)
	}
	enc := proto.MarshalOptions{Deterministic: true}
	data, err := enc.Marshal(start)
	if err != nil {
		return [32]byte{}, err
	}
	digest := sha256.New()
	digest.Write(data)
	for _, receipt := range req.Skills.Receipts() {
		data, err := enc.Marshal(receipt)
		if err != nil {
			return [32]byte{}, err
		}
		sum := sha256.Sum256(data)
		digest.Write(sum[:])
	}
	var result [32]byte
	copy(result[:], digest.Sum(nil))
	return result, nil
}

func (k *Kernel) openRuntime(ctx context.Context, driver spi.RuntimeDriver, req spi.OpenRequest, origin pb.RunOrigin, keepWorkspace bool) (spi.RuntimeSession, *warmSession, bool, error) {
	spec := req.Spec
	original := req
	key := warmKey{spec.GetSessionId(), origin}
	eligible := keepWorkspace && warmEligible(spec, driver, req) && (len(spec.GetMcpServers()) == 0 || k.warm.factory != nil)
	var fingerprint [32]byte
	if eligible {
		var err error
		fingerprint, err = warmFingerprint(spec, req)
		eligible = err == nil
	}
	if entry := k.takeWarm(key, driver, spec.GetNativeSessionHandle(), fingerprint, eligible); entry != nil {
		if entry.bridge == nil || entry.bridge.Activate(ctx, spec.GetMcpServers()) == nil {
			entry.host.useRedactor(req.Host.(*sessionHost).redactor)
			req.Host, req.Skills = entry.host, entry.skills
			bindBridge(&req, entry.bridge)
			entry.ttl = time.Duration(spec.GetWarmIdleSeconds()) * time.Second
			err := entry.session.ResumeWarm(ctx, req)
			if err == nil {
				return entry.session, entry, true, nil
			}
			k.closeWarm(entry)
			if !errors.Is(err, spi.ErrWarmUnavailable) {
				return nil, nil, false, err
			}
			req = original
		} else {
			k.closeWarm(entry)
		}
	}
	var bridge spi.WarmMCPBridge
	if eligible && len(spec.GetMcpServers()) != 0 {
		var err error
		bridge, err = k.warm.factory(ctx, spec.GetMcpServers())
		eligible = err == nil
		if eligible {
			bindBridge(&req, bridge)
		}
	}
	if eligible {
		host := req.Host.(*sessionHost)
		host.retainSecrets = true
		host.processSecrets = make(map[string]struct{})
	}
	sess, err := driver.OpenSession(ctx, req)
	warm, ok := sess.(spi.WarmRuntimeSession)
	if err != nil || !eligible || !ok {
		// The supplied bridge remains necessary for the active Run if a driver
		// returned a session that cannot be parked.
		if err == nil && bridge != nil {
			return sess, &warmSession{bridge: bridge}, false, nil
		}
		if bridge != nil {
			closeWarmBridge(bridge)
		}
		return sess, nil, false, err
	}
	return sess, &warmSession{key: key, driver: driver, session: warm, host: req.Host.(*sessionHost),
		skills: req.Skills, bridge: bridge, fingerprint: fingerprint, ttl: time.Duration(spec.GetWarmIdleSeconds()) * time.Second}, false, nil
}

func bindBridge(req *spi.OpenRequest, bridge spi.WarmMCPBridge) {
	if bridge == nil {
		return
	}
	req.Spec = proto.CloneOf(req.Spec)
	req.Spec.McpServers = bridge.Servers()
	for _, server := range req.Spec.GetMcpServers() {
		req.Host.RegisterSecret(server.GetBearerToken())
	}
}

func closeWarmBridge(bridge spi.WarmMCPBridge) {
	if bridge == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = bridge.Close(ctx)
}

func (k *Kernel) finishSessionRun(ctx context.Context, ar *activeRun, report *pb.CompleteRunRequest, seq uint64) (*pb.RecordEnvelope, error) {
	var retired []*warmSession
	if ar.parked {
		ar.workspaceLease.release()
		k.warm.mu.Lock()
		if k.warm.permits(ar.warm.key) && report.GetTerminalState() == pb.RunState_RUN_STATE_SUCCEEDED {
			report.CleanupState = pb.CleanupState_CLEANUP_STATE_DEFERRED
		} else {
			k.warm.mu.Unlock()
			report.CleanupState = k.closeWarm(ar.warm)
		}
	}
	// Leave interaction_policy_proto untouched on terminal upsert so committed
	// turn_model updates cannot be overwritten by the immutable startup record.
	terminalRecord := ar.record
	terminalRecord.InteractionPolicy = nil
	terminal, err := k.persistTerminal(ctx, terminalRecord, report, seq, ar.stopReason().fenced)
	k.mu.Lock()
	delete(k.activeRuns, ar.runID)
	k.mu.Unlock()
	if report.GetCleanupState() == pb.CleanupState_CLEANUP_STATE_DEFERRED {
		if terminal != nil && err == nil {
			retired = k.putWarmLocked(ar.warm)
		} else {
			retired = []*warmSession{ar.warm}
		}
		k.warm.mu.Unlock()
	}
	for _, entry := range retired {
		k.wg.Go(func() { k.closeWarm(entry) })
	}
	return terminal, err
}
