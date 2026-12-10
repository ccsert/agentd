package core

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

const (
	visibilityOff         = pb.AgentVisibility_AGENT_VISIBILITY_OFF
	visibilityRead        = pb.AgentVisibility_AGENT_VISIBILITY_SIBLINGS_READONLY
	visibilityCollaborate = pb.AgentVisibility_AGENT_VISIBILITY_SIBLINGS_COLLABORATE
)

type ScopedRunPrincipal struct {
	RunID          string
	WorkspaceGroup string
	Visibility     pb.AgentVisibility
	revoked        <-chan struct{}
}

type scopedRunToken struct {
	principal ScopedRunPrincipal
	revoked   chan struct{}
}

func applyVisibilityPolicy(spec *pb.RunSpec, guard *pb.PolicyGuardrails) error {
	visibility := spec.GetAgentVisibility()
	if visibility == 0 {
		visibility = visibilityOff
	}
	ceiling := guard.GetMaxAgentVisibility()
	if visibility < visibilityOff || visibility > visibilityCollaborate || ceiling < 0 || ceiling > visibilityCollaborate {
		return policyRejected("invalid agent visibility")
	}
	if visibility > visibilityOff && strings.TrimSpace(spec.GetWorkspaceGroup()) == "" {
		return policyRejected("workspace_group is required when agent_visibility is enabled")
	}
	if ceiling != 0 && visibility > ceiling {
		return policyRejected("agent visibility exceeds policy")
	}
	spec.AgentVisibility = visibility
	return nil
}

func (k *Kernel) WithAgentBroker(factory spi.AgentBrokerFactory) *Kernel {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.agentBroker = factory
	return k
}

func (k *Kernel) WithLocalEndpoint(endpoint string) *Kernel {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.localEndpoint = endpoint
	return k
}

func (k *Kernel) WithLocalAuthEnabled(enabled bool) *Kernel {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.localAuthEnabled = enabled
	return k
}

func (k *Kernel) ValidateScopedToken(token string) (ScopedRunPrincipal, bool) {
	scope := k.lookupScopedToken(token)
	return scope.principal, scope.revoked != nil
}

// ScopedRequestContext cancels a request as soon as its token is revoked.
func (k *Kernel) ScopedRequestContext(ctx context.Context, token string) (context.Context, context.CancelFunc, bool) {
	scope := k.lookupScopedToken(token)
	if scope.revoked == nil {
		return ctx, func() {}, false
	}
	ctx, cancel := context.WithCancel(ctx)
	go func() {
		select {
		case <-scope.revoked:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel, true
}

func (k *Kernel) lookupScopedToken(token string) scopedRunToken {
	if len(token) != 64 {
		return scopedRunToken{}
	}
	k.mu.RLock()
	defer k.mu.RUnlock()
	var matched scopedRunToken
	for candidate, scope := range k.scopedTokens {
		if subtle.ConstantTimeCompare([]byte(candidate), []byte(token)) == 1 {
			matched = scope
		}
	}
	return matched
}

func (k *Kernel) checkLocalScopeAuth(spec *pb.RunSpec) error {
	k.mu.RLock()
	defer k.mu.RUnlock()
	if spec.GetAgentVisibility() >= visibilityRead && k.localEndpoint != "" && !k.localAuthEnabled {
		return policyRejected("agent_visibility requires local_auth when a daemon endpoint is configured")
	}
	return nil
}

func (k *Kernel) openAgentScope(ctx context.Context, spec *pb.RunSpec, r *Redactor) (token string, broker spi.AgentBrokerSession, err error) {
	if spec.GetAgentVisibility() < visibilityRead {
		return "", nil, nil
	}
	var key [32]byte
	if _, err := rand.Read(key[:]); err != nil {
		return "", nil, err
	}
	token = hex.EncodeToString(key[:])
	scope := ScopedRunPrincipal{RunID: spec.GetRunId(), WorkspaceGroup: spec.GetWorkspaceGroup(), Visibility: spec.GetAgentVisibility()}
	k.mu.Lock()
	if k.localEndpoint != "" && !k.localAuthEnabled {
		k.mu.Unlock()
		return "", nil, policyRejected("agent_visibility requires local_auth when a daemon endpoint is configured")
	}
	if k.scopedTokens == nil {
		k.scopedTokens = make(map[string]scopedRunToken)
	}
	revoked := make(chan struct{})
	scope.revoked = revoked
	k.scopedTokens[token] = scopedRunToken{principal: scope, revoked: revoked}
	factory, endpoint := k.agentBroker, k.localEndpoint
	k.mu.Unlock()

	r.RegisterSecret(token)
	if spec.RunCredentials == nil {
		spec.RunCredentials = make(map[string]string)
	}
	spec.RunCredentials[spi.ScopedRunIDEnv] = scope.RunID
	spec.RunCredentials[spi.ScopedWorkspaceGroupEnv] = scope.WorkspaceGroup
	spec.RunCredentials[spi.ScopedRunTokenEnv] = token
	if endpoint != "" {
		spec.RunCredentials[spi.ScopedEndpointEnv] = endpoint
	}
	if factory != nil {
		broker, err = factory.Open(ctx, scope.RunID, scope.WorkspaceGroup, scope.Visibility, k)
		if err == nil && broker != nil {
			if server := broker.MCPServer(); server != nil {
				r.RegisterSecret(server.GetBearerToken())
				config := proto.CloneOf(server)
				config.Optional = true
				caps := k.probeOptionalMCP(ctx, spec.GetRuntimeId(), []*pb.McpServerSpec{config})
				if caps == nil || config.GetTransport() != "http" || caps.GetSupportsMcpHttp() {
					spec.McpServers = append(spec.McpServers, config)
				}
			}
		}
	}
	return token, broker, err
}

func (k *Kernel) revokeAgentScope(token string) {
	if token != "" {
		k.mu.Lock()
		if scope, ok := k.scopedTokens[token]; ok {
			close(scope.revoked)
			delete(k.scopedTokens, token)
		}
		k.mu.Unlock()
	}
}

func (k *Kernel) closeAgentScope(token string, broker spi.AgentBrokerSession) {
	k.revokeAgentScope(token)
	if broker != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = broker.Close(ctx)
	}
}

var _ spi.AgentContextProvider = (*Kernel)(nil)

func (k *Kernel) requesterScope(ctx context.Context, runID string) (ScopedRunPrincipal, error) {
	k.mu.RLock()
	ar := k.activeRuns[runID]
	var scoped scopedRunToken
	if ar != nil {
		scoped = k.scopedTokens[ar.scopeToken]
	}
	k.mu.RUnlock()
	if scoped.revoked == nil {
		return ScopedRunPrincipal{}, policyRejected("requester run is not active")
	}
	meta, found, err := k.store.GetRunHybridMeta(ctx, runID)
	if err != nil {
		return ScopedRunPrincipal{}, err
	}
	if !found || meta.WorkspaceGroup == "" || meta.AgentVisibility < visibilityRead || meta.AgentVisibility > visibilityCollaborate {
		return ScopedRunPrincipal{}, policyRejected("sibling visibility is disabled")
	}
	return scoped.principal, nil
}

// ScopedTarget resolves a run and its stream together so a scoped caller cannot
// substitute a stream ID from another group.
func (k *Kernel) ScopedTarget(ctx context.Context, principal ScopedRunPrincipal, target string) (*pb.RunSummary, error) {
	lock := k.runLock(target)
	lock.Lock()
	defer lock.Unlock()
	return k.scopedTarget(ctx, principal, target)
}

func (k *Kernel) scopedTarget(ctx context.Context, principal ScopedRunPrincipal, target string) (*pb.RunSummary, error) {
	if target == "" || principal.WorkspaceGroup == "" || principal.Visibility < visibilityRead || principal.Visibility > visibilityCollaborate {
		return nil, policyRejected("run is outside the workspace group")
	}
	current, err := k.requesterScope(ctx, principal.RunID)
	if err != nil {
		return nil, err
	}
	if current != principal {
		return nil, policyRejected("requester scope changed")
	}
	run, err := k.GetRunSummary(ctx, target)
	if err != nil {
		return nil, err
	}
	if run.GetWorkspaceGroup() != principal.WorkspaceGroup {
		return nil, policyRejected("run is outside the workspace group")
	}
	return run, nil
}

// ScopedStream validates persisted stream ownership as well as the run group.
func (k *Kernel) ScopedStream(ctx context.Context, principal ScopedRunPrincipal, runID, streamID string) (string, error) {
	if runID == "" && streamID == "" {
		return "", policyRejected("a scoped stream requires a run or stream ID")
	}
	if runID == "" {
		var err error
		runID, err = k.store.GetStreamRunID(ctx, streamID)
		if err != nil {
			return "", err
		}
	}
	lock := k.runLock(runID)
	lock.Lock()
	defer lock.Unlock()
	run, err := k.scopedTarget(ctx, principal, runID)
	if err != nil {
		return "", err
	}
	if streamID == "" {
		streamID = run.GetStreamId()
	}
	owner, err := k.store.GetStreamRunID(ctx, streamID)
	if err != nil {
		return "", err
	}
	if owner != runID || streamID != run.GetStreamId() {
		return "", policyRejected("stream is outside the caller's scope")
	}
	return streamID, nil
}

func (k *Kernel) SelfContext(ctx context.Context, runID string) (*pb.RunSummary, error) {
	principal, err := k.requesterScope(ctx, runID)
	if err != nil {
		return nil, err
	}
	run, err := k.ScopedTarget(ctx, principal, runID)
	if err != nil {
		return nil, err
	}
	r := k.workspaceRedactor(runID)
	scrubHookMessage(r, run.ProtoReflect())
	run.RunId, run.WorkspaceGroup = principal.RunID, principal.WorkspaceGroup
	return run, nil
}

func (k *Kernel) ListSiblings(ctx context.Context, runID string, limit int) (*pb.ListSiblingRunsResponse, error) {
	principal, err := k.requesterScope(ctx, runID)
	if err != nil {
		return nil, err
	}
	return k.ListSiblingRuns(ctx, &pb.ListSiblingRunsRequest{RunId: runID, WorkspaceGroup: principal.WorkspaceGroup, Limit: int32(boundedSiblingLimit(limit))})
}

func (k *Kernel) SiblingDiff(ctx context.Context, requesterRunID, targetRunID string, includePatch bool, maxPatchBytes int) (*pb.GetRunDiffResponse, error) {
	principal, err := k.requesterScope(ctx, requesterRunID)
	if err != nil {
		return nil, err
	}
	return k.ScopedRunDiff(ctx, principal, &pb.GetRunDiffRequest{RunId: targetRunID, IncludePatch: includePatch, MaxPatchBytes: int32(min(maxPatchBytes, maxDiffPatchBytes))})
}

func (k *Kernel) ReadSiblingTail(ctx context.Context, requesterRunID, targetRunID string, limit int) ([]*pb.RecordEnvelope, error) {
	principal, err := k.requesterScope(ctx, requesterRunID)
	if err != nil {
		return nil, err
	}
	streamID, err := k.ScopedStream(ctx, principal, targetRunID, "")
	if err != nil {
		return nil, err
	}
	count := uint64(boundedSiblingLimit(limit))
	seq, _, err := k.store.GetStreamCursor(ctx, streamID)
	if err != nil {
		return nil, err
	}
	records, err := k.store.ListRecordsAfter(ctx, streamID, seq-min(seq, count), int64(count))
	if err != nil {
		return nil, err
	}
	r := k.workspaceRedactor(targetRunID)
	for i, record := range records {
		if record.GetRunId() != targetRunID {
			return nil, policyRejected("record is outside the caller's scope")
		}
		records[i] = proto.CloneOf(record)
		_ = r.Process(ctx, records[i])
	}
	return records, nil
}

func (k *Kernel) MessageSibling(ctx context.Context, requesterRunID, targetRunID, commandID, content string) (*pb.CommandResult, error) {
	principal, err := k.requesterScope(ctx, requesterRunID)
	if err != nil {
		return nil, err
	}
	return k.DeliverScopedInput(ctx, principal, targetRunID, commandID, &pb.DeliverInputCommand{
		InputId: commandID, Content: content, Mode: pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN,
	})
}

func (k *Kernel) DeliverScopedInput(ctx context.Context, principal ScopedRunPrincipal, target, commandID string, input *pb.DeliverInputCommand) (*pb.CommandResult, error) {
	if principal.Visibility != visibilityCollaborate {
		return nil, policyRejected("sibling collaboration is disabled")
	}
	lock := k.runLock(target)
	lock.Lock()
	defer lock.Unlock()
	run, err := k.scopedTarget(ctx, principal, target)
	if err != nil {
		return nil, err
	}
	if run.GetCollaborationMode() != shared {
		return nil, policyRejected("target run does not allow shared collaboration")
	}

	// Scope receipt keys to the caller to prevent replaying an operator's command.
	if commandID != "" {
		commandID = fmt.Sprintf("agent:%d:%s:%s", len(principal.RunID), principal.RunID, commandID)
	}
	sender := &pb.ActorRef{ActorId: principal.RunID, DisplayName: principal.RunID, Kind: "agent"}
	if input != nil {
		input = proto.CloneOf(input)
		r := k.workspaceRedactor(principal.RunID)
		scrubHookMessage(r, input.ProtoReflect())
	}
	return k.DeliverInput(ctx, target, commandID, sender, input)
}

func scrubAgentOpenError(r *Redactor, err error) error {
	if message, changed := r.Scrub(err.Error()); changed {
		var startup *spi.StartupError
		if errors.As(err, &startup) {
			return &spi.StartupError{Code: startup.Code, Message: strings.TrimPrefix(message, startup.Code.String()+": ")}
		}
		return errors.New(message)
	}
	return err
}

func runtimeOpenError(redactor *Redactor, err error) error {
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	if errors.Is(err, exec.ErrNotFound) {
		return &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_RUNTIME_NOT_INSTALLED,
			Message: "runtime executable was not found"}
	}
	return scrubAgentOpenError(redactor, err)
}
