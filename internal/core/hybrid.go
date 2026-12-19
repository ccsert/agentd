package core

import (
	"context"
	"errors"
	"sync"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

type HybridPolicy struct {
	Profile                 string
	LocalSyncMode           agentdv1.LocalSyncMode
	RemoteDispatchMode      string
	MaxConcurrentRuns       int
	MaxRemoteConcurrentRuns int
}

type PolicyError struct {
	Code    agentdv1.FailureCode
	Message string
	Err     error
}

func (e *PolicyError) Error() string { return e.Message }
func (e *PolicyError) Unwrap() error { return e.Err }

var ErrMaxConcurrentRuns = errors.New("maximum concurrent runs reached")

func policyRejected(message string) *PolicyError {
	return &PolicyError{Code: agentdv1.FailureCode_FAILURE_CODE_POLICY_REJECTED, Message: message}
}

func concurrencyRejected(message string) *PolicyError {
	return &PolicyError{
		Code:    agentdv1.FailureCode_FAILURE_CODE_POLICY_REJECTED,
		Message: message,
		Err:     ErrMaxConcurrentRuns,
	}
}

type hybridConfiguration struct {
	mu     sync.RWMutex
	policy HybridPolicy
	bundle *agentdv1.CapabilityBundle // Immutable once installed.
}

func (k *Kernel) SetHybridPolicy(policy HybridPolicy) {
	k.hybrid.mu.Lock()
	defer k.hybrid.mu.Unlock()
	if k.hybrid.policy.Profile != policy.Profile {
		k.hybrid.bundle = nil
	}
	k.hybrid.policy = policy
}

func (k *Kernel) hybridSnapshot() (HybridPolicy, *agentdv1.CapabilityBundle) {
	k.hybrid.mu.RLock()
	defer k.hybrid.mu.RUnlock()
	return k.hybrid.policy, k.hybrid.bundle
}

func (k *Kernel) LoadCachedCapabilityBundle(ctx context.Context) error {
	k.hybrid.mu.Lock()
	defer k.hybrid.mu.Unlock()
	profile := k.hybrid.policy.Profile
	if profile == "" {
		return nil
	}
	bundle, found, err := k.store.GetCapabilityBundle(ctx, profile)
	if err == nil && found {
		if err := validateMCPDefaults(bundle.GetMcpServers()); err != nil {
			return err
		}
		k.hybrid.bundle = proto.CloneOf(bundle)
	}
	return err
}

func (k *Kernel) ApplyCapabilityBundle(ctx context.Context, bundle *agentdv1.CapabilityBundle) error {
	if bundle == nil {
		return errors.New("capability bundle is required")
	}
	bundle = proto.CloneOf(bundle)
	if err := validateMCPDefaults(bundle.GetMcpServers()); err != nil {
		return err
	}
	cached := capabilityBundleForCache(bundle)
	k.hybrid.mu.Lock()
	guard := bundle.GetPolicy()
	_, ceiling := syncBounds(k.hybrid.policy, guard)
	retryLocalStreams := bundle.GetBundleVersion() != "" &&
		bundle.GetBundleVersion() != k.hybrid.bundle.GetBundleVersion() &&
		guard.GetAllowSharedLocalCollaboration() && ceiling == syncFull
	err := k.store.UpsertCapabilityBundle(ctx, k.hybrid.policy.Profile, cached, retryLocalStreams)
	if err == nil {
		k.hybrid.bundle = bundle
	}
	k.hybrid.mu.Unlock()
	if err == nil && k.bus != nil {
		k.bus.Publish(ctx, spi.Event{
			Kind: spi.EventCapabilityBundleUpdated, CapabilityBundleVersion: bundle.GetBundleVersion(),
		})
	}
	return err
}

// RejectLocalUpload records only denials issued under the still-current bundle.
func (k *Kernel) RejectLocalUpload(ctx context.Context, streamID, bundleVersion string) (bool, error) {
	k.hybrid.mu.RLock()
	defer k.hybrid.mu.RUnlock()
	if k.hybrid.bundle.GetBundleVersion() != bundleVersion {
		return false, nil
	}
	return k.store.RejectLocalEventStream(ctx, streamID, spi.LocalUploadRejectPermissionDenied)
}

func (k *Kernel) CapabilityBundleVersion() string {
	_, bundle := k.hybridSnapshot()
	return bundle.GetBundleVersion()
}

func (k *Kernel) ActiveCapabilityBundle() *agentdv1.CapabilityBundle {
	_, bundle := k.hybridSnapshot()
	return k.redactCapabilityBundle(bundle)
}

func (k *Kernel) GetEffectiveCapabilities() *agentdv1.GetEffectiveCapabilitiesResponse {
	policy, bundle := k.hybridSnapshot()
	_, ceiling := syncBounds(policy, bundle.GetPolicy())
	return &agentdv1.GetEffectiveCapabilitiesResponse{
		ActiveBundle:            k.redactCapabilityBundle(bundle),
		EffectiveLocalSyncMode:  ceiling,
		RemoteDispatchMode:      policy.remoteDispatchMode(),
		MaxRemoteConcurrentRuns: int32(policy.MaxRemoteConcurrentRuns),
	}
}

func (p HybridPolicy) remoteDispatchMode() string {
	if p.RemoteDispatchMode == "" {
		return "allow_all"
	}
	return p.RemoteDispatchMode
}

func (k *Kernel) MaxConcurrentRuns() int {
	policy, _ := k.hybridSnapshot()
	return policy.MaxConcurrentRuns
}

// SetMaxConcurrentRuns serializes publication with slot reservations.
// Never cancel a resident run to satisfy a lowered limit.
func (k *Kernel) SetMaxConcurrentRuns(limit int) {
	if limit <= 0 {
		return
	}
	k.admission.Lock()
	defer k.admission.Unlock()
	k.hybrid.mu.Lock()
	k.hybrid.policy.MaxConcurrentRuns = limit
	k.hybrid.mu.Unlock()
}

func (k *Kernel) occupiedSlotsLocked() int {
	occupied := len(k.openingRuns)
	for _, ar := range k.activeRuns {
		if ar.occupiesSlot() {
			occupied++
		}
	}
	return occupied
}

func (k *Kernel) reserveRun(ctx context.Context, runID string, origin agentdv1.RunOrigin) error {
	k.admission.Lock()
	defer k.admission.Unlock()
	if k.stopping {
		return ErrKernelStopping
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// An earlier snapshot may predate a live settings change.
	policy, _ := k.hybridSnapshot()
	k.mu.Lock()
	defer k.mu.Unlock()
	if policy.MaxConcurrentRuns > 0 && k.occupiedSlotsLocked() >= policy.MaxConcurrentRuns {
		return concurrencyRejected("maximum concurrent runs reached")
	}
	if origin == originRemote && policy.MaxRemoteConcurrentRuns > 0 {
		count := 0
		for _, ar := range k.activeRuns {
			if ar.origin == originRemote {
				count++
			}
		}
		for _, opening := range k.openingRuns {
			if opening == originRemote {
				count++
			}
		}
		if count >= policy.MaxRemoteConcurrentRuns {
			return concurrencyRejected("maximum concurrent remote runs reached")
		}
	}
	k.openingRuns[runID] = origin
	return nil
}

// reserveDelivery atomically reserves a turn slot for ar under the same
// admission lock as StartRun. Runs that already hold an execution slot may
// queue or steer without consuming an extra slot. Waking an idle local run
// enforces MaxConcurrentRuns and returns a PolicyError without persisting a
// failure receipt so callers can retry the same command_id once capacity frees.
func (k *Kernel) reserveDelivery(ctx context.Context, ar *activeRun, requireIdle bool) (*agentdv1.CommandResult, error) {
	k.admission.Lock()
	defer k.admission.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	policy, _ := k.hybridSnapshot()
	k.mu.Lock()
	defer k.mu.Unlock()

	wasOccupied := ar.occupiesSlot()
	if !wasOccupied {
		if k.stopping {
			return nil, ErrKernelStopping
		}
		if policy.MaxConcurrentRuns > 0 && k.occupiedSlotsLocked() >= policy.MaxConcurrentRuns {
			return nil, concurrencyRejected("maximum concurrent runs reached")
		}
	}

	ar.stopMu.Lock()
	defer ar.stopMu.Unlock()
	select {
	case <-ar.stop:
		return inactiveCommand()
	default:
	}
	if requireIdle && (ar.turn == turnOpening || ar.turn == turnGenerating || ar.pendingTurns > 0 || ar.delivering) {
		return rejectModelInput(agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY, agentdv1.FailureCode_FAILURE_CODE_INTERNAL, "session is not idle"), nil
	}
	ar.delivering = true
	ar.pendingTurns++
	return nil, nil
}
