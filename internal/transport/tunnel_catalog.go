package transport

import (
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

func freshCatalog(d *pb.RuntimeDescriptor) bool {
	state := d.GetModelCatalogState()
	return len(d.GetModels()) > 0 && d.GetModelCatalogIssue() == pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_UNSPECIFIED &&
		(state == pb.ModelCatalogState_MODEL_CATALOG_STATE_AVAILABLE || state == pb.ModelCatalogState_MODEL_CATALOG_STATE_UNSPECIFIED)
}

func sameProbeIdentity(prev, next *pb.RuntimeDescriptor) bool {
	return prev.GetInstalled() && next.GetInstalled() &&
		prev.GetRuntimeId() == next.GetRuntimeId() &&
		prev.GetExecutablePath() == next.GetExecutablePath() &&
		prev.GetVersion() == next.GetVersion() &&
		prev.GetSource() == next.GetSource() &&
		prev.GetProtocolFamily() == next.GetProtocolFamily() &&
		(next.GetAccountLabel() == "" || prev.GetAccountLabel() == next.GetAccountLabel())
}

// A brief loss of account evidence must not discard a fresh catalog, and a
// catalog error must not roll back a fresh account observation.
func (c *runtimeProbeCache) mergeRuntimeLocked(prev, next *pb.RuntimeDescriptor) *pb.RuntimeDescriptor {
	const (
		signedIn  = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED
		signedOut = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNAUTHENTICATED
		unknown   = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN
		failed    = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED
	)
	id := next.GetRuntimeId()
	if !sameProbeIdentity(prev, next) {
		delete(c.consecutiveFailures, id)
		delete(c.consecutiveEmptyMod, id)
		return next
	}
	old, current := prev.GetAuthState(), next.GetAuthState()
	uncertain := current == failed || current == unknown
	if uncertain && (old == signedIn || old == signedOut) {
		c.consecutiveFailures[id]++
		if c.consecutiveFailures[id] < probeFailureDebounceThreshold {
			next = proto.CloneOf(next)
			next.AuthState, next.Authenticated, next.AccountLabel = old, prev.Authenticated, prev.AccountLabel
		}
	} else {
		delete(c.consecutiveFailures, id)
	}
	if c.desired != pb.ProbeLevel_PROBE_LEVEL_MODELS ||
		old == signedOut || current == signedOut ||
		(old != next.GetAuthState() && !uncertain) ||
		(prev.AccountLabel != next.AccountLabel && !uncertain) ||
		(next.DefaultModel != "" && next.DefaultModel != prev.DefaultModel) ||
		!freshCatalog(prev) || len(next.Models) != 0 || !catalogUnavailable(next) {
		delete(c.consecutiveEmptyMod, id)
		return next
	}
	c.consecutiveEmptyMod[id]++
	if c.consecutiveEmptyMod[id] >= probeFailureDebounceThreshold {
		return next
	}
	kept := proto.CloneOf(next)
	kept.Models = cloneModels(prev.Models)
	kept.ModelCatalogState = pb.ModelCatalogState_MODEL_CATALOG_STATE_STALE
	if kept.ModelCatalogIssue == pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_UNSPECIFIED {
		kept.ModelCatalogIssue = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_NOT_REPORTED
	}
	if kept.DefaultModel == "" {
		kept.DefaultModel = prev.DefaultModel
	}
	return kept
}

func catalogUnavailable(d *pb.RuntimeDescriptor) bool {
	switch d.GetModelCatalogState() {
	case pb.ModelCatalogState_MODEL_CATALOG_STATE_FAILED,
		pb.ModelCatalogState_MODEL_CATALOG_STATE_UNKNOWN,
		pb.ModelCatalogState_MODEL_CATALOG_STATE_UNSPECIFIED:
		return true
	default:
		return false
	}
}
