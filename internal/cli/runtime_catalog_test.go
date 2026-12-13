package cli

import (
	"encoding/json"
	"strings"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestDiagnosticAuthAndCatalogAreIndependent(t *testing.T) {
	rt := &pb.RuntimeDescriptor{Installed: true, Authenticated: true, AuthState: pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED,
		ModelCatalogState: pb.ModelCatalogState_MODEL_CATALOG_STATE_PARTIAL, ModelCatalogIssue: pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_TIMEOUT}
	if got := runtimeCatalogLabel(rt); got != "partial (timeout)" {
		t.Fatal(got)
	}
	data, err := json.Marshal(rt)
	if err != nil || !strings.Contains(string(data), `"model_catalog_state":4`) || !strings.Contains(string(data), `"model_catalog_issue":2`) {
		t.Fatalf("runtime json %s: %v", data, err)
	}
	for _, state := range []pb.RuntimeAuthState{pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN, pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED,
		pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED, pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNAUTHENTICATED, pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED} {
		check := doctorCheck{Status: doctorOK, Runtime: &doctorRuntime{Installed: true, AuthState: runtimeAuthLabel(state)}}
		check.describeReadiness(pb.ProbeLevel_PROBE_LEVEL_ACCOUNT, state)
		b := check.Runtime.Authenticated
		signedIn := state == pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED
		known := signedIn || state == pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNAUTHENTICATED
		if known != (b != nil) || b != nil && *b != signedIn || signedIn != (check.Status == doctorOK) {
			t.Fatalf("doctor projected %v to %v", state, check)
		}
	}
}
