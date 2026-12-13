package runtimes

import pb "agentd.dev/agentd/sdk/go/agentd/v1"

// SetProbeAuthentication projects a successful account probe onto both auth fields.
func SetProbeAuthentication(desc *pb.RuntimeDescriptor, authenticated bool) {
	desc.Authenticated = authenticated
	desc.AuthState = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNAUTHENTICATED
	if authenticated {
		desc.AuthState = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED
	}
	desc.ProbeError = ""
}

// SetProbeDefaultModel marks the known default on matching catalog entries.
func SetProbeDefaultModel(desc *pb.RuntimeDescriptor, id string) {
	desc.DefaultModel = id
	for _, model := range desc.Models {
		model.IsDefault = id != "" && model.GetId() == id
	}
}

// SetCatalog records model discovery independently of account readiness.
func SetCatalog(desc *pb.RuntimeDescriptor, state pb.ModelCatalogState, issue pb.ModelCatalogIssue) {
	desc.ModelCatalogState = state
	desc.ModelCatalogIssue = issue
}
