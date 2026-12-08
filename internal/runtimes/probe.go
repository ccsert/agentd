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
