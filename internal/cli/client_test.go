package cli

import (
	"net/http"
	"net/http/httptest"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
)

type captureTransport func(*http.Request) (*http.Response, error)

func (transport captureTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return transport(req)
}

func TestRemoteExplicitEndpointOmitsImplicitTokens(t *testing.T) {
	const target = "http://remote.example:17420"
	t.Setenv("AGENTD_LOCAL_TOKEN", "local-fixture")
	t.Setenv("AGENTD_RUN_TOKEN", "run-fixture")
	t.Setenv("AGENTD_ENDPOINT", target)
	for _, explicit := range []string{"", "explicit-fixture"} {
		flags := globalFlags{addr: target, token: explicit}
		seen := false
		client, err := flags.daemonClientFor(func(addr string) (*http.Client, string, error) {
			return &http.Client{Transport: captureTransport(func(req *http.Request) (*http.Response, error) {
				seen = true
				want := ""
				if explicit != "" {
					want = "Bearer " + explicit
				}
				if req.URL.Host != "remote.example:17420" || req.Header.Get("Authorization") != want {
					t.Error("unexpected destination or authorization header")
				}
				response := httptest.NewRecorder()
				response.Header().Set("Content-Type", "application/proto")
				response.WriteHeader(http.StatusOK)
				return response.Result(), nil
			})}, addr, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := client.GetStatus(t.Context(), connect.NewRequest(&pb.GetStatusRequest{})); err != nil || !seen {
			t.Fatalf("remote request seen=%t, error=%v", seen, err)
		}
	}
}
