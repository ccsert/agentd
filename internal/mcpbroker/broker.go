package mcpbroker

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Broker exposes host-owned MCP tools to spawned agent runtimes over a
// loopback-only Streamable HTTP server protected by a per-session random
// Bearer token and strict Origin rejection.
type Broker struct {
	server   *mcp.Server
	httpSrv  *http.Server
	endpoint string
	token    string
}

// Start creates and starts an isolated loopback HTTP MCP server backed by the
// official modelcontextprotocol/go-sdk.
func Start(name, version string, register func(srv *mcp.Server)) (*Broker, error) {
	srv := mcp.NewServer(&mcp.Implementation{
		Name:    name,
		Version: version,
	}, nil)
	if register != nil {
		register(srv)
	}

	tokenBytes := make([]byte, 24)
	if _, err := rand.Read(tokenBytes); err != nil {
		return nil, fmt.Errorf("generate mcp bearer token: %w", err)
	}
	token := hex.EncodeToString(tokenBytes)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("listen loopback mcp broker: %w", err)
	}

	mcpHandler := mcp.NewStreamableHTTPHandler(func(_ *http.Request) *mcp.Server {
		return srv
	}, nil)

	secured := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Reject browser cross-origin DNS-rebinding attempts.
		if origin := r.Header.Get("Origin"); origin != "" && !strings.HasPrefix(origin, "http://127.0.0.1") && !strings.HasPrefix(origin, "http://localhost") {
			http.Error(w, "forbidden origin", http.StatusForbidden)
			return
		}
		auth := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		if subtle.ConstantTimeCompare([]byte(auth), []byte(token)) != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		mcpHandler.ServeHTTP(w, r)
	})

	httpSrv := &http.Server{
		Handler:           secured,
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		_ = httpSrv.Serve(ln)
	}()

	return &Broker{
		server:   srv,
		httpSrv:  httpSrv,
		endpoint: "http://" + ln.Addr().String(),
		token:    token,
	}, nil
}

func (b *Broker) Endpoint() string    { return b.endpoint }
func (b *Broker) BearerToken() string { return b.token }

func (b *Broker) Close(ctx context.Context) error {
	return b.httpSrv.Shutdown(ctx)
}
