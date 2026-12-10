package mcpbroker

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"golang.org/x/net/netutil"
)

// Broker exposes host-owned MCP tools to spawned agent runtimes over a
// loopback-only Streamable HTTP server protected by a per-session random
// Bearer token and strict Origin rejection.
type Broker struct {
	server   *mcp.Server
	httpSrv  *http.Server
	endpoint string
	token    string
	done     chan struct{}
	cancel   context.CancelFunc
}

// Start creates and starts an isolated loopback HTTP MCP server backed by the
// official modelcontextprotocol/go-sdk.
func Start(name, version string, register func(srv *mcp.Server)) (*Broker, error) {
	return startBroker(name, version, register, 60*time.Second)
}

func startBroker(name, version string, register func(*mcp.Server), sessionTimeout time.Duration) (*Broker, error) {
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

	ln = netutil.LimitListener(ln, 32)
	mcpHandler := mcp.NewStreamableHTTPHandler(func(_ *http.Request) *mcp.Server {
		return srv
	}, &mcp.StreamableHTTPOptions{SessionTimeout: sessionTimeout})
	var newSession sync.Mutex

	secured := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Reject browser cross-origin DNS-rebinding attempts.
		if origin := r.Header.Get("Origin"); origin != "" && !loopbackOrigin(origin) {
			http.Error(w, "forbidden origin", http.StatusForbidden)
			return
		}
		auth, bearer := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !bearer || subtle.ConstantTimeCompare([]byte(auth), []byte(token)) != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		const maxBody = 1 << 20
		if r.ContentLength > maxBody {
			http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, maxBody)
		if r.Method == http.MethodPost && r.Header.Get("Mcp-Session-Id") == "" {
			newSession.Lock()
			defer newSession.Unlock()
			count := 0
			for range srv.Sessions() {
				count++
			}
			if count >= 32 {
				http.Error(w, "session limit reached", http.StatusServiceUnavailable)
				return
			}
		}
		mcpHandler.ServeHTTP(w, r)
	})

	serveCtx, cancel := context.WithCancel(context.Background())
	httpSrv := &http.Server{
		BaseContext:       func(net.Listener) context.Context { return serveCtx },
		Handler:           secured,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = httpSrv.Serve(ln)
	}()

	return &Broker{
		server:   srv,
		httpSrv:  httpSrv,
		endpoint: "http://" + ln.Addr().String(),
		token:    token,
		done:     done,
		cancel:   cancel,
	}, nil
}

func (b *Broker) Endpoint() string    { return b.endpoint }
func (b *Broker) BearerToken() string { return b.token }

func (b *Broker) Close(ctx context.Context) error {
	// End persistent MCP event streams before waiting for HTTP shutdown.
	b.cancel()
	err := b.httpSrv.Shutdown(ctx)
	if err != nil {
		err = errors.Join(err, b.httpSrv.Close())
	}
	<-b.done
	for session := range b.server.Sessions() {
		err = errors.Join(err, session.Close())
	}
	return err
}

func loopbackOrigin(origin string) bool {
	u, err := url.Parse(origin)
	return err == nil && u.Scheme == "http" && u.User == nil && u.Path == "" &&
		u.RawQuery == "" && u.Fragment == "" &&
		(u.Hostname() == "localhost" || u.Hostname() == "127.0.0.1")
}
