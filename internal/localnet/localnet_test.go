package localnet_test

import (
	"encoding/base64"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/localnet"
)

func TestParseEndpoint(t *testing.T) {
	for _, tc := range []struct {
		raw, network, address, base, scheme string
	}{
		{"127.0.0.1:17420", "tcp", "127.0.0.1:17420", "http://127.0.0.1:17420", "http"},
		{":17420", "tcp", ":17420", "http://127.0.0.1:17420", "http"},
		{"[::1]:17420", "tcp", "[::1]:17420", "http://[::1]:17420", "http"},
		{"http://127.0.0.1:17420/", "tcp", "127.0.0.1:17420", "http://127.0.0.1:17420", "http"},
		{"https://localhost/base/", "tcp", "localhost", "https://localhost/base", "https"},
		{"unix:///tmp/agentd.sock", "unix", "/tmp/agentd.sock", "http://agentd.local", "unix"},
		{"unix:/tmp/agentd%20test.sock", "unix", "/tmp/agentd test.sock", "http://agentd.local", "unix"},
		{"npipe:////./pipe/agentd-default", "npipe", `\\.\pipe\agentd-default`, "http://agentd.local", "npipe"},
		{`npipe://\\.\pipe\agentd-default`, "npipe", `\\.\pipe\agentd-default`, "http://agentd.local", "npipe"},
		{`\\.\pipe\agentd-default`, "npipe", `\\.\pipe\agentd-default`, "http://agentd.local", "npipe"},
	} {
		t.Run(tc.raw, func(t *testing.T) {
			endpoint, err := localnet.ParseEndpoint(tc.raw)
			want := localnet.Endpoint{Network: tc.network, Address: tc.address, BaseURL: tc.base, Scheme: tc.scheme}
			if err != nil || endpoint != want {
				t.Errorf("ParseEndpoint(%q) = %+v, %v; want %+v", tc.raw, endpoint, err, want)
			}
		})
	}
	for _, raw := range []string{
		"", "http://", "ftp://localhost", "localhost:abc", "http://user@localhost", "https://localhost?",
		"http://localhost/#", "unix://", "unix:relative", "unix://user@host/path",
		"unix:///tmp/agentd.sock?foo", "unix:///tmp/agentd.sock#", "unix:///tmp/nul%00",
		"unix:///" + strings.Repeat("a", 110),
		"npipe://server/pipe/agentd", `\\remote\pipe\agentd`, `\\.\pipe\`,
		`\\.\pipe\..`, `\\.\pipe\one\two`, "npipe:////./pipe/bad\x00name",
	} {
		if _, err := localnet.ParseEndpoint(raw); err == nil {
			t.Errorf("ParseEndpoint(%q) accepted an invalid endpoint", raw)
		}
	}
}

func TestUnixListenerLifecycle(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires Unix sockets")
	}
	dir, err := os.MkdirTemp("/tmp", "ag-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	socket := filepath.Join(dir, "profile", "agentd.sock")
	raw := "unix://" + socket
	ln, endpoint, err := localnet.Listen(raw)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	if endpoint.Address != socket || endpoint.Network != "unix" {
		t.Fatalf("unexpected endpoint: %+v", endpoint)
	}
	for path, mode := range map[string]os.FileMode{socket: os.ModeSocket | 0o600, filepath.Dir(socket): os.ModeDir | 0o700} {
		info, err := os.Lstat(path)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode() != mode {
			t.Errorf("%s mode = %v, want %v", path, info.Mode(), mode)
		}
	}
	if second, _, err := localnet.Listen(raw); err == nil {
		_ = second.Close()
		t.Fatal("second listener unexpectedly bound an active socket")
	} else if !strings.Contains(err.Error(), "socket already in use") {
		t.Fatalf("active socket error = %v", err)
	}

	testHTTPRoundTrip(t, raw, ln)
	if _, err := os.Lstat(socket); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("socket after close: %v", err)
	}

	// Closing a UnixListener with unlink disabled simulates a crashed daemon.
	stale, err := net.ListenUnix("unix", &net.UnixAddr{Name: socket, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	stale.SetUnlinkOnClose(false)
	if err := stale.Close(); err != nil {
		t.Fatal(err)
	}
	rebound, _, err := localnet.Listen(raw)
	if err != nil {
		t.Fatalf("rebind stale socket: %v", err)
	}
	testHTTPRoundTrip(t, raw, rebound)

	if err := os.WriteFile(socket, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if unexpected, _, err := localnet.Listen(raw); err == nil {
		_ = unexpected.Close()
		t.Fatal("listen replaced a regular file")
	}
	if err := ln.Close(); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("second close: %v", err)
	}
	if b, err := os.ReadFile(socket); err != nil || string(b) != "keep" {
		t.Fatalf("file at socket path was changed: %q, %v", b, err)
	}
}

func testHTTPRoundTrip(t *testing.T, raw string, ln net.Listener) {
	t.Helper()
	idle := make(chan struct{}, 2)
	server := &http.Server{
		ConnState: func(_ net.Conn, state http.ConnState) {
			if state == http.StateIdle {
				idle <- struct{}{}
			}
		},
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.ProtoMajor != 1 || r.URL.Path != "/healthz" {
				t.Errorf("unexpected request: %s %s", r.Proto, r.URL.Path)
			}
			if err := r.Context().Err(); err != nil {
				t.Errorf("request context: %v", err)
			}
			_, _ = io.WriteString(w, "ok")
		}),
	}
	done := make(chan error, 1)
	go func() { done <- server.Serve(ln) }()
	t.Cleanup(func() { _ = ln.Close() })
	defer func() {
		_ = server.Close()
		_ = ln.Close()
		if err := <-done; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("serve exit: %v", err)
		}
	}()
	client, base, err := localnet.NewHTTPClient(raw)
	if err != nil {
		t.Fatal(err)
	}
	client.Timeout = 5 * time.Second
	defer client.CloseIdleConnections()
	for i := range 2 {
		ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{
			GotConn: func(info httptrace.GotConnInfo) {
				if i == 1 && !info.Reused {
					t.Error("second request did not reuse the connection")
				}
			},
		})
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/healthz", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil || resp.StatusCode != http.StatusOK || string(body) != "ok" {
			t.Fatalf("health = %s %q, %v", resp.Status, body, err)
		}
		// The server aborts its pending read before making the connection idle.
		select {
		case <-idle:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(5 * time.Second):
			t.Fatal("connection did not become idle")
		}
	}
}

func TestEnsureLocalToken(t *testing.T) {
	path := filepath.Join(t.TempDir(), "profile", "daemon.token")
	var wg sync.WaitGroup
	type result struct {
		token string
		err   error
	}
	results := make(chan result, 8)
	for range cap(results) {
		wg.Go(func() {
			token, err := localnet.EnsureLocalToken(path)
			results <- result{token: token, err: err}
		})
	}
	wg.Wait()
	close(results)
	token, err := localnet.ReadLocalToken(path)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := base64.RawURLEncoding.DecodeString(token)
	if len(decoded) != 32 || err != nil {
		t.Fatalf("invalid token encoding, decoded %d bytes: %v", len(decoded), err)
	}
	for got := range results {
		if got.err != nil || got.token != token {
			t.Fatalf("creation did not reuse the winning token: %v", got.err)
		}
	}
	other, err := localnet.EnsureLocalToken(filepath.Join(t.TempDir(), "other.token"))
	if err != nil || other == token {
		t.Fatalf("second profile token did not differ: %v", err)
	}
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil || len(entries) != 1 {
		t.Fatalf("temporary token files remain: %v, %v", entries, err)
	}
	if runtime.GOOS == "windows" {
		return // ReadLocalToken already verified the Windows ACL.
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("token mode = %v, want 0600", info.Mode())
	}
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := localnet.EnsureLocalToken(path); err == nil {
		t.Fatal("accepted a token readable by other users")
	}
	if err := os.Chmod(path, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("invalid"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := localnet.EnsureLocalToken(path); err == nil {
		t.Fatal("accepted an invalid token")
	}
}

func TestListenRejectsHTTPS(t *testing.T) {
	if ln, _, err := localnet.Listen("https://127.0.0.1:0"); err == nil {
		ln.Close()
		t.Fatal("HTTPS listener bound a plaintext server")
	}
}
