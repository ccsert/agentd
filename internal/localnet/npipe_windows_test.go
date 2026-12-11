//go:build windows

package localnet_test

import (
	"context"
	"crypto/rand"
	"errors"
	"net"
	"net/http"
	"os"
	"testing"
	"time"

	"agentd.dev/agentd/internal/localnet"
)

func TestNamedPipeHTTPRoundTrip(t *testing.T) {
	raw := "npipe:////./pipe/agentd-test-" + rand.Text()
	ln, _, err := localnet.Listen(raw)
	if err != nil {
		t.Fatal(err)
	}
	if second, _, err := localnet.Listen(raw); err == nil {
		_ = second.Close()
		_ = ln.Close()
		t.Fatal("second listener unexpectedly bound an active named pipe")
	}
	testHTTPRoundTrip(t, raw, ln)

	ln, _, err = localnet.Listen(raw)
	if err != nil {
		t.Fatalf("rebind named pipe: %v", err)
	}
	_ = ln.Close()
}

func TestNamedPipeDeadlinesAndAcceptCancellation(t *testing.T) {
	raw := "npipe:////./pipe/agentd-test-" + rand.Text()
	ln, _, err := localnet.Listen(raw)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	client, _, err := localnet.NewHTTPClient(raw)
	if err != nil {
		t.Fatal(err)
	}
	dial := client.Transport.(*http.Transport).DialContext
	peer, err := dial(t.Context(), "", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	// No Accept has run yet, so the listener has only one instance.
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if unexpected, err := dial(ctx, "", ""); !errors.Is(err, context.DeadlineExceeded) {
		if unexpected != nil {
			_ = unexpected.Close()
		}
		t.Fatalf("busy pipe dial = %v", err)
	}
	conn, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := conn.SetReadDeadline(time.Now().Add(50 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	var b [1]byte
	_, err = conn.Read(b[:])
	timeout, ok := err.(net.Error)
	if !errors.Is(err, os.ErrDeadlineExceeded) || !ok || !timeout.Timeout() {
		t.Fatalf("read after deadline = %T %v, want a net.Error timeout", err, err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := peer.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	if n, err := conn.Read(b[:]); err != nil || n != 1 || b[0] != 'x' {
		t.Fatalf("read after resetting deadline = %d bytes, %v", n, err)
	}

	done := make(chan error, 1)
	go func() {
		accepted, err := ln.Accept()
		if accepted != nil {
			_ = accepted.Close()
		}
		done <- err
	}()
	closed := make(chan error, 1)
	go func() { closed <- ln.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("listener close blocked")
	}
	select {
	case err := <-done:
		if !errors.Is(err, net.ErrClosed) {
			t.Fatalf("accept after close = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("accept remained blocked after close")
	}
}
