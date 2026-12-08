// Package localnet adapts local endpoints to net.Listener and HTTP.
package localnet

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"path"
	"runtime"
	"strings"
	"time"
	"unicode/utf16"
)

const (
	localBaseURL    = "http://agentd.local"
	namedPipePrefix = `\\.\pipe\`
)

// Endpoint contains the dial/listen address and the HTTP origin for an endpoint.
type Endpoint struct {
	Network string
	Address string
	BaseURL string
	Scheme  string
}

func ParseEndpoint(raw string) (Endpoint, error) {
	raw = strings.TrimSpace(raw)
	switch {
	case raw == "" || strings.ContainsAny(raw, "?#\x00\r\n"):
		return Endpoint{}, errors.New("invalid daemon endpoint")
	case strings.HasPrefix(raw, "unix:"):
		u, err := url.Parse(raw)
		// sun_path includes the terminating NUL. Darwin has 104 bytes, Linux 108.
		maxPath := 103
		if runtime.GOOS == "linux" {
			maxPath = 107
		}
		if err != nil || u.Opaque != "" || u.Host != "" || u.User != nil ||
			!path.IsAbs(u.Path) || strings.ContainsRune(u.Path, 0) {
			return Endpoint{}, errors.New("unix endpoint requires an absolute socket path")
		}
		if len(u.Path) > maxPath {
			return Endpoint{}, fmt.Errorf("unix socket path exceeds %d bytes", maxPath)
		}
		return Endpoint{Network: "unix", Address: u.Path, BaseURL: localBaseURL, Scheme: "unix"}, nil
	case strings.HasPrefix(raw, "npipe:") || strings.HasPrefix(raw, `\\`):
		pipe, hasScheme := strings.CutPrefix(raw, "npipe://")
		if hasScheme {
			pipe = strings.ReplaceAll(pipe, "/", `\`)
		}
		name, ok := strings.CutPrefix(pipe, namedPipePrefix)
		if !ok || name == "" || strings.Contains(name, "..") || strings.ContainsAny(name, `\/`) ||
			len(utf16.Encode([]rune(pipe))) > 256 {
			return Endpoint{}, errors.New("npipe endpoint requires a local pipe name")
		}
		return Endpoint{Network: "npipe", Address: pipe, BaseURL: localBaseURL, Scheme: "npipe"}, nil
	}

	if !strings.Contains(raw, "://") {
		raw = "http://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" ||
		u.User != nil || (u.Hostname() == "" && !strings.HasPrefix(u.Host, ":")) {
		return Endpoint{}, errors.New("daemon endpoint must be an HTTP(S) base URL or host:port")
	}
	addr := u.Host
	if strings.HasPrefix(addr, ":") {
		u.Host = "127.0.0.1" + addr
	}
	return Endpoint{Network: "tcp", Address: addr, BaseURL: strings.TrimRight(u.String(), "/"), Scheme: u.Scheme}, nil
}

// IsLocal reports whether an endpoint can receive implicit profile credentials.
func (ep Endpoint) IsLocal() bool {
	if ep.Network == "unix" || ep.Network == "npipe" {
		return true
	}
	u, err := url.Parse(ep.BaseURL)
	if err != nil {
		return false
	}
	host := u.Hostname()
	ip, _ := netip.ParseAddr(host)
	return ip.Unmap().IsLoopback() || strings.EqualFold(host, "localhost")
}

// Listen binds the address without changing the HTTP protocol used by the caller.
func Listen(addr string) (net.Listener, Endpoint, error) {
	ep, err := ParseEndpoint(addr)
	if err != nil {
		return nil, Endpoint{}, err
	}
	if ep.Scheme == "https" {
		return nil, Endpoint{}, errors.New("daemon listener does not support HTTPS")
	}
	var ln net.Listener
	switch ep.Network {
	case "unix":
		ln, err = listenUnix(ep.Address)
	case "npipe":
		ln, err = listenNamedPipe(ep.Address)
	default:
		ln, err = net.Listen("tcp", ep.Address)
	}
	return ln, ep, err
}

// NewHTTPClient uses HTTP/1.1 for local sockets and pipes, including for
// Connect server streaming. TCP endpoints also negotiate HTTP/2 over TLS.
func NewHTTPClient(rawAddr string) (*http.Client, string, error) {
	ep, err := ParseEndpoint(rawAddr)
	if err != nil {
		return nil, "", err
	}
	dialer := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}
	tr := &http.Transport{
		DialContext:         dialer.DialContext,
		ForceAttemptHTTP2:   ep.Network == "tcp",
		IdleConnTimeout:     90 * time.Second,
		TLSHandshakeTimeout: 10 * time.Second,
	}
	switch ep.Network {
	case "unix":
		tr.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
			return dialUnix(ctx, ep.Address)
		}
	case "npipe":
		tr.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
			return dialNamedPipe(ctx, ep.Address)
		}
	}
	return &http.Client{Transport: tr}, ep.BaseURL, nil
}
