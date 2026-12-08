package core

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

const presignedStorageDriver = "presigned_http"

var errSnapshotLimit = fmt.Errorf("%w: snapshot exceeds byte limit", ErrInvalidSessionRequest)

func validSnapshotSHA(value string) bool {
	_, err := hex.DecodeString(value)
	return len(value) == sha256.Size*2 && err == nil
}

func registerTransferSecrets(r *Redactor, target *pb.ArtifactTransferTarget) {
	for _, value := range target.GetHeaders() {
		r.registerKnownSecret(value)
	}
	for _, raw := range []string{target.GetUploadUrl(), target.GetDownloadUrl(), target.GetLogicalUri()} {
		if raw == "" {
			continue
		}
		queryAndFragment := strings.IndexAny(raw, "?#")
		if queryAndFragment >= 0 {
			r.registerKnownSecret(raw[queryAndFragment+1:])
		}
		u, err := url.Parse(raw)
		if err != nil {
			continue
		}
		r.registerKnownSecret(u.RawQuery)
		r.registerKnownSecret(u.Fragment)
		for _, values := range u.Query() {
			for _, value := range values {
				r.registerKnownSecret(value)
				r.registerKnownSecret(url.QueryEscape(value))
			}
		}
		if u.User != nil {
			r.registerKnownSecret(u.User.String())
			r.registerKnownSecret(u.User.Username())
			password, _ := u.User.Password()
			r.registerKnownSecret(password)
		}
	}
}

func transferURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Opaque != "" || u.Hostname() == "" || u.User != nil || strings.ContainsAny(u.Hostname(), "% \\") {
		return nil, policyRejected("invalid artifact transfer URL")
	}
	if port := u.Port(); port != "" {
		n, err := strconv.Atoi(port)
		if err != nil || n < 1 || n > 65535 {
			return nil, policyRejected("invalid artifact transfer port")
		}
	}
	return u, nil
}

func sanitizedArtifactURI(raw string, r *Redactor) (string, error) {
	u, err := transferURL(raw)
	if err != nil || u.Scheme == "" {
		return "", policyRejected("invalid logical artifact URI")
	}
	u.RawQuery, u.Fragment, u.RawFragment, u.ForceQuery = "", "", "", false
	return scrub(r, u.String()), nil
}

func allowedTransferHost(u *url.URL, hosts []string) bool {
	port := u.Port()
	if port == "" {
		port = "443"
		if u.Scheme == "http" {
			port = "80"
		}
	}
	for _, host := range hosts {
		host = strings.TrimSpace(host)
		if strings.EqualFold(host, u.Hostname()) || strings.EqualFold(host, net.JoinHostPort(u.Hostname(), port)) {
			return true
		}
	}
	return false
}

func (k *Kernel) transferRequest(ctx context.Context, method, raw string, target *pb.ArtifactTransferTarget, guard *pb.PolicyGuardrails, r *Redactor, body io.Reader) (*http.Request, error) {
	registerTransferSecrets(r, target)
	u, err := transferURL(raw)
	if err != nil {
		return nil, err
	}
	host := strings.ToLower(u.Hostname())
	if u.Scheme != "https" && !(u.Scheme == "http" && (host == "localhost" || host == "127.0.0.1" || host == "::1")) {
		return nil, policyRejected("artifact transfer requires HTTPS or HTTP loopback")
	}
	profileHosts, policyHosts := k.storage.AllowedArtifactHosts, guard.GetAllowedArtifactHosts()
	if len(profileHosts) == 0 && len(policyHosts) == 0 ||
		len(profileHosts) > 0 && !allowedTransferHost(u, profileHosts) ||
		len(policyHosts) > 0 && !allowedTransferHost(u, policyHosts) {
		return nil, policyRejected("artifact transfer host is not allowed")
	}
	u.Fragment, u.RawFragment = "", ""
	req, err := http.NewRequestWithContext(ctx, method, u.String(), body)
	if err != nil {
		return nil, policyRejected("invalid artifact transfer request")
	}
	for header, value := range target.GetHeaders() {
		switch strings.ToLower(header) {
		case "host", "content-length", "transfer-encoding", "trailer", "connection", "upgrade", "proxy-authorization":
			return nil, policyRejected("artifact transfer header is disallowed")
		}
		req.Header.Set(header, value)
	}
	return req, nil
}

func sendArtifactRequest(req *http.Request) (*http.Response, error) {
	dialer := &net.Dialer{Timeout: 10 * time.Second}
	transport := &http.Transport{
		DisableCompression: true, DisableKeepAlives: true, TLSHandshakeTimeout: 10 * time.Second,
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			if req.URL.Scheme == "http" && strings.EqualFold(req.URL.Hostname(), "localhost") {
				_, port, err := net.SplitHostPort(addr)
				if err != nil {
					return nil, err
				}
				ipv4, err := dialer.DialContext(ctx, network, net.JoinHostPort("127.0.0.1", port))
				if err == nil {
					return ipv4, nil
				}
				return dialer.DialContext(ctx, network, net.JoinHostPort("::1", port))
			}
			return dialer.DialContext(ctx, network, addr)
		},
	}
	client := &http.Client{
		Transport: transport, Timeout: 10 * time.Minute,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	res, err := client.Do(req)
	if err != nil {
		if req.Context().Err() != nil {
			return nil, req.Context().Err()
		}
		// net/http errors can contain full presigned URLs and header values.
		return nil, errors.New("artifact HTTP transfer failed")
	}
	if res.StatusCode >= 300 && res.StatusCode < 400 {
		_ = res.Body.Close()
		return nil, policyRejected("artifact HTTP redirects are disallowed")
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		_ = res.Body.Close()
		return nil, fmt.Errorf("artifact HTTP transfer returned status %d", res.StatusCode)
	}
	return res, nil
}

func (k *Kernel) uploadSnapshot(ctx context.Context, snap stagedSnapshot, target *pb.ArtifactTransferTarget, guard *pb.PolicyGuardrails, r *Redactor) (string, error) {
	body := &uploadDigest{src: io.LimitReader(snap.file, snap.size), hash: sha256.New()}
	req, err := k.transferRequest(ctx, http.MethodPut, target.GetUploadUrl(), target, guard, r, body)
	if err != nil {
		return "", err
	}
	logical := target.GetLogicalUri()
	if logical == "" {
		logical = req.URL.String()
	}
	uri, err := sanitizedArtifactURI(logical, r)
	if err != nil {
		return "", err
	}
	req.ContentLength = snap.size
	res, err := sendArtifactRequest(req)
	if err != nil {
		return "", err
	}
	defer res.Body.Close()
	if body.digest() != snap.sha {
		return "", errors.New("uploaded snapshot SHA-256 mismatch")
	}
	return uri, nil
}

// HTTP/1 can return an early response while its request writer is still running.
type uploadDigest struct {
	mu   sync.Mutex
	src  io.Reader
	hash hash.Hash
}

func (u *uploadDigest) Read(p []byte) (int, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	n, err := u.src.Read(p)
	_, _ = u.hash.Write(p[:n])
	return n, err
}

func (u *uploadDigest) digest() string {
	u.mu.Lock()
	defer u.mu.Unlock()
	return hex.EncodeToString(u.hash.Sum(nil))
}

func (k *Kernel) downloadSnapshot(ctx context.Context, target *pb.ArtifactTransferTarget, guard *pb.PolicyGuardrails, r *Redactor) (stagedSnapshot, string, error) {
	req, err := k.transferRequest(ctx, http.MethodGet, target.GetDownloadUrl(), target, guard, r, nil)
	if err != nil {
		return stagedSnapshot{}, "", err
	}
	if !validSnapshotSHA(target.GetExpectedSha256()) {
		return stagedSnapshot{}, "", policyRejected("artifact download requires a valid expected SHA-256")
	}
	logical := target.GetLogicalUri()
	if logical == "" {
		logical = req.URL.String()
	}
	uri, err := sanitizedArtifactURI(logical, r)
	if err != nil {
		return stagedSnapshot{}, "", err
	}
	res, err := sendArtifactRequest(req)
	if err != nil {
		return stagedSnapshot{}, "", err
	}
	defer res.Body.Close()
	stage, err := k.stageSnapshotReader(ctx, res.Body, k.effectiveMaxSnapshotBytes(guard, target), target.GetExpectedSha256())
	if err != nil {
		return stage, "", scrubAgentOpenError(r, err)
	}
	return stage, uri, nil
}

type stagedSnapshot struct {
	file  *os.File
	size  int64
	sha   string
	close func()
}

func (k *Kernel) stageSnapshotReader(ctx context.Context, reader io.Reader, limit int64, expected string) (stagedSnapshot, error) {
	f, cleanup, err := k.stagingFile("snapshot-*")
	if err != nil {
		return stagedSnapshot{}, err
	}
	hash := sha256.New()
	n, err := io.Copy(io.MultiWriter(f, hash), io.LimitReader(snapshotReader(ctx, reader), limit+1))
	digest := fmt.Sprintf("%x", hash.Sum(nil))
	switch {
	case err != nil:
	case n > limit:
		err = errSnapshotLimit
	case !strings.EqualFold(digest, expected):
		err = fmt.Errorf("%w: snapshot SHA-256 mismatch", ErrWorkspacePrecondition)
	default:
		_, err = f.Seek(0, io.SeekStart)
	}
	if err != nil {
		cleanup()
		return stagedSnapshot{}, err
	}
	return stagedSnapshot{file: f, size: n, sha: digest, close: cleanup}, nil
}

// The context is captured in the reader function, never stored by the kernel.
type snapshotReadFunc func([]byte) (int, error)

func (f snapshotReadFunc) Read(p []byte) (int, error) { return f(p) }

func snapshotReader(ctx context.Context, reader io.Reader) io.Reader {
	return snapshotReadFunc(func(p []byte) (int, error) {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		return reader.Read(p)
	})
}
