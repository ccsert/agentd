// Package local connects desktop hosts to an authenticated agentd profile
// socket. Only an explicit executable and dedicated profile enable launching.
package local

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/localnet"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"github.com/cenkalti/backoff/v4"
)

type Options struct {
	Profile string
	// Executable is an absolute path. Leave empty for attach-only mode.
	Executable string
}

type Host struct {
	Client agentdv1connect.DaemonServiceClient
	Status *pb.GetStatusResponse
	child  *child
	http   *http.Client
}

func (h *Host) Owned() bool { return h.child != nil }

// Close never signals a borrowed daemon. A shutdown timeout is retryable.
func (h *Host) Close(ctx context.Context) error {
	defer h.http.CloseIdleConnections()
	if h.child == nil {
		return nil
	}
	return h.child.stop(ctx)
}

// EnsureLocal attaches first. It never rewrites configuration, changes the
// permissions of an existing daemon, or starts a replacement on auth failure.
func EnsureLocal(ctx context.Context, opts Options) (*Host, error) {
	if opts.Profile == "" {
		opts.Profile = "default"
	}
	if !filepath.IsLocal(opts.Profile) || opts.Profile == "." || strings.ContainsAny(opts.Profile, "/\\") || strings.TrimSpace(opts.Profile) != opts.Profile {
		return nil, errors.New("invalid local profile name")
	}
	cfg, err := config.Load(opts.Profile, "")
	if err != nil {
		return nil, err
	}
	if cfg.Profile != opts.Profile {
		return nil, errors.New("local profile mismatch")
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	h, err := attach(ctx, cfg)
	if err == nil || opts.Executable == "" || !unavailable(err) {
		return h, err
	}
	defaults, err := config.DefaultConfig(opts.Profile)
	if err != nil {
		return nil, err
	}
	if strings.EqualFold(opts.Profile, "default") || cfg.DataDir != defaults.DataDir || cfg.TrustTier != "personal" || !filepath.IsAbs(opts.Executable) {
		return nil, errors.New("launch requires an absolute executable and a dedicated personal profile with its own data directory")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	p, err := launch(opts)
	if err != nil {
		return nil, err
	}
	h, err = backoff.RetryWithData(func() (*Host, error) {
		host, err := attach(ctx, cfg)
		if err == nil {
			return host, nil
		}
		select {
		case <-p.done:
			return nil, backoff.Permanent(p.startError())
		default:
		}
		if !unavailable(err) {
			return nil, backoff.Permanent(err)
		}
		return nil, err
	}, backoff.WithContext(backoff.NewConstantBackOff(75*time.Millisecond), ctx))
	if err != nil {
		p.abandon()
		return nil, fmt.Errorf("start local agentd: %w", err)
	}
	if h.Status.GetProcessId() != int64(p.cmd.Process.Pid) {
		// Another host won the lock. Only reap our own contender.
		p.abandon()
		return h, nil
	}
	if !h.Status.GetWorkspaceGrantsEnabled() {
		p.abandon()
		h.http.CloseIdleConnections()
		return nil, errors.New("launched daemon did not enable workspace grants")
	}
	h.child = p
	return h, nil
}

func unavailable(err error) bool {
	return errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ECONNREFUSED)
}

type authenticatedClient struct {
	client *http.Client
	token  string
}

func (c authenticatedClient) Do(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	clone.Header.Set("Authorization", "Bearer "+c.token)
	return c.client.Do(clone)
}

func attach(ctx context.Context, cfg config.Config) (*Host, error) {
	token, err := localnet.ReadLocalToken(cfg.LocalTokenPath())
	if err != nil {
		return nil, err
	}
	hc, base, err := localnet.NewHTTPClient(cfg.DefaultLocalSocketAddr())
	if err != nil {
		return nil, err
	}
	hc.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	client := agentdv1connect.NewDaemonServiceClient(authenticatedClient{hc, token}, base)
	probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	res, err := client.GetStatus(probeCtx, connect.NewRequest(&pb.GetStatusRequest{SkipRuntimeProbe: true}))
	if err != nil {
		hc.CloseIdleConnections()
		return nil, err
	}
	if res.Msg.GetMachine().GetProfileName() != cfg.Profile || !res.Msg.GetLocalAuthEnabled() {
		hc.CloseIdleConnections()
		return nil, errors.New("daemon profile or authentication mismatch")
	}
	return &Host{Client: client, Status: res.Msg, http: hc}, nil
}

// Grant authorizes a user-confirmed directory and returns the exact revoke key.
func (h *Host) Grant(ctx context.Context, path string, persistent bool) (*pb.WorkspaceGrant, error) {
	res, err := h.Client.GrantWorkspaceAccess(ctx, connect.NewRequest(&pb.GrantWorkspaceAccessRequest{Path: path, Persistent: persistent}))
	if err != nil {
		return nil, err
	}
	return res.Msg.GetGrant(), nil
}

// Probes delivers partial results immediately. Select LOCAL first and pass
// only selected runtime IDs for MODELS. Returning an error stops the stream.
func (h *Host) Probes(ctx context.Context, req *pb.StreamRuntimeProbesRequest, emit func(*pb.StreamRuntimeProbesResponse) error) error {
	if req == nil || emit == nil {
		return errors.New("probe request and receiver are required")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := h.Client.StreamRuntimeProbes(ctx, connect.NewRequest(req))
	if err != nil {
		return err
	}
	defer stream.Close()
	for stream.Receive() {
		if err := emit(stream.Msg()); err != nil {
			return err
		}
	}
	return stream.Err()
}
