package transport

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/version"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"github.com/cenkalti/backoff/v4"
	"golang.org/x/sync/errgroup"
)

var errReRegister = errors.New("control plane requested registration")

const (
	syncInterval = 200 * time.Millisecond
	rpcTimeout   = 10 * time.Second
)

type TunnelClient struct {
	cfg        config.Config
	machineID  string
	token      string
	kernel     *core.Kernel
	store      spi.Store
	unary      agentdv1connect.ControlPlaneServiceClient
	attach     agentdv1connect.ControlPlaneServiceClient
	logger     *slog.Logger
	bus        spi.EventBus
	connected  atomic.Bool
	syncEvents *tunnelSyncEvents

	runtimeProbes *runtimeProbeCache
	runLocks      tunnelRunLocks
	leases        sync.Map // run ID -> *agentdv1.LeaseRef
}

type registration struct {
	client     agentdv1connect.ControlPlaneServiceClient
	machineID  string
	heartbeat  time.Duration
	leaseTTL   time.Duration
	pollOnly   bool
	syncBundle bool
	draining   atomic.Bool
	capRefresh chan struct{}
	claims     *claimPool
}

func NewTunnelClient(cfg config.Config, machineID, token string, kernel *core.Kernel, store spi.Store, logger *slog.Logger, custom ...*http.Client) *TunnelClient {
	unaryHTTP, attachHTTP := controlPlaneHTTP(false), controlPlaneHTTP(true)
	if len(custom) > 0 && custom[0] != nil {
		unaryHTTP, attachHTTP = custom[0], custom[0]
	}
	if cfg.HeartbeatOnly {
		// Follow neither cross-host nor same-host redirects with a machine
		// credential scoped to the enrolled endpoint.
		noRedirect := func(c *http.Client) *http.Client {
			clone := *c
			clone.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
			return &clone
		}
		unaryHTTP, attachHTTP = noRedirect(unaryHTTP), noRedirect(attachHTTP)
	}
	opts := connect.WithInterceptors(bearerAuthInterceptor(token))
	if logger == nil {
		logger = slog.Default()
	}
	return &TunnelClient{
		cfg: cfg, machineID: machineID, token: token, kernel: kernel, store: store, logger: logger,
		unary:         agentdv1connect.NewControlPlaneServiceClient(statusHTTPClient{unaryHTTP}, cfg.ControlPlaneEndpoint, opts),
		attach:        agentdv1connect.NewControlPlaneServiceClient(statusHTTPClient{attachHTTP}, cfg.ControlPlaneEndpoint, opts),
		runtimeProbes: newRuntimeProbeCache(cfg, kernel.Runtimes()),
	}
}

func controlPlaneHTTP(attach bool) *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Protocols = &http.Protocols{}
	transport.Protocols.SetHTTP1(!attach)
	transport.Protocols.SetHTTP2(attach)
	// Cleartext HTTP/2 uses prior knowledge. Go selects HTTP/1.1 on cleartext
	// when both protocols are enabled, so Attach uses its own transport.
	transport.Protocols.SetUnencryptedHTTP2(attach)
	return &http.Client{Transport: transport}
}

type statusKey struct{}

type statusHTTPClient struct{ *http.Client }

func (c statusHTTPClient) Do(req *http.Request) (*http.Response, error) {
	resp, err := c.Client.Do(req)
	if resp != nil {
		if status, ok := req.Context().Value(statusKey{}).(*atomic.Int32); ok {
			status.Store(int32(resp.StatusCode))
		}
	}
	return resp, err
}

func (t *TunnelClient) RunLoop(ctx context.Context) error {
	if t.cfg.HeartbeatOnly && t.token == "" {
		return errors.New("heartbeat_only requires a machine credential: reconnect this profile")
	}
	group, ctx := errgroup.WithContext(ctx)
	if !t.cfg.HeartbeatOnly {
		group.Go(func() error { return runPeriodic(ctx, syncInterval, t.expireLeases) })
	}
	group.Go(func() error { return t.connectLoop(ctx) })
	err := group.Wait()
	t.runtimeProbes.wg.Wait()
	return err
}

func (t *TunnelClient) connectLoop(ctx context.Context) error {
	reconnect := tunnelBackoff(time.Second, 30*time.Second)
	probe := tunnelBackoff(5*time.Second, time.Minute)
	var nextProbe time.Time
	for ctx.Err() == nil {
		reg, err := t.register(ctx)
		if err == nil {
			registeredAt := time.Now()
			pollUntil := time.Time{}
			if !reg.pollOnly {
				if !time.Now().Before(nextProbe) {
					attached, attachErr := t.serveAttach(ctx, reg)
					if ctx.Err() != nil {
						return ctx.Err()
					}
					if errors.Is(attachErr, errReRegister) {
						continue
					}
					if attached {
						probe.Reset()
						reconnect.Reset()
					}
					nextProbe = time.Now().Add(probe.NextBackOff())
					t.logger.Info("Attach unavailable, using polling", "err", attachErr, "next_probe", nextProbe)
				}
				pollUntil = nextProbe
			}
			err = t.servePolling(ctx, reg, pollUntil)
			if time.Since(registeredAt) >= 2*reg.heartbeat {
				reconnect.Reset()
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err == nil || errors.Is(err, errReRegister) {
			continue
		}
		delay := reconnect.NextBackOff()
		t.logger.Warn("control-plane connection interrupted", "err", err, "retry_in", delay)
		if err := waitFor(ctx, delay, nil); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (t *TunnelClient) register(ctx context.Context) (*registration, error) {
	runtimes, err := t.kernel.Runtimes().ProbeAll(ctx, agentdv1.ProbeLevel_PROBE_LEVEL_LOCAL, nil)
	if err != nil {
		return nil, err
	}
	runtimes = t.kernel.EnrichSandboxRuntimes(ctx, t.registrationInventory(ctx, runtimes))
	host, _ := os.Hostname()
	trust := agentdv1.TrustTier_TRUST_TIER_PERSONAL
	if t.cfg.TrustTier == "shared_isolated" {
		trust = agentdv1.TrustTier_TRUST_TIER_SHARED_ISOLATED
	}
	machine := &agentdv1.MachineDescriptor{
		HeartbeatOnly: t.cfg.HeartbeatOnly,
		MachineId:     t.machineID, ProfileName: t.cfg.Profile, Hostname: host, Os: runtime.GOOS, Arch: runtime.GOARCH,
		AgentdVersion: version.Version, TrustTier: trust, Labels: t.cfg.Labels, Runtimes: runtimes,
		MaxConcurrentRuns: int32(t.cfg.MaxConcurrentRuns),
	}
	call := func(client agentdv1connect.ControlPlaneServiceClient) (*connect.Response[agentdv1.RegisterMachineResponse], error) {
		ctx, cancel := context.WithTimeout(ctx, rpcTimeout)
		defer cancel()
		return client.RegisterMachine(ctx, connect.NewRequest(&agentdv1.RegisterMachineRequest{Machine: machine}))
	}
	client := t.unary
	resp, err := call(client)
	if err != nil && ctx.Err() == nil {
		switch connect.CodeOf(err) {
		case connect.CodeUnavailable, connect.CodeUnknown, connect.CodeInternal, connect.CodeDeadlineExceeded, connect.CodeUnimplemented:
			// A cleartext endpoint can be configured to accept only HTTP/2.
			client = t.attach
			resp, err = call(client)
		}
	}
	if err != nil {
		return nil, err
	}
	capabilities := resp.Msg.GetServerCapabilities()
	if t.cfg.HeartbeatOnly && !slices.Contains(capabilities, "heartbeat_only") {
		return nil, errors.New("control plane did not confirm heartbeat_only registration")
	}
	machineID := resp.Msg.GetMachineId()
	if machineID == "" {
		machineID = machine.GetMachineId()
	}
	if machineID != t.machineID {
		if err := t.store.UpsertMachineState(ctx, t.cfg.Profile, machineID, t.cfg.ControlPlaneEndpoint); err != nil {
			return nil, err
		}
		t.machineID = machineID
	}
	reg := &registration{
		client: client, machineID: machineID,
		heartbeat:  intervalSeconds(resp.Msg.GetHeartbeatIntervalSeconds(), 15*time.Second),
		leaseTTL:   intervalSeconds(resp.Msg.GetLeaseTtlSeconds(), 60*time.Second),
		pollOnly:   t.cfg.HeartbeatOnly || slices.Contains(capabilities, "poll_only"),
		syncBundle: slices.Contains(capabilities, "sync_capability_bundle"),
		capRefresh: make(chan struct{}, 1),
	}
	return reg, nil
}

func (t *TunnelClient) heartbeat(ctx context.Context, reg *registration) (*agentdv1.HeartbeatRequest, error) {
	var ids []string
	var active int
	if t.cfg.HeartbeatOnly {
		active = t.kernel.ActiveRunCount()
	} else {
		var err error
		ids, active, _, err = t.runOccupancy(ctx, reg.claims, 0)
		if err != nil {
			return nil, err
		}
	}
	return &agentdv1.HeartbeatRequest{
		MachineId: reg.machineID, HeldRunIds: ids, Labels: t.cfg.Labels,
		ActiveRunCount: int32(active), CapabilityBundleVersion: t.kernel.CapabilityBundleVersion(),
		Runtimes:      t.kernel.EnrichSandboxRuntimes(ctx, t.runtimeSnapshot(ctx)),
		NodeResources: t.kernel.NodeResources(ctx),
	}, nil
}

func (t *TunnelClient) applyHeartbeat(reg *registration, resp *agentdv1.HeartbeatResponse) error {
	if resp.GetReRegisterRequired() {
		return errReRegister
	}
	if !t.cfg.HeartbeatOnly {
		reg.draining.Store(resp.GetDrainRequested())
		t.kernel.SetRemoteWarmDrain(resp.GetDrainRequested())
	}
	if version := resp.GetCapabilityBundleVersion(); version != "" && version != t.kernel.CapabilityBundleVersion() {
		select {
		case reg.capRefresh <- struct{}{}:
		default:
		}
	}
	return nil
}

func intervalSeconds(seconds int32, defaultInterval time.Duration) time.Duration {
	if seconds <= 0 {
		return defaultInterval
	}
	return time.Duration(seconds) * time.Second
}

func tunnelBackoff(initial, maximum time.Duration) *backoff.ExponentialBackOff {
	return backoff.NewExponentialBackOff(
		backoff.WithInitialInterval(initial), backoff.WithMaxInterval(maximum),
		backoff.WithMultiplier(2), backoff.WithMaxElapsedTime(0),
	)
}

func waitFor(ctx context.Context, delay time.Duration, wake <-chan struct{}) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-wake:
		return nil
	case <-timer.C:
		return nil
	}
}

func runPeriodic(ctx context.Context, delay time.Duration, fn func(context.Context) error) error {
	for ctx.Err() == nil {
		if err := fn(ctx); err != nil {
			return err
		}
		if err := waitFor(ctx, delay, nil); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func bearerAuthInterceptor(token string) connect.UnaryInterceptorFunc {
	return func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			if token != "" {
				req.Header().Set("Authorization", "Bearer "+token)
			}
			return next(ctx, req)
		}
	}
}
