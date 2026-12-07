package transport

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"runtime"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/version"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"github.com/cenkalti/backoff/v4"
	"github.com/google/uuid"
)

// TunnelClient maintains the outbound connection from agentd to an arbitrary
// ControlPlaneService with jittered exponential backoff and held_run_ids recovery.
type TunnelClient struct {
	cfg       config.Config
	machineID string
	kernel    *core.Kernel
	client    agentdv1connect.ControlPlaneServiceClient
	logger    *slog.Logger
}

func NewTunnelClient(cfg config.Config, machineID, token string, kernel *core.Kernel, logger *slog.Logger) *TunnelClient {
	httpClient := &http.Client{Timeout: 60 * time.Second}
	var opts []connect.ClientOption
	if token != "" {
		opts = append(opts, connect.WithInterceptors(bearerAuthInterceptor(token)))
	}
	return &TunnelClient{
		cfg:       cfg,
		machineID: machineID,
		kernel:    kernel,
		client:    agentdv1connect.NewControlPlaneServiceClient(httpClient, cfg.ControlPlaneEndpoint, opts...),
		logger:    logger,
	}
}

func (t *TunnelClient) RunLoop(ctx context.Context) error {
	exp := backoff.NewExponentialBackOff()
	exp.InitialInterval = 1 * time.Second
	exp.MaxInterval = 30 * time.Second
	exp.MaxElapsedTime = 0

	for {
		if err := t.runOnce(ctx); err != nil && ctx.Err() == nil {
			wait := exp.NextBackOff()
			t.logger.Warn("control-plane loop interrupted, reconnecting", "err", err, "backoff", wait)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(wait):
			}
			continue
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		exp.Reset()
	}
}

func (t *TunnelClient) runOnce(ctx context.Context) error {
	runtimes, err := t.kernel.Runtimes().ProbeAll(ctx, agentdv1.ProbeLevel_PROBE_LEVEL_LOCAL, nil)
	if err != nil {
		return err
	}
	host, _ := os.Hostname()
	trust := agentdv1.TrustTier_TRUST_TIER_PERSONAL
	if t.cfg.TrustTier == "shared_isolated" {
		trust = agentdv1.TrustTier_TRUST_TIER_SHARED_ISOLATED
	}
	regResp, err := t.client.RegisterMachine(ctx, connect.NewRequest(&agentdv1.RegisterMachineRequest{
		Machine: &agentdv1.MachineDescriptor{
			MachineId:         t.machineID,
			ProfileName:       t.cfg.Profile,
			Hostname:          host,
			Os:                runtime.GOOS,
			Arch:              runtime.GOARCH,
			AgentdVersion:     version.Version,
			TrustTier:         trust,
			Labels:            t.cfg.Labels,
			Runtimes:          runtimes,
			MaxConcurrentRuns: int32(t.cfg.MaxConcurrentRuns),
		},
	}))
	if err != nil {
		return err
	}
	hbInterval := time.Duration(regResp.Msg.GetHeartbeatIntervalSeconds()) * time.Second
	if hbInterval <= 0 {
		hbInterval = 15 * time.Second
	}
	t.logger.Info("registered with control plane", "machine_id", t.machineID, "endpoint", t.cfg.ControlPlaneEndpoint)

	ticker := time.NewTicker(hbInterval)
	defer ticker.Stop()

	for {
		heldIDs, _ := t.kernel.HeldRunIDs(ctx)
		availableSlots := t.cfg.MaxConcurrentRuns - t.kernel.ActiveRunCount()
		if availableSlots > 0 {
			claimResp, err := t.client.ClaimRuns(ctx, connect.NewRequest(&agentdv1.ClaimRunsRequest{
				MachineId:      t.machineID,
				ClaimRequestId: uuid.NewString(),
				MaxClaims:      int32(availableSlots),
				HeldRunIds:     heldIDs,
				WaitSeconds:    5,
			}))
			if err != nil {
				return err
			}
			for _, claimed := range claimResp.Msg.GetRuns() {
				if _, err := t.kernel.StartRun(ctx, claimed.GetSpec(), claimed.GetLease().GetLeaseEpoch()); err != nil {
					t.logger.Error("failed to start claimed run", "run_id", claimed.GetSpec().GetRunId(), "err", err)
				}
			}
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			heldIDs, _ = t.kernel.HeldRunIDs(ctx)
			hbResp, err := t.client.Heartbeat(ctx, connect.NewRequest(&agentdv1.HeartbeatRequest{
				MachineId:      t.machineID,
				HeldRunIds:     heldIDs,
				Labels:         t.cfg.Labels,
				ActiveRunCount: int32(t.kernel.ActiveRunCount()),
			}))
			if err != nil {
				return err
			}
			if hbResp.Msg.GetReRegisterRequired() {
				return nil
			}
		}
	}
}

func bearerAuthInterceptor(token string) connect.UnaryInterceptorFunc {
	return func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			req.Header().Set("Authorization", "Bearer "+token)
			return next(ctx, req)
		}
	}
}
