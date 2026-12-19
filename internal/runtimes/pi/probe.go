package pi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"agentd.dev/agentd/internal/procgroup"
	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (d *Driver) Probe(ctx context.Context, level pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	path, err := exec.LookPath(d.executable)
	desc := &pb.RuntimeDescriptor{
		RuntimeId: d.ID(), DisplayName: "Pi (RPC)", ProtocolFamily: d.Family(), Source: d.Source(),
		Installed: err == nil, ExecutablePath: path, Capabilities: capabilities(),
		AuthState: pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED, ProbedAt: timestamppb.Now(),
		ModelCatalogState: pb.ModelCatalogState_MODEL_CATALOG_STATE_NOT_PROBED,
	}
	if err != nil {
		return desc, nil
	}
	steps := 1
	if level == pb.ProbeLevel_PROBE_LEVEL_ACCOUNT || level == pb.ProbeLevel_PROBE_LEVEL_MODELS {
		steps = 3 // version, selected provider and catalog, offline account check
	}
	versionCtx, cancelVersion := probeStep(ctx, steps)
	version, err := d.probeCommand(versionCtx, path, "--version")
	cancelVersion()
	if err == nil {
		line, _, _ := strings.Cut(strings.TrimSpace(string(version)), "\n")
		desc.Version = strings.TrimSpace(line)
	}
	if level != pb.ProbeLevel_PROBE_LEVEL_ACCOUNT && level != pb.ProbeLevel_PROBE_LEVEL_MODELS {
		return desc, nil
	}

	if level == pb.ProbeLevel_PROBE_LEVEL_MODELS {
		runtimes.SetCatalog(desc, pb.ModelCatalogState_MODEL_CATALOG_STATE_FAILED, pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_HANDSHAKE_FAILED)
	}
	if level == pb.ProbeLevel_PROBE_LEVEL_MODELS && spi.CatalogOnly(ctx) {
		if _, err := d.probeModelState(ctx, path, level, desc); err != nil && len(desc.Models) == 0 {
			desc.ProbeError = "could not read Pi model catalog"
		}
		return desc, nil
	}
	dir, err := piAgentDir()
	if err != nil {
		probeFailed(desc, "could not resolve the Pi agent directory")
		return desc, nil
	}
	provider := defaultProvider(dir)
	if provider == "" || level == pb.ProbeLevel_PROBE_LEVEL_MODELS {
		state, err := d.probeModelState(ctx, path, level, desc)
		if provider == "" && err == nil && state.Model != nil && state.Model.Provider != "unknown" {
			provider = state.Model.Provider
		}
		if err != nil && provider == "" {
			probeFailed(desc, "could not read the selected Pi model")
			return desc, nil
		}
	}
	if provider == "" {
		desc.AuthState = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN
		return desc, nil
	}
	d.probeAuth(ctx, path, dir, provider, desc)
	return desc, nil
}

// A slow RPC must leave time for the independent offline account check
// and for reaping the subprocess before the registry deadline.
func probeStep(ctx context.Context, remaining int) (context.Context, context.CancelFunc) {
	budget := rpcTimeout
	if deadline, ok := ctx.Deadline(); ok {
		left := time.Until(deadline)
		budget = min(budget, (left-min(cleanupGrace, left/4))/time.Duration(remaining))
	}
	return context.WithTimeout(ctx, budget)
}

func defaultProvider(dir string) string {
	var settings struct {
		Provider string `json:"defaultProvider"`
	}
	raw, err := os.ReadFile(filepath.Join(dir, "settings.json"))
	if err == nil && json.Unmarshal(raw, &settings) == nil {
		return strings.TrimSpace(settings.Provider)
	}
	return ""
}

func (d *Driver) probeModelState(ctx context.Context, path string, level pb.ProbeLevel, desc *pb.RuntimeDescriptor) (sessionInfo, error) {
	ctx, cancel := probeStep(ctx, 2)
	defer cancel()
	s, err := d.spawn(ctx, path, spi.OpenRequest{}, []string{"PI_OFFLINE=1"}, "", managedPolicy{}, false,
		"--mode", "rpc", "--no-session", "--no-approve", "--no-extensions", "--no-mcp",
		"--no-skills", "--no-context-files", "--no-prompt-templates", "--no-themes")
	if err != nil {
		if level == pb.ProbeLevel_PROBE_LEVEL_MODELS && errors.Is(ctx.Err(), context.DeadlineExceeded) {
			runtimes.SetCatalog(desc, pb.ModelCatalogState_MODEL_CATALOG_STATE_FAILED, pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_TIMEOUT)
		}
		return sessionInfo{}, err
	}
	defer s.Close(context.Background(), true)
	state, err := s.getState(ctx)
	if err == nil && state.Model != nil {
		state.Model.ID = strings.TrimSpace(state.Model.ID)
		state.Model.Provider = strings.TrimSpace(state.Model.Provider)
	}
	if level != pb.ProbeLevel_PROBE_LEVEL_MODELS {
		return state, err
	}
	probeModels(ctx, s, desc)
	if model := state.Model; err == nil && model != nil && model.ID != "unknown" && model.Provider != "unknown" {
		runtimes.SetProbeDefaultModel(desc, model.qualifiedID())
	}
	return state, err
}

func (d *Driver) probeAuth(ctx context.Context, path, dir, provider string, desc *pb.RuntimeDescriptor) {
	ctx, cancel := probeStep(ctx, 1)
	defer cancel()
	out, err := d.probeCommand(ctx, path, "--agent-dir", dir, "auth", "check", "--provider", provider, "--json", "--no-refresh")
	var status struct {
		Status, Provider, Reason string
	}
	var exited *exec.ExitError
	code := 0
	if err != nil {
		if ctx.Err() != nil || !errors.As(err, &exited) {
			probeFailed(desc, "Pi auth check could not complete")
			return
		}
		code = exited.ExitCode()
	}
	if json.Unmarshal(out, &status) != nil || status.Provider != provider {
		probeFailed(desc, "Pi auth check returned an invalid response")
		return
	}
	switch {
	case code == 0 && status.Status == "ready":
		// Pi's offline check only confirms local credential availability.
		runtimes.SetProbeAuthentication(desc, true)
	case code == 1 && status.Status == "not_ready" && status.Reason == "credentials_not_configured":
		runtimes.SetProbeAuthentication(desc, false)
	case code == 1 && status.Status == "not_ready" && status.Reason == "provider_not_found":
		desc.AuthState = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN
		desc.ProbeError = "Pi auth check: provider_not_found"
	case code == 1 && status.Status == "not_ready":
		desc.AuthState = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN
	default:
		probeFailed(desc, "Pi auth check returned an inconsistent or invalid status")
	}
}

func probeFailed(desc *pb.RuntimeDescriptor, message string) {
	desc.AuthState = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED
	desc.ProbeError = message
}

func (d *Driver) probeCommand(ctx context.Context, path string, args ...string) ([]byte, error) {
	cmd := d.command(ctx, path, args...)
	cmd.Env = append(cmd.Environ(), "PI_OFFLINE=1")
	cmd.Cancel = func() error {
		procgroup.Terminate(cmd, 0)
		return nil
	}
	cmd.WaitDelay = cleanupGrace
	var output bytes.Buffer
	cmd.Stdout = &output
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	if err := procgroup.Assign(cmd); err != nil {
		procgroup.Terminate(cmd, 0)
		_ = cmd.Wait()
		return nil, fmt.Errorf("isolate Pi probe process: %w", err)
	}
	err := cmd.Wait()
	procgroup.Terminate(cmd, 0)
	return output.Bytes(), err
}
