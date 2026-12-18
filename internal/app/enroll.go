package app

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/credentials"
	"agentd.dev/agentd/internal/filelock"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	"agentd.dev/agentd/internal/version"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"github.com/google/uuid"
)

const controlPlaneTokenKey = "control_plane_token"

// ConnectOptions configures one-step control-plane enrollment or direct token binding.
type ConnectOptions struct {
	Endpoint           string
	ConfigPath         string
	EnrollToken        string
	MachineToken       string
	SkipVerify         bool
	HeartbeatOnly      bool
	DisplayName        string
	TrustTier          string
	LocalSyncMode      string
	RemoteDispatchMode string
	ProbeLevel         string
	Labels             map[string]string
	HTTPClient         *http.Client
}

// ConnectResult summarizes the persisted profile binding returned to the CLI.
type ConnectResult struct {
	Profile            string `json:"profile"`
	MachineID          string `json:"machine_id"`
	Endpoint           string `json:"endpoint"`
	ConfigPath         string `json:"config_path"`
	LocalSyncMode      string `json:"local_sync_mode"`
	RemoteDispatchMode string `json:"remote_dispatch_mode"`
	HeartbeatOnly      bool   `json:"heartbeat_only,omitempty"`
	EnrolledViaRPC     bool   `json:"enrolled_via_rpc"`
	BundleVersion      string `json:"capability_bundle_version,omitempty"`
	CredentialsChanged bool   `json:"-"`
}

// ConnectProfile validates and stages the profile before exchanging credentials.
func ConnectProfile(ctx context.Context, cfg config.Config, opts ConnectOptions) (ConnectResult, error) {
	endpoint, err := config.NormalizeControlPlaneEndpoint(opts.Endpoint)
	if err != nil {
		return ConnectResult{}, err
	}
	enrollToken := strings.TrimSpace(opts.EnrollToken)
	machineToken := strings.TrimSpace(opts.MachineToken)
	if (enrollToken == "") == (machineToken == "") {
		return ConnectResult{}, errors.New("specify exactly one of --enroll-token or --machine-token")
	}
	if opts.SkipVerify && machineToken == "" {
		return ConnectResult{}, errors.New("--skip-verify requires --machine-token")
	}
	profile, configPath, err := cfg.ConfigFile(opts.ConfigPath)
	if err != nil {
		return ConnectResult{}, err
	}
	release, err := lockControlPlaneBinding(cfg)
	if err != nil {
		return ConnectResult{}, err
	}
	defer release()

	labels := make(map[string]string, len(cfg.Labels)+len(opts.Labels))
	maps.Copy(labels, cfg.Labels)
	maps.Copy(labels, opts.Labels)
	localSync := strings.TrimSpace(opts.LocalSyncMode)
	dispatch := strings.TrimSpace(opts.RemoteDispatchMode)
	if cfg.ControlPlaneEndpoint != "" && (opts.HeartbeatOnly || cfg.HeartbeatOnly) &&
		(cfg.HeartbeatOnly != opts.HeartbeatOnly || strings.TrimRight(cfg.ControlPlaneEndpoint, "/") != endpoint) {
		return ConnectResult{}, errors.New("cannot replace a bound profile in heartbeat-only mode: use a separate profile or disconnect first")
	}
	if opts.HeartbeatOnly {
		if opts.SkipVerify {
			return ConnectResult{}, errors.New("--heartbeat-only requires verification")
		}
		localSync = cmp.Or(localSync, config.LocalSyncModeOff)
		dispatch = cmp.Or(dispatch, config.RemoteDispatchModeDisabled)
	}
	probeLevel := strings.ToLower(strings.TrimSpace(opts.ProbeLevel))
	if probeLevel == "" && cfg.ControlPlaneEndpoint == "" && !cfg.HasFileHeartbeatProbeLevel() {
		if opts.HeartbeatOnly {
			probeLevel = config.HeartbeatProbeLevelLocal
		} else if enrollToken != "" {
			probeLevel = config.HeartbeatProbeLevelModels
		}
	}
	binding := config.ControlPlaneBinding{
		HeartbeatOnly:        opts.HeartbeatOnly,
		HeartbeatProbeLevel:  probeLevel,
		ControlPlaneEndpoint: endpoint,
		TrustTier:            cmp.Or(strings.TrimSpace(opts.TrustTier), strings.TrimSpace(cfg.TrustTier), "personal"),
		LocalSyncMode:        cmp.Or(localSync, cfg.EffectiveLocalSyncMode()),
		RemoteDispatchMode:   cmp.Or(dispatch, cfg.EffectiveRemoteDispatchMode()),
		Labels:               labels,
	}
	// Reject invalid options before opening a possibly new profile database.
	if err := binding.Validate(); err != nil {
		return ConnectResult{}, fmt.Errorf("prepare profile config: %w", err)
	}
	st, err := sqlite.Open(ctx, cfg.StateDBPath())
	if err != nil {
		return ConnectResult{}, fmt.Errorf("open profile state: %w", err)
	}
	defer st.Close()
	machineID, known, err := profileMachineID(ctx, st, cfg.Profile)
	if err != nil {
		return ConnectResult{}, err
	}
	binding.AutoListenOnCreate = !known && newProfileListener(cfg)
	update, err := config.PrepareControlPlaneBinding(profile, configPath, binding)
	if err != nil {
		return ConnectResult{}, fmt.Errorf("prepare profile config: %w", err)
	}
	defer update.Close()

	credStore := credentials.NewStore(cfg.Profile, cfg.DataDir)
	previousToken, restoreToken, err := snapshotControlPlaneToken(credStore)
	if err != nil {
		return ConnectResult{}, err
	}

	var bundle *agentdv1.CapabilityBundle
	enrolled := enrollToken != ""
	if enrolled {
		descriptor := machineDescriptor(cfg, binding, machineID)
		descriptor.Runtimes = enrollmentRuntimes(ctx, buildBuiltinRuntimes(cfg), cmp.Or(probeLevel, cfg.EffectiveHeartbeatProbeLevel()))
		resp, err := enrollMachine(ctx, opts.HTTPClient, endpoint, enrollToken, opts.DisplayName, descriptor)
		if err != nil {
			return ConnectResult{}, err
		}
		if opts.HeartbeatOnly && !slices.Contains(resp.GetServerCapabilities(), "heartbeat_only") {
			return ConnectResult{}, errors.New("control plane did not confirm heartbeat_only enrollment")
		}
		machineID = cmp.Or(strings.TrimSpace(resp.GetMachineId()), machineID)
		machineToken = strings.TrimSpace(resp.GetControlPlaneToken())
		if machineToken == "" {
			return ConnectResult{}, errors.New("control plane returned empty control_plane_token")
		}
		if rawCanonical := strings.TrimSpace(resp.GetControlPlaneEndpoint()); rawCanonical != "" {
			binding.ControlPlaneEndpoint, err = config.NormalizeControlPlaneEndpoint(rawCanonical)
			if err != nil {
				return ConnectResult{}, fmt.Errorf("invalid enrollment response control_plane_endpoint: %w", err)
			}
		}
		if opts.HeartbeatOnly && binding.ControlPlaneEndpoint != endpoint {
			return ConnectResult{}, errors.New("heartbeat_only requires enrollment at the canonical endpoint")
		}
		binding.LocalSyncMode = cmp.Or(localSync, syncModeToConfig(resp.GetRecommendedLocalSyncMode()), binding.LocalSyncMode)
		binding.RemoteDispatchMode = cmp.Or(dispatch, strings.TrimSpace(resp.GetRecommendedRemoteDispatchMode()), binding.RemoteDispatchMode)
		if returned := resp.GetCapabilityBundle(); strings.TrimSpace(returned.GetBundleVersion()) != "" &&
			(!opts.HeartbeatOnly || slices.Contains(resp.GetServerCapabilities(), "sync_capability_bundle")) {
			bundle = returned
		}
		update.Close()
		update, err = config.PrepareControlPlaneBinding(profile, configPath, binding)
		if err != nil {
			return ConnectResult{}, fmt.Errorf("prepare enrolled profile config: %w", err)
		}
		defer update.Close()
	} else if !opts.SkipVerify {
		machineID, err = verifyMachineToken(ctx, opts.HTTPClient, endpoint, machineToken, machineDescriptor(cfg, binding, machineID))
		if err != nil {
			return ConnectResult{}, err
		}
	}

	if err := ctx.Err(); err != nil {
		return ConnectResult{}, err
	}
	if err := credStore.Set(controlPlaneTokenKey, machineToken); err != nil {
		return ConnectResult{}, fmt.Errorf("store control_plane_token: %w", err)
	}
	if err := update.Commit(); err != nil {
		return ConnectResult{}, errors.Join(err, restoreToken())
	}
	if err := st.SaveMachineBinding(ctx, cfg.Profile, machineID, binding.ControlPlaneEndpoint, bundle); err != nil {
		return ConnectResult{}, errors.Join(fmt.Errorf("save profile state: %w", err), update.Rollback(), restoreToken())
	}
	return ConnectResult{
		Profile:            cfg.Profile,
		MachineID:          machineID,
		Endpoint:           binding.ControlPlaneEndpoint,
		ConfigPath:         configPath,
		LocalSyncMode:      binding.LocalSyncMode,
		RemoteDispatchMode: binding.RemoteDispatchMode,
		HeartbeatOnly:      binding.HeartbeatOnly,
		EnrolledViaRPC:     enrolled,
		BundleVersion:      bundle.GetBundleVersion(),
		CredentialsChanged: previousToken != machineToken,
	}, nil
}

func enrollmentRuntimes(ctx context.Context, registry *spi.RuntimeRegistry, configuredLevel string) []*agentdv1.RuntimeDescriptor {
	var level agentdv1.ProbeLevel
	switch configuredLevel {
	case config.HeartbeatProbeLevelNone:
		return nil
	case config.HeartbeatProbeLevelAccount:
		level = agentdv1.ProbeLevel_PROBE_LEVEL_ACCOUNT
	case config.HeartbeatProbeLevelModels:
		level = agentdv1.ProbeLevel_PROBE_LEVEL_MODELS
	default:
		level = agentdv1.ProbeLevel_PROBE_LEVEL_LOCAL
	}
	probeCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	descriptors, _ := registry.ProbeAll(probeCtx, level, nil)
	if probeCtx.Err() == nil || ctx.Err() != nil || level == agentdv1.ProbeLevel_PROBE_LEVEL_LOCAL {
		return descriptors
	}

	// Keep completed account/model results and use local evidence for interrupted probes.
	var pending []string
	var indexes []int
	for i, desc := range descriptors {
		if desc.GetInstalled() && desc.GetAuthState() == agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED {
			pending = append(pending, desc.GetRuntimeId())
			indexes = append(indexes, i)
		}
	}
	if len(pending) > 0 {
		localCtx, cancelLocal := context.WithTimeout(ctx, 3*time.Second)
		defer cancelLocal()
		local, _ := registry.ProbeAll(localCtx, agentdv1.ProbeLevel_PROBE_LEVEL_LOCAL, pending)
		for i, desc := range local {
			descriptors[indexes[i]] = desc
		}
	}
	return descriptors
}

// A failed enrollment can leave an empty database behind. Only a previously
// persisted machine row is evidence of an existing identity.
func profileMachineID(ctx context.Context, st *sqlite.Store, profile string) (string, bool, error) {
	machineID, ok, err := st.GetMachineID(ctx, profile)
	if err != nil {
		return "", false, fmt.Errorf("read machine identity: %w", err)
	}
	if ok && strings.TrimSpace(machineID) != "" {
		return machineID, true, nil
	}
	if id, err := uuid.NewV7(); err == nil {
		return id.String(), ok, nil
	}
	return uuid.NewString(), ok, nil
}

func newProfileListener(cfg config.Config) bool {
	if cfg.Profile == "" || cfg.Profile == "default" {
		return false
	}
	// Keep a daemon's existing endpoint even during startup or if its DB
	// was removed. The profile lock is created before the machine row.
	for _, marker := range []string{filepath.Join(cfg.DataDir, "daemon.lock"), cfg.LocalTokenPath(), cfg.SocketPath()} {
		if _, err := os.Lstat(marker); !errors.Is(err, os.ErrNotExist) {
			return false
		}
	}
	return true
}

func machineDescriptor(cfg config.Config, binding config.ControlPlaneBinding, machineID string) *agentdv1.MachineDescriptor {
	host, _ := os.Hostname()
	trust := agentdv1.TrustTier_TRUST_TIER_PERSONAL
	if binding.TrustTier == "shared_isolated" {
		trust = agentdv1.TrustTier_TRUST_TIER_SHARED_ISOLATED
	}
	return &agentdv1.MachineDescriptor{
		MachineId:         machineID,
		HeartbeatOnly:     binding.HeartbeatOnly,
		ProfileName:       cfg.Profile,
		Hostname:          host,
		Os:                runtime.GOOS,
		Arch:              runtime.GOARCH,
		AgentdVersion:     version.Version,
		TrustTier:         trust,
		Labels:            binding.Labels,
		MaxConcurrentRuns: int32(cfg.MaxConcurrentRuns),
	}
}

func enrollMachine(ctx context.Context, client *http.Client, endpoint, token, name string, machine *agentdv1.MachineDescriptor) (*agentdv1.EnrollMachineResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	resp, err := newBindingClient(client, endpoint).EnrollMachine(ctx, connect.NewRequest(&agentdv1.EnrollMachineRequest{
		EnrollmentToken:    token,
		RequestedMachineId: machine.GetMachineId(),
		DisplayName:        strings.TrimSpace(name),
		Machine:            machine,
	}))
	if err != nil {
		return nil, fmt.Errorf("enroll with control plane %s: %w", endpoint, err)
	}
	return resp.Msg, nil
}

func verifyMachineToken(ctx context.Context, client *http.Client, endpoint, token string, machine *agentdv1.MachineDescriptor) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	req := connect.NewRequest(&agentdv1.RegisterMachineRequest{Machine: machine})
	req.Header().Set("Authorization", "Bearer "+token)
	resp, err := newBindingClient(client, endpoint).RegisterMachine(ctx, req)
	if err != nil {
		return "", fmt.Errorf("verify machine token with control plane %s: %w", endpoint, err)
	}
	if machine.GetHeartbeatOnly() && !slices.Contains(resp.Msg.GetServerCapabilities(), "heartbeat_only") {
		return "", errors.New("control plane did not confirm heartbeat_only registration")
	}
	return cmp.Or(strings.TrimSpace(resp.Msg.GetMachineId()), machine.GetMachineId()), nil
}

func newBindingClient(client *http.Client, endpoint string) agentdv1connect.ControlPlaneServiceClient {
	if client == nil {
		client = http.DefaultClient
	}
	rpcClient := *client
	rpcClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return agentdv1connect.NewControlPlaneServiceClient(&rpcClient, endpoint)
}

// DisconnectProfile removes the credential and optionally clears the endpoint.
func DisconnectProfile(cfg config.Config, configPath string, keepConfig bool) error {
	profile, path, err := cfg.ConfigFile(configPath)
	if err != nil {
		return err
	}
	release, err := lockControlPlaneBinding(cfg)
	if err != nil {
		return err
	}
	defer release()
	credStore := credentials.NewStore(cfg.Profile, cfg.DataDir)
	_, restoreToken, err := snapshotControlPlaneToken(credStore)
	if err != nil {
		return err
	}
	if err := credStore.Delete(controlPlaneTokenKey); err != nil {
		return errors.Join(fmt.Errorf("delete control_plane_token: %w", err), restoreToken())
	}
	if !keepConfig {
		if err := config.ClearControlPlaneEndpoint(profile, path); err != nil {
			return errors.Join(err, restoreToken())
		}
	}
	return nil
}

func lockControlPlaneBinding(cfg config.Config) (func(), error) {
	release, err := filelock.Acquire(filepath.Join(cfg.DataDir, ".control-plane.lock"))
	if err != nil {
		return nil, fmt.Errorf("lock profile control-plane binding: %w", err)
	}
	return release, nil
}

func snapshotControlPlaneToken(store *credentials.Store) (string, func() error, error) {
	old, err := store.Get(controlPlaneTokenKey)
	if err != nil && !errors.Is(err, credentials.ErrNotFound) {
		return "", nil, fmt.Errorf("read existing control_plane_token: %w", err)
	}
	hadToken := err == nil
	return old, func() error {
		var err error
		if hadToken {
			err = store.Set(controlPlaneTokenKey, old)
		} else {
			err = store.Delete(controlPlaneTokenKey)
		}
		if err != nil {
			return fmt.Errorf("restore previous control_plane_token: %w", err)
		}
		return nil
	}, nil
}

func syncModeToConfig(mode agentdv1.LocalSyncMode) string {
	switch mode {
	case agentdv1.LocalSyncMode_LOCAL_SYNC_MODE_FULL_REDACTED:
		return config.LocalSyncModeFullRedacted
	case agentdv1.LocalSyncMode_LOCAL_SYNC_MODE_METADATA_USAGE:
		return config.LocalSyncModeMetadataUsage
	case agentdv1.LocalSyncMode_LOCAL_SYNC_MODE_OFF:
		return config.LocalSyncModeOff
	default:
		return ""
	}
}
