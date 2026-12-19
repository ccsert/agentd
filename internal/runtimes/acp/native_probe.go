package acp

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"agentd.dev/agentd/internal/procgroup"
	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type nativeDiscovery func(probe nativeProbe, models bool) discovery

type discovery struct {
	models                []*pb.ModelDescriptor
	defaultModel          string
	issue                 pb.ModelCatalogIssue
	listed, fromConfig    bool
	authenticated         bool
	credentialsConfigured bool
}

type nativeProbe func(args ...string) nativeReply

func (d *Driver) probeNative(ctx context.Context, path string, level pb.ProbeLevel) discovery {
	if d.spec.discover == nil {
		return discovery{}
	}
	models := level == pb.ProbeLevel_PROBE_LEVEL_MODELS
	if ctx.Err() != nil {
		if models && errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return discovery{issue: pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_TIMEOUT}
		}
		return discovery{}
	}
	dir, err := os.MkdirTemp("", "agentd-discovery-")
	if err != nil {
		if models {
			return discovery{issue: pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_REQUEST_FAILED}
		}
		return discovery{}
	}
	defer os.RemoveAll(dir)
	ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	probe := func(args ...string) nativeReply { return d.nativeCommand(ctx, path, dir, nil, args...) }
	if models && spi.CatalogOnly(ctx) && d.spec.catalog != nil {
		return d.spec.catalog(probe)
	}
	result := d.spec.discover(probe, models)
	if !models {
		result.issue = 0
		result.listed = false
	}
	return result
}

func (result discovery) apply(desc *pb.RuntimeDescriptor) {
	// Keep explicit ACP authentication results, and keep handshake failures
	// visible even when a native command can read the catalog.
	if desc.GetAuthState() == pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN {
		if result.authenticated {
			runtimes.SetProbeAuthentication(desc, true)
		} else if result.credentialsConfigured {
			desc.ProbeError = "Local credentials are configured. Service authentication remains unverified."
		}
	}
	if len(result.models) != 0 {
		// Native discovery is authoritative for the listed entries. Keep ACP
		// entries as a fallback for providers omitted by a native metadata command.
		byID := make(map[string]*pb.ModelDescriptor, len(desc.Models))
		for _, model := range desc.Models {
			byID[model.GetId()] = model
		}
		models := make([]*pb.ModelDescriptor, 0, len(result.models)+len(desc.Models))
		for _, model := range result.models {
			if previous := byID[model.GetId()]; previous != nil {
				if model.GetDisplayName() == "" {
					model.DisplayName = previous.GetDisplayName()
				}
				if model.GetContextWindow() == 0 {
					model.ContextWindow = previous.GetContextWindow()
				}
				if len(model.GetReasoningEfforts()) == 0 {
					model.ReasoningEfforts = previous.GetReasoningEfforts()
				}
			}
			models = append(models, model)
			delete(byID, model.GetId())
		}
		for _, model := range desc.Models {
			if byID[model.GetId()] != nil {
				models = append(models, model)
			}
		}
		desc.Models = models
	}
	runtimes.SetProbeDefaultModel(desc, firstNonEmpty(result.defaultModel, desc.GetDefaultModel()))
	result.setCatalog(desc)
}

const maxNativeProbeOutput = 4 << 20

type probeOutput struct {
	data      bytes.Buffer
	truncated bool
}

func (b *probeOutput) Write(p []byte) (int, error) {
	if len(p) > maxNativeProbeOutput-b.data.Len() {
		b.truncated = true
		return 0, errors.New("runtime discovery exceeded output limit")
	}
	return b.data.Write(p)
}

func (d *Driver) nativeOutputWithEnv(ctx context.Context, executable, dir string, env []string, args ...string) []byte {
	return d.nativeCommand(ctx, executable, dir, env, args...).raw
}

func (d *Driver) nativeCommand(ctx context.Context, executable, dir string, env []string, args ...string) nativeReply {
	budget := 5 * time.Second
	switch d.spec.ID {
	case "antigravity":
		budget = 12 * time.Second
	case "opencode":
		if len(args) == 2 && (args[0] == "models" || args[1] == "models") {
			budget = 10 * time.Second
		}
	}
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	cmd := exec.CommandContext(ctx, executable, args...)
	cmd.Dir = dir
	cmd.Stdin = strings.NewReader("")
	cmd.Env = append(d.probeEnvironment(cmd.Environ()), "NO_COLOR=1")
	if d.spec.ID == "opencode" {
		cmd.Env = append(cmd.Env, "OPENCODE_DISABLE_AUTOUPDATE=1", "OPENCODE_DISABLE_MODELS_FETCH=1")
	}
	cmd.Env = append(cmd.Env, env...)
	return runProbeCommand(ctx, cmd)
}

func runProbeCommand(ctx context.Context, cmd *exec.Cmd) nativeReply {
	procgroup.Configure(cmd)
	cmd.Cancel = nil
	cmd.WaitDelay = 100 * time.Millisecond
	var output probeOutput
	cmd.Stdout = &output
	if err := cmd.Start(); err != nil {
		return probeFailure(ctx)
	}
	if err := procgroup.Assign(cmd); err != nil {
		procgroup.Terminate(cmd, 0)
		_ = cmd.Wait()
		return probeFailure(ctx)
	}
	// A launcher may exit while its descendants still hold stdout. Do not
	// release the PID until its group is stopped, even on the success path.
	terminate := sync.OnceFunc(func() { procgroup.Terminate(cmd, 0) })
	stop := context.AfterFunc(ctx, terminate)
	defer stop()
	observeErr := procgroup.ObserveExit(cmd)
	terminate()
	err := cmd.Wait()
	if output.truncated {
		return nativeReply{issue: pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_TRUNCATED}
	}
	if err != nil || observeErr != nil || ctx.Err() != nil {
		return probeFailure(ctx)
	}
	return nativeReply{raw: output.data.Bytes()}
}

func probeFailure(ctx context.Context) nativeReply {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return nativeReply{issue: pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_TIMEOUT}
	}
	return nativeReply{issue: pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_REQUEST_FAILED}
}

func appendNativeModel(models []*pb.ModelDescriptor, seen map[string]bool, model *pb.ModelDescriptor) []*pb.ModelDescriptor {
	id := model.GetId()
	if id == "" || seen[id] || strings.ContainsAny(id, "\r\n\t") {
		return models
	}
	seen[id] = true
	return append(models, model)
}
