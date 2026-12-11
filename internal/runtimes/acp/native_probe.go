package acp

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"strings"
	"time"

	"agentd.dev/agentd/internal/procgroup"
	"agentd.dev/agentd/internal/runtimes"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type nativeDiscovery func(probe nativeProbe, models bool) discovery

type discovery struct {
	models                []*pb.ModelDescriptor
	defaultModel          string
	authenticated         bool
	credentialsConfigured bool
}

type nativeProbe func(args ...string) []byte

func (d *Driver) probeNative(ctx context.Context, path string, level pb.ProbeLevel) discovery {
	if d.spec.discover == nil || ctx.Err() != nil {
		return discovery{}
	}
	dir, err := os.MkdirTemp("", "agentd-discovery-")
	if err != nil {
		return discovery{}
	}
	defer os.RemoveAll(dir)
	ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	probe := func(args ...string) []byte { return d.nativeOutput(ctx, path, dir, args...) }
	return d.spec.discover(probe, level == pb.ProbeLevel_PROBE_LEVEL_MODELS)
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
}

const maxNativeProbeOutput = 4 << 20

type probeOutput struct{ data bytes.Buffer }

func (b *probeOutput) Write(p []byte) (int, error) {
	if len(p) > maxNativeProbeOutput-b.data.Len() {
		return 0, errors.New("runtime discovery exceeded output limit")
	}
	return b.data.Write(p)
}

func (d *Driver) nativeOutput(ctx context.Context, executable, dir string, args ...string) []byte {
	return d.nativeOutputWithEnv(ctx, executable, dir, nil, args...)
}

func (d *Driver) nativeOutputWithEnv(ctx context.Context, executable, dir string, env []string, args ...string) []byte {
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
	cmd.Env = append(d.filterEnvironment(cmd.Environ()), "NO_COLOR=1")
	if d.spec.ID == "opencode" {
		cmd.Env = append(cmd.Env, "OPENCODE_DISABLE_AUTOUPDATE=1", "OPENCODE_DISABLE_MODELS_FETCH=1")
	}
	cmd.Env = append(cmd.Env, env...)
	procgroup.Configure(cmd)
	cmd.Cancel = func() error {
		procgroup.Terminate(cmd, 0)
		return nil
	}
	cmd.WaitDelay = 500 * time.Millisecond
	var output probeOutput
	cmd.Stdout = &output
	if err := cmd.Start(); err != nil {
		return nil
	}
	if err := procgroup.Assign(cmd); err != nil {
		procgroup.Terminate(cmd, 0)
		_ = cmd.Wait()
		return nil
	}
	defer procgroup.Release(cmd)
	if err := cmd.Wait(); err != nil || ctx.Err() != nil {
		return nil
	}
	return output.data.Bytes()
}

func appendNativeModel(models []*pb.ModelDescriptor, seen map[string]bool, model *pb.ModelDescriptor) []*pb.ModelDescriptor {
	id := model.GetId()
	if id == "" || seen[id] || strings.ContainsAny(id, "\r\n\t") {
		return models
	}
	seen[id] = true
	return append(models, model)
}
