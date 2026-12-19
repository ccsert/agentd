package acp

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os/exec"
	"strings"
	"sync"
	"time"

	"agentd.dev/agentd/internal/procgroup"
	"agentd.dev/agentd/internal/runtimes"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	acpsdk "github.com/coder/acp-go-sdk"
)

func (d *Driver) probeInitialize(ctx context.Context, path string, level agentdv1.ProbeLevel, desc *agentdv1.RuntimeDescriptor) {
	budget := 5 * time.Second
	if deadline, ok := ctx.Deadline(); ok && d.spec.discover != nil {
		// Leave time for a native catalog even if initialize never responds.
		budget = min(budget, time.Until(deadline)/2)
	}
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()

	init, err := d.probeHandshake(ctx, path)
	if err != nil {
		desc.AuthState = agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED
		desc.ProbeError = "ACP initialize handshake failed"
		if version, ok := errors.AsType[unsupportedVersion](err); ok {
			desc.ProbeError += ": " + version.Error()
		}
		if level == agentdv1.ProbeLevel_PROBE_LEVEL_MODELS {
			issue := agentdv1.ModelCatalogIssue_MODEL_CATALOG_ISSUE_HANDSHAKE_FAILED
			if errors.Is(err, context.DeadlineExceeded) {
				issue = agentdv1.ModelCatalogIssue_MODEL_CATALOG_ISSUE_TIMEOUT
			}
			runtimes.SetCatalog(desc, agentdv1.ModelCatalogState_MODEL_CATALOG_STATE_FAILED, issue)
		}
		return
	}
	d.applyHandshake(desc.Capabilities, init)
	applyProbeMetadata(desc, level, init.extra)
}

func (d *Driver) probeHandshake(ctx context.Context, path string) (handshake, error) {
	args, cleanup, err := d.dshInspectionArgs(ctx, path)
	defer cleanup()
	if err != nil {
		return handshake{}, err
	}
	cmd := exec.CommandContext(ctx, path, args...)
	cmd.Env = d.probeEnvironment(cmd.Environ())
	procgroup.Configure(cmd)
	// Cancellation also needs to interrupt stdin and stdout before Wait.
	cmd.Cancel = nil
	input, err := cmd.StdinPipe()
	if err != nil {
		return handshake{}, err
	}
	defer input.Close()
	output, err := cmd.StdoutPipe()
	if err != nil {
		return handshake{}, err
	}
	conn := acpsdk.NewConnection(func(context.Context, string, json.RawMessage) (any, *acpsdk.RequestError) {
		return nil, acpsdk.NewRequestError(-32601, "method unavailable during probe", nil)
	}, input, output)
	// Set the logger before starting the peer, whose diagnostics may contain credentials.
	conn.SetLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer func() {
		input.Close()
		output.Close()
		<-conn.Done()
	}()
	if err := cmd.Start(); err != nil {
		return handshake{}, err
	}
	terminate := sync.OnceFunc(func() {
		procgroup.Terminate(cmd, 0)
		input.Close()
		output.Close()
	})
	var observer sync.WaitGroup
	defer func() {
		terminate()
		observer.Wait()
		_ = cmd.Wait()
	}()
	if err := procgroup.Assign(cmd); err != nil {
		return handshake{}, err
	}
	stop := context.AfterFunc(ctx, terminate)
	defer stop()

	// A launcher can exit while a worker still holds stdout. Let the SDK
	// consume any final reply, then close inherited pipes without waiting
	// for the whole probe budget. Keep the PID reserved until cleanup.
	observer.Go(func() {
		if procgroup.ObserveExit(cmd) != nil {
			return
		}
		timer := time.NewTimer(250 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-conn.Done():
		case <-timer.C:
			terminate()
		}
	})

	init, err := (sessionConn{conn}).Initialize(ctx, "probe", nil)
	if err == nil {
		err = ctx.Err()
	}
	if err == nil && d.isGeminiPreset() {
		// Immediately killing the peer after initialize can leave its project
		// index locked. Allow EOF to finish pending writes before discovery.
		// Parent cancellation still terminates the entire group immediately.
		_ = input.Close()
		timer := time.AfterFunc(400*time.Millisecond, terminate)
		observer.Wait()
		timer.Stop()
	}
	return init, err
}

func (d *Driver) probeEnvironment(base []string) []string {
	env := d.filterEnvironment(base)
	if d.isGeminiPreset() {
		// Metadata commands need only the CLI process, not its relaunch wrapper.
		env = append(env, "GEMINI_CLI_NO_RELAUNCH=1")
	}
	return env
}

type probeExtensions struct {
	Authenticated json.RawMessage `json:"authenticated"`
	Account       json.RawMessage `json:"account"`
	Models        json.RawMessage `json:"models"`
	DefaultModel  string          `json:"defaultModel"`
	CurrentModel  string          `json:"currentModelId"`
	Meta          struct {
		ModelState json.RawMessage `json:"modelState"`
	} `json:"_meta"`
	Capabilities struct {
		Models json.RawMessage `json:"models"`
	} `json:"agentCapabilities"`
}

func applyProbeMetadata(desc *agentdv1.RuntimeDescriptor, level agentdv1.ProbeLevel, extra probeExtensions) {
	// Authentication methods advertise supported flows without reporting the
	// result of those flows. Keep readiness unknown without account evidence.
	desc.AuthState = agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN
	desc.ProbeError = ""
	if ready, label, known := extra.accountState(); known {
		runtimes.SetProbeAuthentication(desc, ready)
		desc.AccountLabel = label
	}
	if level == agentdv1.ProbeLevel_PROBE_LEVEL_MODELS {
		extra.catalog().apply(desc)
	} else {
		runtimes.SetCatalog(desc, agentdv1.ModelCatalogState_MODEL_CATALOG_STATE_NOT_PROBED, 0)
	}
}

func (extra probeExtensions) accountState() (bool, string, bool) {
	var account *struct {
		ID, Email, Name, Provider, Type string
		Authenticated                   *bool `json:"authenticated"`
	}
	accountReported := extra.Account != nil && json.Unmarshal(extra.Account, &account) == nil
	label := ""
	if accountReported && account != nil {
		label = firstNonEmpty(account.Email, account.Name, account.Provider, account.Type)
	}
	var authenticated *bool
	if json.Unmarshal(extra.Authenticated, &authenticated) == nil && authenticated != nil {
		return *authenticated, label, true
	}
	if !accountReported {
		return false, "", false
	}
	if account != nil && account.Authenticated != nil {
		return *account.Authenticated, label, true
	}
	ready := account != nil && firstNonEmpty(account.ID, account.Email) != ""
	return ready, label, ready || account == nil
}

type probeModel struct {
	runtimes.ModelContextLimit
	ID               string   `json:"id"`
	ModelID          string   `json:"modelId"`
	Name             string   `json:"name"`
	DisplayName      string   `json:"displayName"`
	ReasoningEfforts []string `json:"reasoningEfforts"`
	IsDefault        bool     `json:"isDefault"`
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value = strings.TrimSpace(value); value != "" {
			return value
		}
	}
	return ""
}
