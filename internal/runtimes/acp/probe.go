package acp

import (
	"context"
	"encoding/json"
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
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	desc.AuthState = agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED
	desc.ProbeError = "could not start ACP account probe"
	cmd := exec.CommandContext(ctx, path, d.spec.Args...)
	cmd.Env = d.filterEnvironment(cmd.Environ())
	procgroup.Configure(cmd)
	// Cancellation also needs to interrupt stdin and stdout before Wait.
	cmd.Cancel = nil
	input, err := cmd.StdinPipe()
	if err != nil {
		return
	}
	defer input.Close()
	output, err := cmd.StdoutPipe()
	if err != nil {
		return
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
		return
	}
	terminate := sync.OnceFunc(func() {
		procgroup.Terminate(cmd, 0)
	})
	defer func() {
		terminate()
		_ = cmd.Wait()
	}()
	if procgroup.Assign(cmd) != nil {
		return
	}
	stop := context.AfterFunc(ctx, func() {
		terminate()
		input.Close()
		output.Close()
	})
	defer stop()

	// Use the SDK transport with a raw result because InitializeResponse
	// discards vendor fields outside of the standardized ACP schema.
	params := struct {
		ProtocolVersion    acpsdk.ProtocolVersion `json:"protocolVersion"`
		ClientCapabilities struct{}               `json:"clientCapabilities"`
		ClientInfo         acpsdk.Implementation  `json:"clientInfo"`
	}{
		ProtocolVersion: acpsdk.ProtocolVersionNumber,
		ClientInfo:      acpsdk.Implementation{Name: "agentd", Version: "probe"},
	}
	raw, err := acpsdk.SendRequest[json.RawMessage](conn, ctx, acpsdk.AgentMethodInitialize, params)
	if err != nil || ctx.Err() != nil {
		desc.ProbeError = "ACP initialize handshake failed"
		return
	}
	applyProbeResult(desc, level, raw)
}

type probeExtensions struct {
	Authenticated *bool           `json:"authenticated"`
	Account       json.RawMessage `json:"account"`
	// Use method IDs, which are shared by the legacy and tagged ACP shapes.
	AuthMethods []struct {
		ID string `json:"id"`
	} `json:"authMethods"`
	Models       json.RawMessage `json:"models"`
	DefaultModel string          `json:"defaultModel"`
	CurrentModel string          `json:"currentModelId"`
	Meta         struct {
		ModelState json.RawMessage `json:"modelState"`
	} `json:"_meta"`
	Capabilities struct {
		LoadSession         bool            `json:"load_session"`
		SessionCapabilities acpsdk.Meta     `json:"sessionCapabilities"`
		Models              json.RawMessage `json:"models"`
	} `json:"agentCapabilities"`
}

func applyProbeResult(desc *agentdv1.RuntimeDescriptor, level agentdv1.ProbeLevel, raw json.RawMessage) {
	var init acpsdk.InitializeResponse
	var extra probeExtensions
	if json.Unmarshal(raw, &init) != nil || init.ProtocolVersion != acpsdk.ProtocolVersionNumber ||
		json.Unmarshal(raw, &extra) != nil {
		desc.ProbeError = "ACP initialize returned an invalid response"
		return
	}
	agent := init.AgentCapabilities
	applySessionCapabilities(desc.Capabilities, agent)
	desc.Capabilities.SupportsResume = agent.LoadSession || extra.Capabilities.LoadSession || agent.SessionCapabilities.Resume != nil
	desc.Capabilities.SupportsMcpHttp = agent.McpCapabilities.Http
	desc.Capabilities.SupportsSteer = advertisesSteering(init, extra.Capabilities.SessionCapabilities)
	// Authentication methods advertise supported flows without reporting the
	// result of those flows. Keep readiness unknown without account evidence.
	desc.AuthState = agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED
	desc.ProbeError = ""
	if ready, label, known := extra.accountState(); known {
		runtimes.SetProbeAuthentication(desc, ready)
		desc.AccountLabel = label
	}
	if level == agentdv1.ProbeLevel_PROBE_LEVEL_MODELS {
		defaultID := firstNonEmpty(extra.CurrentModel, extra.DefaultModel)
		for _, rawModels := range []json.RawMessage{extra.Models, extra.Capabilities.Models, extra.Meta.ModelState} {
			models, reportedDefault := probeModels(rawModels)
			defaultID = firstNonEmpty(defaultID, reportedDefault)
			if len(desc.Models) == 0 {
				desc.Models = models
			}
		}
		runtimes.SetProbeDefaultModel(desc, defaultID)
	}
}

func (extra probeExtensions) accountState() (bool, string, bool) {
	var account *struct {
		ID, Email, Name, Provider, Type string
		Authenticated                   *bool `json:"authenticated"`
	}
	_ = json.Unmarshal(extra.Account, &account)
	ready := len(extra.AuthMethods) == 0
	known := ready || extra.Account != nil || extra.Authenticated != nil
	label := ""
	if extra.Account != nil {
		ready = account != nil && (account.ID != "" || account.Email != "" ||
			account.Name != "" || account.Provider != "" || account.Type != "")
		if account != nil {
			label = firstNonEmpty(account.Email, account.Name, account.Provider, account.Type)
			if account.Authenticated != nil {
				ready = *account.Authenticated
			}
		}
	}
	if extra.Authenticated != nil {
		ready = *extra.Authenticated
	}
	if !ready && len(extra.AuthMethods) != 0 {
		label = extra.AuthMethods[0].ID
	}
	return ready, label, known
}

type probeModel struct {
	ID               string   `json:"id"`
	ModelID          string   `json:"modelId"`
	Name             string   `json:"name"`
	DisplayName      string   `json:"displayName"`
	ReasoningEfforts []string `json:"reasoningEfforts"`
	ContextWindow    int64    `json:"contextWindow"`
	IsDefault        bool     `json:"isDefault"`
}

func probeModels(raw json.RawMessage) ([]*agentdv1.ModelDescriptor, string) {
	var entries []probeModel
	var defaultID string
	if json.Unmarshal(raw, &entries) != nil {
		var catalog struct {
			AvailableModels []probeModel `json:"availableModels"`
			CurrentModelID  string       `json:"currentModelId"`
			DefaultModel    string       `json:"defaultModel"`
		}
		if json.Unmarshal(raw, &catalog) != nil {
			return nil, ""
		}
		entries = catalog.AvailableModels
		defaultID = firstNonEmpty(catalog.CurrentModelID, catalog.DefaultModel)
	}
	var models []*agentdv1.ModelDescriptor
	seen := make(map[string]bool)
	var flaggedDefault string
	for _, entry := range entries {
		id := firstNonEmpty(entry.ModelID, entry.ID)
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		if entry.IsDefault {
			flaggedDefault = id
		}
		models = append(models, &agentdv1.ModelDescriptor{
			Id: id, DisplayName: firstNonEmpty(entry.DisplayName, entry.Name),
			ReasoningEfforts: entry.ReasoningEfforts, ContextWindow: entry.ContextWindow,
		})
	}
	return models, firstNonEmpty(defaultID, flaggedDefault)
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value = strings.TrimSpace(value); value != "" {
			return value
		}
	}
	return ""
}
