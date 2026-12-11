package claude

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/mail"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"time"

	"agentd.dev/agentd/internal/procgroup"
	"agentd.dev/agentd/internal/runtimes"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

const probeInitializeID = "probe-init"

type probeAccount struct {
	TokenSource  string `json:"tokenSource"`
	APIKeySource string `json:"apiKeySource"`
	APIProvider  string `json:"apiProvider"`
	Email        string `json:"email"`
}

func (a probeAccount) label() string {
	if email, err := mail.ParseAddress(a.Email); err == nil && email.Address == a.Email {
		return email.Address
	}
	// Only expose recognized provider and credential-source labels.
	switch a.APIProvider {
	case "firstParty", "bedrock", "vertex", "foundry":
		return a.APIProvider
	}
	for _, source := range []string{a.TokenSource, a.APIKeySource} {
		switch source {
		case "claude.ai", "oauth", "api_key", "ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN":
			return source
		}
	}
	return "Claude Code"
}

type probeModel struct {
	runtimes.ModelContextLimit
	Value         string   `json:"value"`
	ResolvedModel string   `json:"resolvedModel"`
	DisplayName   string   `json:"displayName"`
	Efforts       []string `json:"supportedEffortLevels"`
	IsDefault     bool     `json:"isDefault"`
}

type probeIdentity struct {
	Account      probeAccount    `json:"account"`
	Models       json.RawMessage `json:"models"`
	DefaultModel string          `json:"defaultModel"`
}

func probeInitialize(ctx context.Context, path string, level agentdv1.ProbeLevel, desc *agentdv1.RuntimeDescriptor) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	desc.AuthState = agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED
	desc.ProbeError = "could not start Claude account probe"
	cmd := exec.CommandContext(ctx, path, "-p", "--output-format", "stream-json",
		"--input-format", "stream-json", "--verbose", "--permission-prompts", "none")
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
	defer output.Close()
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

	desc.ProbeError = "Claude initialize handshake failed"
	wire := probeWire{json.NewEncoder(input), bufio.NewReader(output)}
	var identity probeIdentity
	if !wire.call("initialize", probeInitializeID, &identity) || ctx.Err() != nil {
		return
	}
	desc.ProbeError = "Claude local credential status could not be determined"
	if authenticated, known := identity.Account.authentication(); known {
		runtimes.SetProbeAuthentication(desc, authenticated)
	} else if status, known := probeAuthStatus(ctx, path); known {
		runtimes.SetProbeAuthentication(desc, status)
	}
	if desc.Authenticated {
		desc.AccountLabel = identity.Account.label()
	}
	if level == agentdv1.ProbeLevel_PROBE_LEVEL_MODELS {
		models, catalogDefault := probeModels(identity.Models)
		desc.Models = models
		var settings claudeSettings
		var applied string
		if wire.call("get_settings", settingsID, &settings) {
			applied = strings.TrimSpace(settings.Applied.Model)
		}
		if applied != "" {
			var contextUsage struct {
				Model        string
				MaxTokens    int64
				RawMaxTokens int64
			}
			index := slices.IndexFunc(desc.Models, func(model *agentdv1.ModelDescriptor) bool { return model.Id == applied })
			if index < 0 {
				desc.Models = append(desc.Models, &agentdv1.ModelDescriptor{Id: applied})
				index = len(desc.Models) - 1
			}
			if wire.call("get_context_usage", "agentd-context-usage", &contextUsage) && contextUsage.Model == applied {
				if window := cmp.Or(contextUsage.MaxTokens, contextUsage.RawMaxTokens); window > 0 {
					desc.Models[index].ContextWindow = window
				}
			}
		}
		runtimes.SetProbeDefaultModel(desc, cmp.Or(applied, strings.TrimSpace(identity.DefaultModel), catalogDefault))
	}
}

func (a probeAccount) authentication() (authenticated, known bool) {
	for _, source := range []string{a.TokenSource, a.APIKeySource} {
		switch strings.TrimSpace(source) {
		case "claude.ai", "oauth", "api_key", "ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN":
			return true, true
		}
	}
	// Claude can report tokenSource=none even with an auth token in some modes.
	return false, false
}

func probeAuthStatus(ctx context.Context, path string) (authenticated, known bool) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, path, "auth", "status", "--json")
	procgroup.Configure(cmd)
	cmd.Cancel = nil
	cmd.WaitDelay = closeGrace
	var out bytes.Buffer
	cmd.Stdout = &out
	if cmd.Start() != nil {
		return false, false
	}
	if procgroup.Assign(cmd) != nil {
		procgroup.Terminate(cmd, 0)
		_ = cmd.Wait()
		return false, false
	}
	stop := context.AfterFunc(ctx, func() { procgroup.Terminate(cmd, 0) })
	defer stop()
	err := cmd.Wait()
	if err != nil {
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 1 {
			return false, false
		}
	}
	var status struct {
		LoggedIn *bool `json:"loggedIn"`
	}
	if ctx.Err() != nil || json.Unmarshal(out.Bytes(), &status) != nil || status.LoggedIn == nil {
		return false, false
	}
	return *status.LoggedIn, true
}

type probeWire struct {
	input  *json.Encoder
	output *bufio.Reader
}

func (w probeWire) call(subtype, id string, out any) bool {
	if w.input.Encode(newControlRequest(subtype, id)) != nil {
		return false
	}
	for {
		line, tooLarge, err := readLine(w.output)
		if err != nil && err != io.EOF {
			return false
		}
		var frame struct {
			Type     string
			Response controlReply
		}
		if !tooLarge && json.Unmarshal(line, &frame) == nil &&
			frame.Type == "control_response" && frame.Response.RequestID == id {
			return frame.Response.Subtype == "success" && validControlPayload(frame.Response.Payload, out)
		}
		if err == io.EOF {
			return false
		}
	}
}

func probeModels(raw json.RawMessage) ([]*agentdv1.ModelDescriptor, string) {
	var entries []probeModel
	if json.Unmarshal(raw, &entries) != nil {
		return nil, ""
	}
	var defaultID string
	var models []*agentdv1.ModelDescriptor
	byID := map[string]*agentdv1.ModelDescriptor{}
	for _, entry := range entries {
		value := strings.TrimSpace(entry.Value)
		resolved := strings.TrimSpace(entry.ResolvedModel)
		id := cmp.Or(value, resolved)
		if value == "default" {
			id = cmp.Or(resolved, value)
		}
		if id == "" {
			continue
		}
		if entry.IsDefault || value == "default" {
			defaultID = id
		}
		model := byID[id]
		if model == nil {
			model = &agentdv1.ModelDescriptor{Id: id}
			byID[id] = model
			models = append(models, model)
		}
		if model.DisplayName == "" {
			model.DisplayName = entry.DisplayName
		}
		if model.ContextWindow == 0 {
			model.ContextWindow = entry.ContextTokens()
		}
		for _, effort := range entry.Efforts {
			if effort = strings.TrimSpace(effort); effort != "" && !slices.Contains(model.ReasoningEfforts, effort) {
				model.ReasoningEfforts = append(model.ReasoningEfforts, effort)
			}
		}
	}
	return models, defaultID
}
