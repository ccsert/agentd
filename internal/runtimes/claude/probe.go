package claude

import (
	"bufio"
	"cmp"
	"context"
	"encoding/json"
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
	TokenSource string `json:"tokenSource"`
	APIProvider string `json:"apiProvider"`
	Email       string `json:"email"`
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
	switch a.TokenSource {
	case "claude.ai", "oauth", "api_key", "ANTHROPIC_API_KEY", "CLAUDE_CODE_OAUTH_TOKEN":
		return a.TokenSource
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
	if json.NewEncoder(input).Encode(newControlRequest("initialize", probeInitializeID)) != nil {
		return
	}
	identity := readProbeIdentity(output)
	if identity == nil || ctx.Err() != nil {
		return
	}
	source := strings.TrimSpace(identity.Account.TokenSource)
	runtimes.SetProbeAuthentication(desc, source != "" && !strings.EqualFold(source, "none"))
	if desc.Authenticated {
		desc.AccountLabel = identity.Account.label()
	}
	if level == agentdv1.ProbeLevel_PROBE_LEVEL_MODELS {
		models, catalogDefault := probeModels(identity.Models)
		desc.Models = models
		runtimes.SetProbeDefaultModel(desc, cmp.Or(strings.TrimSpace(identity.DefaultModel), catalogDefault))
	}
}

func readProbeIdentity(output io.Reader) *probeIdentity {
	reader := bufio.NewReader(output)
	for {
		line, tooLarge, err := readLine(reader)
		if err != nil && err != io.EOF {
			return nil
		}
		var frame struct {
			Type     string `json:"type"`
			Response struct {
				RequestID string         `json:"request_id"`
				Subtype   string         `json:"subtype"`
				Payload   *probeIdentity `json:"response"`
			} `json:"response"`
		}
		if !tooLarge && json.Unmarshal(line, &frame) == nil &&
			frame.Type == "control_response" && frame.Response.RequestID == probeInitializeID {
			if frame.Response.Subtype == "success" {
				return frame.Response.Payload
			}
			return nil
		}
		if err == io.EOF {
			return nil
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
