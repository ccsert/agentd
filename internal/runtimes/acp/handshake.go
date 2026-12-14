package acp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	acpsdk "github.com/coder/acp-go-sdk"
)

type handshake struct {
	acpsdk.InitializeResponse
	extra        probeExtensions
	sessionHints acpsdk.Meta
}

type unsupportedVersion acpsdk.ProtocolVersion

func (version unsupportedVersion) Error() string {
	return fmt.Sprintf("unsupported ACP protocol version %d", version)
}

func (c sessionConn) Initialize(ctx context.Context, version string, caps *acpsdk.ClientCapabilities) (handshake, error) {
	// Preserve the explicit empty capabilities object for agents expecting it.
	capabilities := json.RawMessage(`{}`)
	if caps != nil {
		data, err := json.Marshal(caps)
		if err != nil {
			return handshake{}, err
		}
		capabilities = data
	}
	request := struct {
		ProtocolVersion    acpsdk.ProtocolVersion `json:"protocolVersion"`
		ClientInfo         acpsdk.Implementation  `json:"clientInfo"`
		ClientCapabilities json.RawMessage        `json:"clientCapabilities"`
	}{acpsdk.ProtocolVersionNumber, acpsdk.Implementation{Name: "agentd", Version: version}, capabilities}
	// Retain extension fields the generated SDK types do not model.
	raw, err := callSession[json.RawMessage](ctx, c, acpsdk.AgentMethodInitialize, request)
	if err != nil {
		return handshake{}, err
	}
	return parseHandshake(raw)
}

func parseHandshake(raw json.RawMessage) (handshake, error) {
	var init handshake
	var aliases struct {
		Capabilities struct {
			LoadSession  bool        `json:"load_session"`
			SessionHints acpsdk.Meta `json:"sessionCapabilities"`
		} `json:"agentCapabilities"`
	}
	if json.Unmarshal(raw, &init.InitializeResponse) != nil {
		return handshake{}, errors.New("invalid ACP initialize response")
	}
	if init.ProtocolVersion != acpsdk.ProtocolVersionNumber {
		return handshake{}, unsupportedVersion(init.ProtocolVersion)
	}
	// A malformed vendor account/catalog extension must not block session setup.
	_ = json.Unmarshal(raw, &init.extra)
	_ = json.Unmarshal(raw, &aliases)
	init.AgentCapabilities.LoadSession = init.AgentCapabilities.LoadSession || aliases.Capabilities.LoadSession
	init.sessionHints = aliases.Capabilities.SessionHints
	return init, nil
}

func (d *Driver) applyHandshake(caps *pb.RuntimeCapabilities, init handshake) {
	agent := init.AgentCapabilities
	caps.SupportsResume = agent.LoadSession || agent.SessionCapabilities.Resume != nil
	caps.SupportsFork = agent.SessionCapabilities.Fork != nil
	caps.SupportsSessionList = agent.SessionCapabilities.List != nil || d.hasNativeSessionList(init)
	caps.SupportsImageInput = agent.PromptCapabilities.Image
	caps.SupportsMcpHttp = !d.spec.DisableMCP && agent.McpCapabilities.Http
	caps.SupportsSteer = advertisesSteering(init.InitializeResponse, init.sessionHints)
}

const steeringMethod = "_session/steering"

func advertisesSteering(init acpsdk.InitializeResponse, sessionHints ...acpsdk.Meta) bool {
	metadata := []acpsdk.Meta{init.AgentCapabilities.SessionCapabilities.Meta, init.AgentCapabilities.Meta, init.Meta}
	for _, meta := range append(metadata, sessionHints...) {
		for _, key := range []string{steeringMethod, "steering", "supportsSteer"} {
			raw := meta[key]
			if len(raw) == 0 {
				continue
			}
			var supported *bool
			if json.Unmarshal(raw, &supported) == nil && supported != nil {
				return *supported
			}
			var capability struct {
				Supported *bool `json:"supported"`
			}
			if json.Unmarshal(raw, &capability) == nil && capability.Supported != nil {
				return *capability.Supported
			}
		}
	}
	return false
}
