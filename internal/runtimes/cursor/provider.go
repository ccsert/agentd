package cursor

import (
	"strings"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func providerEnvironment(req spi.OpenRequest) ([]string, error) {
	mp := req.Spec.GetModelProvider()
	if len(mp.GetHeaders()) != 0 {
		return nil, unsupported("cursor runtime does not support custom model_provider headers")
	}
	baseURL := strings.TrimSpace(mp.GetBaseUrl())
	if baseURL == "" {
		return nil, nil
	}
	key := mp.GetApiKey()
	if req.Host != nil {
		if key != "" {
			req.Host.RegisterSecret(key)
		}
	}
	switch mp.GetWireApi() {
	case pb.ModelWireAPI_MODEL_WIRE_API_ANTHROPIC_MESSAGES:
		url := strings.TrimSuffix(strings.TrimRight(baseURL, "/"), "/v1")
		return []string{"ANTHROPIC_BASE_URL=" + url, "ANTHROPIC_API_KEY=" + key, "ANTHROPIC_AUTH_TOKEN=" + key}, nil
	case pb.ModelWireAPI_MODEL_WIRE_API_UNSPECIFIED, pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_CHAT, pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_RESPONSES:
		return []string{"OPENAI_BASE_URL=" + baseURL, "OPENAI_API_KEY=" + key}, nil
	default:
		return nil, unsupported("Cursor does not support model wire API " + mp.GetWireApi().String())
	}
}
