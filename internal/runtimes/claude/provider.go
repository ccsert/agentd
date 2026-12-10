package claude

import (
	"maps"
	"slices"
	"strings"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func providerEnvironment(req spi.OpenRequest) ([]string, error) {
	mp := req.Spec.GetModelProvider()
	baseURL := strings.TrimSpace(mp.GetBaseUrl())
	if baseURL == "" {
		return nil, nil
	}
	switch mp.GetWireApi() {
	case pb.ModelWireAPI_MODEL_WIRE_API_UNSPECIFIED, pb.ModelWireAPI_MODEL_WIRE_API_ANTHROPIC_MESSAGES:
	default:
		return nil, &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: "Claude only supports the Anthropic Messages API"}
	}
	key := mp.GetApiKey()
	if req.Host != nil && key != "" {
		req.Host.RegisterSecret(key)
	}
	var headers []string
	for _, name := range slices.Sorted(maps.Keys(mp.GetHeaders())) {
		value := mp.GetHeaders()[name]
		if req.Host != nil && value != "" {
			req.Host.RegisterSecret(value)
		}
		if name == "" || strings.ContainsAny(name, " \t:\r\n\x00") || strings.ContainsAny(value, "\r\n\x00") {
			return nil, &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: "invalid Claude provider header"}
		}
		headers = append(headers, name+": "+value)
	}
	baseURL = strings.TrimSuffix(strings.TrimRight(baseURL, "/"), "/v1")
	return []string{
		"ANTHROPIC_BASE_URL=" + baseURL,
		"ANTHROPIC_API_KEY=" + key,
		"ANTHROPIC_AUTH_TOKEN=" + key,
		"CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1",
		"ANTHROPIC_CUSTOM_HEADERS=" + strings.Join(headers, "\n"),
	}, nil
}
