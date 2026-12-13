package acp

import (
	"bytes"
	"encoding/json"
	"strings"

	"agentd.dev/agentd/internal/runtimes"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

const (
	invalidCatalog = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_INVALID_RESPONSE
	missingCatalog = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_NOT_REPORTED
)

// Clients may put a catalog in one or several initialize extensions. A
// selected model or capability by itself does not report an empty catalog.
func (extra probeExtensions) catalog() discovery {
	result := discovery{defaultModel: firstNonEmpty(extra.CurrentModel, extra.DefaultModel), issue: missingCatalog}
	seen := make(map[string]bool)
	for _, raw := range []json.RawMessage{extra.Models, extra.Capabilities.Models, extra.Meta.ModelState} {
		if len(raw) == 0 {
			continue
		}
		if raw[0] == '{' {
			var nested struct {
				AvailableModels json.RawMessage `json:"availableModels"`
				CurrentModelID  string          `json:"currentModelId"`
				DefaultModel    string          `json:"defaultModel"`
			}
			if json.Unmarshal(raw, &nested) != nil {
				result.issue = invalidCatalog
			}
			result.defaultModel = firstNonEmpty(result.defaultModel, nested.CurrentModelID, nested.DefaultModel)
			raw = nested.AvailableModels
			if len(raw) == 0 {
				continue
			}
		}
		result.readModels(raw, seen)
	}
	return result
}

// Decode entries independently so one malformed entry cannot erase valid
// peer models, context limits or the separately verified account.
func (result *discovery) readModels(raw []byte, seen map[string]bool) {
	var entries []json.RawMessage
	if json.Unmarshal(raw, &entries) != nil || entries == nil {
		result.issue = invalidCatalog
		return
	}
	result.listed = true
	if result.issue == missingCatalog {
		result.issue = 0
	}
	for _, entry := range entries {
		var model struct {
			probeModel
			ContextLimits struct {
				InputTokens int64 `json:"inputTokens"`
			} `json:"contextLimits"`
		}
		err := json.Unmarshal(entry, &model)
		id := firstNonEmpty(model.ModelID, model.ID)
		if err != nil || id == "" || strings.ContainsAny(id, "\r\n\t") {
			result.issue = invalidCatalog
			continue
		}
		limit := model.ContextTokens()
		if model.ContextLimits.InputTokens > 0 {
			limit = model.ContextLimits.InputTokens
		}
		result.models = appendNativeModel(result.models, seen, &pb.ModelDescriptor{
			Id: id, DisplayName: firstNonEmpty(model.DisplayName, model.Name),
			ContextWindow: limit, ReasoningEfforts: model.ReasoningEfforts,
		})
		if model.IsDefault && result.defaultModel == "" {
			result.defaultModel = id
		}
	}
}

// A successful native catalog fills a missing ACP extension, but it must not
// hide a failed handshake (and vice versa). Only an explicit list can be empty.
func (result discovery) setCatalog(desc *pb.RuntimeDescriptor) {
	if !result.listed && len(result.models) == 0 && result.issue == 0 {
		return
	}
	issue := result.issue
	if previous := desc.GetModelCatalogIssue(); previous != 0 && previous != missingCatalog {
		issue = previous
	}
	if issue == missingCatalog && (len(desc.Models) > 0 || desc.ModelCatalogState == pb.ModelCatalogState_MODEL_CATALOG_STATE_EMPTY) {
		issue = 0
	}
	var state pb.ModelCatalogState
	switch {
	case len(desc.Models) > 0:
		state = pb.ModelCatalogState_MODEL_CATALOG_STATE_AVAILABLE
		if issue != 0 || (result.fromConfig && desc.GetModelCatalogState() != pb.ModelCatalogState_MODEL_CATALOG_STATE_AVAILABLE) {
			state = pb.ModelCatalogState_MODEL_CATALOG_STATE_PARTIAL
		}
	case issue == missingCatalog:
		state = pb.ModelCatalogState_MODEL_CATALOG_STATE_UNKNOWN
	case issue != 0:
		state = pb.ModelCatalogState_MODEL_CATALOG_STATE_FAILED
	default:
		state = pb.ModelCatalogState_MODEL_CATALOG_STATE_EMPTY
	}
	runtimes.SetCatalog(desc, state, issue)
}

// Native discovery can try different CLI versions. Prefer a valid response
// and retain a more specific failure if no variant works.
type nativeReply struct {
	raw   []byte
	issue pb.ModelCatalogIssue
}

func (r nativeReply) failure() pb.ModelCatalogIssue {
	if r.issue != 0 {
		return r.issue
	}
	if len(bytes.TrimSpace(r.raw)) == 0 {
		return invalidCatalog
	}
	return 0
}

func (result *discovery) noteFailure(issue pb.ModelCatalogIssue) {
	if result.issue == 0 || result.issue == pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_REQUEST_FAILED ||
		issue == pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_TIMEOUT {
		result.issue = issue
	}
}
