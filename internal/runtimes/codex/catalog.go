package codex

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"
	"unicode"

	"agentd.dev/agentd/internal/runtimes"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

const modelPageLimit = 16

type catalogEntry struct {
	runtimes.ModelContextLimit
	Tiers []struct {
		ID string `json:"id"`
	} `json:"serviceTiers"`
	Speeds      []string `json:"additionalSpeedTiers"`
	ID          string   `json:"id"`
	Model       string   `json:"model"`
	DisplayName string   `json:"displayName"`
	IsDefault   bool     `json:"isDefault"`
	Efforts     []struct {
		Effort string `json:"reasoningEffort"`
	} `json:"supportedReasoningEfforts"`
}

type catalogResult struct {
	models    []*pb.ModelDescriptor
	defaultID string
	seen      map[string]bool
}

// Decode entries independently: a malformed row must not discard other
// models from that page, nor can an invalid list become an empty catalog.
func (r *catalogResult) add(raw json.RawMessage) bool {
	var entry catalogEntry
	if err := json.Unmarshal(raw, &entry); err != nil {
		return false
	}
	id := cmp.Or(strings.TrimSpace(entry.Model), strings.TrimSpace(entry.ID))
	if id == "" || strings.IndexFunc(id, unicode.IsControl) >= 0 {
		return false
	}
	if entry.IsDefault {
		r.defaultID = id
	}
	if r.seen[id] {
		return true
	}
	r.seen[id] = true
	model := &pb.ModelDescriptor{Id: id, DisplayName: entry.DisplayName, ContextWindow: entry.ContextTokens()}
	for _, tier := range entry.Tiers {
		if tier.ID == "priority" {
			model.SupportsPriority = true
		}
	}
	if len(entry.Tiers) == 0 && slices.Contains(entry.Speeds, "fast") {
		model.SupportsPriority = true
	}
	for _, effort := range entry.Efforts {
		if value := strings.TrimSpace(effort.Effort); value != "" {
			model.ReasoningEfforts = append(model.ReasoningEfforts, value)
		}
	}
	r.models = append(r.models, model)
	return true
}

func catalogError(err error) pb.ModelCatalogIssue {
	var invalid *json.UnmarshalTypeError
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_TIMEOUT
	case errors.Is(err, errResponseTooLarge):
		return pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_TRUNCATED
	case errors.Is(err, errMissingResult), errors.As(err, &invalid):
		return pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_INVALID_RESPONSE
	default:
		return pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_REQUEST_FAILED
	}
}

func (s *session) probeModels(ctx context.Context, desc *pb.RuntimeDescriptor) string {
	result := catalogResult{seen: make(map[string]bool)}
	issue := pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_UNSPECIFIED
	seen := make(map[string]bool)
	cursor := ""
pages:
	for pageIndex := range modelPageLimit {
		if err := ctx.Err(); err != nil {
			issue = catalogError(err)
			break
		}
		var page struct {
			Data       []json.RawMessage `json:"data"`
			NextCursor json.RawMessage   `json:"nextCursor"`
		}
		err := s.call(ctx, "model/list", struct {
			Cursor string `json:"cursor,omitempty"`
		}{cursor}, &page)
		if err != nil {
			var rpc *rpcError
			if pageIndex == 0 && errors.As(err, &rpc) && rpc.Code == -32601 {
				runtimes.SetCatalog(desc, pb.ModelCatalogState_MODEL_CATALOG_STATE_UNSUPPORTED, 0)
				return ""
			}
			issue = catalogError(err)
			break
		}
		if page.Data == nil {
			issue = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_INVALID_RESPONSE
			break
		}
		for _, raw := range page.Data {
			if err := ctx.Err(); err != nil {
				issue = catalogError(err)
				break pages
			}
			if !result.add(raw) {
				issue = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_INVALID_RESPONSE
			}
		}
		var next string
		if (len(page.NextCursor) > 0 && json.Unmarshal(page.NextCursor, &next) != nil) ||
			(next != "" && strings.TrimSpace(next) == "") {
			issue = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_INVALID_RESPONSE
			break
		}
		if next == "" {
			break
		}
		if seen[next] || pageIndex+1 == modelPageLimit {
			issue = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_TRUNCATED
			break
		}
		seen[next] = true
		cursor = next
	}
	desc.Models = result.models
	switch {
	case issue != 0 && len(desc.Models) == 0:
		runtimes.SetCatalog(desc, pb.ModelCatalogState_MODEL_CATALOG_STATE_FAILED, issue)
	case issue != 0:
		runtimes.SetCatalog(desc, pb.ModelCatalogState_MODEL_CATALOG_STATE_PARTIAL, issue)
	case len(desc.Models) == 0:
		runtimes.SetCatalog(desc, pb.ModelCatalogState_MODEL_CATALOG_STATE_EMPTY, 0)
	default:
		runtimes.SetCatalog(desc, pb.ModelCatalogState_MODEL_CATALOG_STATE_AVAILABLE, 0)
	}
	return result.defaultID
}

func (s *session) readCatalog(ctx context.Context, desc *pb.RuntimeDescriptor) {
	modelsCtx, cancel := context.WithTimeout(ctx, 6*time.Second)
	catalogDefault := s.probeModels(modelsCtx, desc)
	cancel()
	// A selected model is an independent preference, not proof that the
	// model is in the catalog or that the account is logged in.
	var config struct {
		Config struct {
			Model         string `json:"model"`
			ContextWindow int64  `json:"model_context_window"`
		} `json:"config"`
	}
	var selected string
	if ctx.Err() == nil {
		configCtx, cancelConfig := context.WithTimeout(ctx, 2*time.Second)
		if s.call(configCtx, "config/read", struct{}{}, &config) == nil {
			selected = strings.TrimSpace(config.Config.Model)
		}
		cancelConfig()
	}
	if selected != "" && config.Config.ContextWindow > 0 {
		for _, m := range desc.Models {
			if m.Id == selected {
				m.ContextWindow = config.Config.ContextWindow
			}
		}
	}
	runtimes.SetProbeDefaultModel(desc, cmp.Or(selected, catalogDefault))
}
