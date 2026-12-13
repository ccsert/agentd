package pi

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"agentd.dev/agentd/internal/runtimes"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func probeModels(ctx context.Context, s *session, desc *pb.RuntimeDescriptor) {
	const failed = pb.ModelCatalogState_MODEL_CATALOG_STATE_FAILED
	const invalid = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_INVALID_RESPONSE
	var data json.RawMessage
	if err := s.call(ctx, request{Type: "get_available_models"}, nil, &data); err != nil {
		issue := pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_REQUEST_FAILED
		if errors.Is(err, context.DeadlineExceeded) {
			issue = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_TIMEOUT
		}
		runtimes.SetCatalog(desc, failed, issue)
		return
	}

	var result struct{ Models json.RawMessage }
	if len(data) > 0 && (data[0] != '{' || json.Unmarshal(data, &result) != nil) {
		runtimes.SetCatalog(desc, failed, invalid)
		return
	}
	if len(result.Models) == 0 {
		runtimes.SetCatalog(desc, failed, pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_NOT_REPORTED)
		return
	}
	var entries []json.RawMessage
	if json.Unmarshal(result.Models, &entries) != nil || entries == nil {
		runtimes.SetCatalog(desc, failed, invalid)
		return
	}
	if len(entries) == 0 {
		runtimes.SetCatalog(desc, pb.ModelCatalogState_MODEL_CATALOG_STATE_EMPTY, pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_UNSPECIFIED)
		return
	}

	for _, raw := range entries {
		var model modelInfo
		if json.Unmarshal(raw, &model) != nil {
			continue
		}
		model.ID, model.Provider = strings.TrimSpace(model.ID), strings.TrimSpace(model.Provider)
		if model.ID == "" || model.ID == "unknown" || model.Provider == "unknown" {
			continue
		}
		desc.Models = append(desc.Models, &pb.ModelDescriptor{
			Id: model.qualifiedID(), DisplayName: model.Name, ContextWindow: model.ContextWindow,
		})
	}
	switch {
	case len(desc.Models) == 0:
		runtimes.SetCatalog(desc, failed, invalid)
	case len(desc.Models) < len(entries):
		runtimes.SetCatalog(desc, pb.ModelCatalogState_MODEL_CATALOG_STATE_PARTIAL, invalid)
	default:
		runtimes.SetCatalog(desc, pb.ModelCatalogState_MODEL_CATALOG_STATE_AVAILABLE, pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_UNSPECIFIED)
	}
}
