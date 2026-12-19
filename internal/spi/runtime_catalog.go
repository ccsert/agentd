package spi

import (
	"context"
	"errors"
	"strings"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

// normalizeCatalog projects both legacy drivers and current drivers without
// deriving account status from a model result (or vice versa).
func normalizeCatalog(d *pb.RuntimeDescriptor, level pb.ProbeLevel, probeErr, ctxErr error) {
	const (
		none      = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_UNSPECIFIED
		invalid   = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_INVALID_RESPONSE
		missing   = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_NOT_REPORTED
		failed    = pb.ModelCatalogState_MODEL_CATALOG_STATE_FAILED
		partial   = pb.ModelCatalogState_MODEL_CATALOG_STATE_PARTIAL
		available = pb.ModelCatalogState_MODEL_CATALOG_STATE_AVAILABLE
		unknown   = pb.ModelCatalogState_MODEL_CATALOG_STATE_UNKNOWN
	)
	expired := errors.Is(ctxErr, context.DeadlineExceeded) || errors.Is(probeErr, context.DeadlineExceeded)
	if level != pb.ProbeLevel_PROBE_LEVEL_MODELS || (!d.Installed && probeErr == nil && !expired) {
		d.ModelCatalogState = pb.ModelCatalogState_MODEL_CATALOG_STATE_NOT_PROBED
		d.ModelCatalogIssue = none
		d.Models = nil
		return
	}
	if probeErr != nil {
		d.ModelCatalogState = failed
		d.ModelCatalogIssue = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_REQUEST_FAILED
	}
	// A legacy driver cannot distinguish omitted from explicitly empty lists.
	n := len(d.Models)
	valid := d.Models[:0]
	for _, m := range d.Models {
		if strings.TrimSpace(m.GetId()) != "" {
			valid = append(valid, m)
		}
	}
	d.Models = valid
	hasRows := len(valid) != 0
	state, issue := d.ModelCatalogState, d.ModelCatalogIssue
	switch {
	case expired && (state == failed || state == unknown || state == 0):
		state, issue = failed, pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_TIMEOUT
		if hasRows {
			state = partial
		}
	case len(valid) != n:
		state, issue = failed, invalid
		if hasRows {
			state = partial
		}
	case state == pb.ModelCatalogState_MODEL_CATALOG_STATE_UNSPECIFIED:
		state, issue = unknown, missing
		if hasRows {
			state, issue = available, none
		}
	case state == available || state == partial || state == pb.ModelCatalogState_MODEL_CATALOG_STATE_STALE:
		if !hasRows {
			state, issue = failed, invalid
		} else if state == available && issue != none {
			state = partial
		}
	case hasRows:
		state, issue = partial, invalid
	case state == pb.ModelCatalogState_MODEL_CATALOG_STATE_EMPTY ||
		state == pb.ModelCatalogState_MODEL_CATALOG_STATE_UNSUPPORTED ||
		state == pb.ModelCatalogState_MODEL_CATALOG_STATE_NOT_PROBED:
		issue = none
	case state == failed && issue == none:
		issue = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_REQUEST_FAILED
	case state == unknown && issue == none:
		issue = missing
	}
	d.ModelCatalogState, d.ModelCatalogIssue = state, issue
}

func validLocalCatalogPreview(d *pb.RuntimeDescriptor) bool {
	if !d.GetInstalled() || d.GetProbeError() != "" ||
		d.GetModelCatalogState() != pb.ModelCatalogState_MODEL_CATALOG_STATE_PARTIAL ||
		d.GetModelCatalogIssue() != pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_UNSPECIFIED ||
		len(d.Models) == 0 {
		return false
	}
	for _, m := range d.Models {
		if strings.TrimSpace(m.GetId()) == "" {
			return false
		}
	}
	return true
}
