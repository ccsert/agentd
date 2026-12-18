package local

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
)

// Runtimes lists installed runtimes without probing accounts or models.
// Partial results are usable even when another driver failed.
func (h *Host) Runtimes(ctx context.Context) ([]*pb.RuntimeDescriptor, error) {
	var rows []*pb.RuntimeDescriptor
	err := h.Discover(ctx, func(d *pb.RuntimeDescriptor) error {
		rows = append(rows, d)
		return nil
	})
	slices.SortFunc(rows, func(a, b *pb.RuntimeDescriptor) int { return strings.Compare(a.RuntimeId, b.RuntimeId) })
	return rows, err
}

// Discover emits installed runtimes as they become available. Missing
// executables are normal. Probe failures are reported after usable results.
func (h *Host) Discover(ctx context.Context, visit func(*pb.RuntimeDescriptor) error) error {
	if visit == nil {
		return errors.New("runtime visitor is required")
	}
	var failures []error
	emit := func(d *pb.RuntimeDescriptor) error {
		if d.GetProbeError() != "" || d.GetAuthState() == pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED {
			failures = append(failures, fmt.Errorf("%s: local probe failed (%s)", d.GetRuntimeId(), d.GetProbeError()))
		}
		if d.GetInstalled() && strings.TrimSpace(d.GetRuntimeId()) != "" {
			return visit(d)
		}
		return nil
	}
	const level = pb.ProbeLevel_PROBE_LEVEL_LOCAL
	received := false
	err := h.Probes(ctx, &pb.StreamRuntimeProbesRequest{Level: level, MaxAgeSeconds: 10}, func(row *pb.StreamRuntimeProbesResponse) error {
		received = true
		return emit(row.GetRuntime())
	})
	// Older daemons expose only the unary method. Never replay a partially
	// delivered stream or mistake a visitor error for a missing method.
	if !received && connect.CodeOf(err) == connect.CodeUnimplemented {
		res, e := h.Client.ProbeRuntimes(ctx, connect.NewRequest(&pb.ProbeRuntimesRequest{Level: level}))
		if e != nil {
			return e
		}
		for _, d := range res.Msg.GetRuntimes() {
			if e := emit(d); e != nil {
				return e
			}
		}
		err = nil
	}
	if err != nil {
		return err
	}
	return errors.Join(failures...)
}

// Models requests exactly one catalog. The descriptor retains per-model
// reasoning efforts, default selection, auth state and catalog completeness.
func (h *Host) Models(ctx context.Context, runtime string) (*pb.RuntimeDescriptor, error) {
	id := strings.TrimSpace(runtime)
	if id == "" {
		return nil, ErrRuntimeRequired
	}
	resp, err := h.Client.ProbeRuntimes(ctx, connect.NewRequest(&pb.ProbeRuntimesRequest{
		Level: pb.ProbeLevel_PROBE_LEVEL_MODELS, RuntimeIds: []string{id}, MaxAgeSeconds: 30,
	}))
	if err != nil {
		return nil, err
	}
	for _, d := range resp.Msg.GetRuntimes() {
		if d.GetRuntimeId() != id {
			continue
		}
		if d.GetProbeError() != "" || d.GetModelCatalogState() == pb.ModelCatalogState_MODEL_CATALOG_STATE_FAILED || d.GetAuthState() == pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED {
			return d, fmt.Errorf("%s: model probe failed (%s): %s", id, d.GetModelCatalogIssue(), d.GetProbeError())
		}
		if !d.GetInstalled() {
			return d, fmt.Errorf("%w: %s", ErrRuntimeUnavailable, id)
		}
		return d, nil
	}
	return nil, fmt.Errorf("%w: %s", ErrRuntimeUnavailable, id)
}
