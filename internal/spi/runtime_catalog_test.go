package spi

import (
	"context"
	"errors"
	"testing"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestProbeCatalogProjection(t *testing.T) {
	const (
		models     = pb.ProbeLevel_PROBE_LEVEL_MODELS
		notProbed  = pb.ModelCatalogState_MODEL_CATALOG_STATE_NOT_PROBED
		available  = pb.ModelCatalogState_MODEL_CATALOG_STATE_AVAILABLE
		unknown    = pb.ModelCatalogState_MODEL_CATALOG_STATE_UNKNOWN
		empty      = pb.ModelCatalogState_MODEL_CATALOG_STATE_EMPTY
		failed     = pb.ModelCatalogState_MODEL_CATALOG_STATE_FAILED
		partial    = pb.ModelCatalogState_MODEL_CATALOG_STATE_PARTIAL
		unreported = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_NOT_REPORTED
		invalid    = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_INVALID_RESPONSE
	)
	for _, tc := range []struct {
		name  string
		level pb.ProbeLevel
		given pb.ModelCatalogState
		rows  []string
		want  pb.ModelCatalogState
		issue pb.ModelCatalogIssue
		count int
	}{
		{"local", pb.ProbeLevel_PROBE_LEVEL_LOCAL, available, []string{"a"}, notProbed, 0, 0},
		{"account", pb.ProbeLevel_PROBE_LEVEL_ACCOUNT, available, []string{"a"}, notProbed, 0, 0},
		{"missing", models, 0, nil, notProbed, 0, 0},
		{"legacy", models, 0, []string{"a"}, available, 0, 1},
		{"legacy absent", models, 0, nil, unknown, unreported, 0},
		{"explicit empty", models, empty, nil, empty, 0, 0},
		{"invalid", models, available, nil, failed, invalid, 0},
		{"invalid ID", models, available, []string{" "}, failed, invalid, 0},
		{"mixed", models, available, []string{" ", "b"}, partial, invalid, 1},
		{"conflict", models, empty, []string{"b"}, partial, invalid, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := NewRuntimeRegistry()
			src := &pb.RuntimeDescriptor{RuntimeId: "test", ProbedAt: timestamppb.Now(), Installed: tc.name != "missing",
				AuthState: pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN, ModelCatalogState: tc.given, DefaultModel: "default"}
			for _, id := range tc.rows {
				src.Models = append(src.Models, &pb.ModelDescriptor{Id: id})
			}
			original := proto.CloneOf(src)
			r.MustRegister(&registryDriver{id: "test", desc: src})
			got, err := r.ProbeHeartbeat(t.Context(), tc.level, "test")
			if err != nil || got.ModelCatalogState != tc.want || got.ModelCatalogIssue != tc.issue || len(got.Models) != tc.count ||
				got.AuthState != src.AuthState || got.DefaultModel != "default" {
				t.Fatalf("got %v, %v", got, err)
			}
			if len(got.Models) > 0 {
				got.Models[0].Id = "mutated"
			}
			if !proto.Equal(src, original) {
				t.Fatalf("driver descriptor changed: %v", src)
			}
		})
	}
}

type timedProbeDriver struct {
	registryDriver
	budget time.Duration
	wait   bool
}

func (d *timedProbeDriver) Probe(ctx context.Context, _ pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	deadline, ok := ctx.Deadline()
	if !ok {
		return nil, errors.New("missing deadline")
	}
	d.budget = time.Until(deadline)
	if d.wait {
		<-ctx.Done()
	}
	return d.desc, d.err
}

func TestRuntimeProbeDeadlines(t *testing.T) {
	const level = pb.ProbeLevel_PROBE_LEVEL_MODELS
	r := NewRuntimeRegistry()
	d := &timedProbeDriver{registryDriver: registryDriver{id: "fixture", desc: &pb.RuntimeDescriptor{RuntimeId: "fixture", Installed: true, Authenticated: true}}}
	r.MustRegister(d)
	if _, err := r.ProbeAll(t.Context(), level, nil); err != nil || d.budget > 40*time.Second || d.budget < 39*time.Second {
		t.Fatalf("manual budget %v %v", d.budget, err)
	}
	if _, err := r.ProbeHeartbeat(t.Context(), level, d.id); err != nil || d.budget > 14*time.Second || d.budget < 13*time.Second {
		t.Fatalf("heartbeat budget %v %v", d.budget, err)
	}
	d.wait = true
	got, err := r.probeAll(t.Context(), level, nil, 10*time.Millisecond)
	if err != nil || len(got) != 1 || got[0].AuthState != pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED ||
		got[0].ModelCatalogState != pb.ModelCatalogState_MODEL_CATALOG_STATE_FAILED || got[0].ModelCatalogIssue != pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_TIMEOUT {
		t.Fatalf("deadline lost auth or catalog state: %v, %v", got, err)
	}
	d.wait = false
	d.err = context.DeadlineExceeded
	row, err := r.ProbeHeartbeat(t.Context(), level, d.id)
	if err != nil || row.AuthState != pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED || row.ModelCatalogIssue != pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_TIMEOUT {
		t.Fatalf("deadline: %v %v", row, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if row, err = r.ProbeHeartbeat(ctx, level, d.id); !errors.Is(err, context.Canceled) || row != nil {
		t.Fatalf("cancel: %v %v", row, err)
	}
	if len(r.probeSlots) != 0 {
		t.Fatal("leaked probe slot")
	}
}
