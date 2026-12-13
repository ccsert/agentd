package transport

import (
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestProbeCacheCatalogBoundaries(t *testing.T) {
	const (
		ok      = pb.ModelCatalogState_MODEL_CATALOG_STATE_AVAILABLE
		partial = pb.ModelCatalogState_MODEL_CATALOG_STATE_PARTIAL
		stale   = pb.ModelCatalogState_MODEL_CATALOG_STATE_STALE
		failed  = pb.ModelCatalogState_MODEL_CATALOG_STATE_FAILED
		expired = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_TIMEOUT
	)
	warm := &pb.RuntimeDescriptor{RuntimeId: "fixture", Installed: true, Version: "1", ExecutablePath: "/bin/fixture", Source: "builtin",
		AuthState: pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED, Authenticated: true, AccountLabel: "first", DefaultModel: "old",
		Models: []*pb.ModelDescriptor{{Id: "old"}}, ModelCatalogState: ok, ProbedAt: timestamppb.Now()}
	local := proto.CloneOf(warm)
	local.Models = nil
	local.AccountLabel, local.DefaultModel, local.Authenticated = "", "", false
	local.AuthState = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED
	local.ModelCatalogState = pb.ModelCatalogState_MODEL_CATALOG_STATE_NOT_PROBED
	seed := func() *runtimeProbeCache {
		c := newRuntimeProbeCache(config.Config{HeartbeatProbeLevel: config.HeartbeatProbeLevelModels}, nil)
		c.seed([]*pb.RuntimeDescriptor{warm}, c.desired)
		return c
	}
	miss := proto.CloneOf(warm)
	miss.Models = nil
	miss.DefaultModel = ""
	miss.ModelCatalogState, miss.ModelCatalogIssue = failed, expired
	merge := func(c *runtimeProbeCache, next *pb.RuntimeDescriptor) *pb.RuntimeDescriptor {
		c.runtimes = c.mergeWithPreviousLocked([]*pb.RuntimeDescriptor{next})
		return c.runtimes[0]
	}
	c := seed()
	first := merge(c, miss)
	if first.ModelCatalogState != stale || first.ModelCatalogIssue != expired || len(first.Models) != 1 || first.DefaultModel != "old" || len(miss.Models) != 0 {
		t.Fatalf("first miss: %v", first)
	}
	if c.canReuseLocked(local, first, time.Now()) {
		t.Fatal("stale catalog reused")
	}
	repeat := proto.CloneOf(miss)
	repeat.AuthState = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED
	if got := merge(c, repeat); len(got.Models) != 0 || got.ModelCatalogState != failed {
		t.Fatalf("second miss: %v", got)
	}
	if got := merge(c, warm); !c.canReuseLocked(local, got, time.Now()) {
		t.Fatalf("recovery: %v", got)
	}
	for name, edit := range map[string]func(*pb.RuntimeDescriptor){
		"empty": func(d *pb.RuntimeDescriptor) {
			d.ModelCatalogState, d.ModelCatalogIssue = pb.ModelCatalogState_MODEL_CATALOG_STATE_EMPTY, 0
		},
		"unsupported": func(d *pb.RuntimeDescriptor) {
			d.ModelCatalogState, d.ModelCatalogIssue = pb.ModelCatalogState_MODEL_CATALOG_STATE_UNSUPPORTED, 0
		},
		"sign out": func(d *pb.RuntimeDescriptor) {
			d.AuthState = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNAUTHENTICATED
			d.Authenticated = false
		},
		"path":    func(d *pb.RuntimeDescriptor) { d.ExecutablePath += "-v2" },
		"source":  func(d *pb.RuntimeDescriptor) { d.Source = "plugin" },
		"version": func(d *pb.RuntimeDescriptor) { d.Version = "2" },
		"account": func(d *pb.RuntimeDescriptor) { d.AccountLabel = "second" },
		"default": func(d *pb.RuntimeDescriptor) { d.DefaultModel = "new" },
		"removed": func(d *pb.RuntimeDescriptor) { d.Installed = false },
	} {
		t.Run(name, func(t *testing.T) {
			d := proto.CloneOf(miss)
			edit(d)
			if got := merge(seed(), d); !proto.Equal(d, got) || len(got.Models) != 0 {
				t.Fatalf("crossed boundary: %v", got)
			}
		})
	}
	for _, state := range []pb.ModelCatalogState{ok, partial, stale} {
		d := proto.CloneOf(warm)
		d.ModelCatalogState = state
		d.AuthState = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN
		d.Authenticated = false
		d.Models[0].Id = "new"
		c := seed()
		if c.canReuseLocked(local, d, time.Now()) != (state == ok) {
			t.Fatalf("unexpected reconnect for %v", state)
		}
		if got := merge(c, d); !got.Authenticated || got.Models[0].Id != "new" || got.ModelCatalogState != state {
			t.Fatalf("fresh model lost: %v", got)
		}
	}
}
