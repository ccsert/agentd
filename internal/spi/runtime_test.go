package spi

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type registryDriver struct {
	RuntimeDriver
	id   string
	desc *pb.RuntimeDescriptor
	err  error
}

func (d *registryDriver) ID() string              { return d.id }
func (*registryDriver) Family() pb.ProtocolFamily { return pb.ProtocolFamily_PROTOCOL_FAMILY_PLUGIN }
func (*registryDriver) Source() string            { return "test" }
func (d *registryDriver) Probe(context.Context, pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	return d.desc, d.err
}

func TestRuntimeRegistryUpsertAndUnregister(t *testing.T) {
	r := NewRuntimeRegistry()
	first, second := &registryDriver{id: "fixture"}, &registryDriver{id: "fixture"}
	r.MustRegister(first)
	if err := r.Register(second); err == nil {
		t.Fatal("duplicate register succeeded")
	}
	if err := r.Upsert(second); err != nil {
		t.Fatal(err)
	}
	if got, ok := r.Get("fixture"); !ok || got != second {
		t.Fatal("upsert did not replace driver")
	}
	if !r.Unregister("fixture") || r.Unregister("fixture") || len(r.IDs()) != 0 {
		t.Fatal("unregister did not remove driver")
	}
	if err := r.Upsert(first); err != nil {
		t.Fatal(err)
	}
	if r.Upsert(nil) == nil || r.Upsert(&registryDriver{}) == nil {
		t.Fatal("accepted a driver without an ID")
	}
}

func TestProbeAllNormalizesReadiness(t *testing.T) {
	const (
		local           = pb.ProbeLevel_PROBE_LEVEL_LOCAL
		account         = pb.ProbeLevel_PROBE_LEVEL_ACCOUNT
		notProbed       = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED
		authenticated   = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED
		unauthenticated = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNAUTHENTICATED
		failed          = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED
	)
	stamped := &timestamppb.Timestamp{Seconds: 123}
	for _, tc := range []struct {
		name    string
		level   pb.ProbeLevel
		desc    *pb.RuntimeDescriptor
		err     error
		want    pb.RuntimeAuthState
		message string
	}{
		{name: "local", level: local, desc: &pb.RuntimeDescriptor{Installed: true}, want: notProbed},
		{name: "unspecified defaults to local", desc: &pb.RuntimeDescriptor{Installed: true}, want: notProbed},
		{name: "missing", level: account, desc: &pb.RuntimeDescriptor{}, want: notProbed},
		{name: "authenticated", level: account, desc: &pb.RuntimeDescriptor{Installed: true, Authenticated: true}, want: authenticated},
		{name: "unauthenticated", level: account, desc: &pb.RuntimeDescriptor{Installed: true}, want: unauthenticated},
		{name: "unsupported", level: account, desc: &pb.RuntimeDescriptor{Installed: true, AuthState: notProbed}, want: notProbed},
		{name: "explicit failure", level: account, desc: &pb.RuntimeDescriptor{Installed: true, AuthState: failed, ProbeError: "handshake failed", ProbedAt: stamped}, want: failed, message: "handshake failed"},
		{name: "error", level: account, err: errors.New("fixture failure"), want: failed, message: "fixture failure"},
		{name: "missing descriptor", level: account, want: failed, message: "runtime probe returned no descriptor"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := NewRuntimeRegistry()
			r.MustRegister(&registryDriver{id: "fixture", desc: tc.desc, err: tc.err})
			descs, err := r.ProbeAll(t.Context(), tc.level, nil)
			if err != nil || len(descs) != 1 {
				t.Fatalf("ProbeAll = %v, %v", descs, err)
			}
			got := descs[0]
			if got.GetAuthState() != tc.want || got.GetProbeError() != tc.message || !got.GetProbedAt().IsValid() {
				t.Fatalf("unexpected readiness: %v", got)
			}
			if tc.desc.GetProbedAt() == stamped && got.GetProbedAt().GetSeconds() != stamped.Seconds {
				t.Fatalf("driver timestamp replaced: %v", got)
			}
		})
	}
}

type barrierProbeDriver struct {
	RuntimeDriver
	id      string
	entered chan struct{}
	release <-chan struct{}
}

func (d *barrierProbeDriver) ID() string                { return d.id }
func (d *barrierProbeDriver) Family() pb.ProtocolFamily { return pb.ProtocolFamily_PROTOCOL_FAMILY_ACP }
func (d *barrierProbeDriver) Source() string            { return "test" }
func (d *barrierProbeDriver) Probe(ctx context.Context, _ pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	d.entered <- struct{}{}
	select {
	case <-d.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return &pb.RuntimeDescriptor{RuntimeId: d.id, Installed: true}, nil
}

func TestProbeAllRunsConcurrentlyInOrder(t *testing.T) {
	r := NewRuntimeRegistry()
	entered := make(chan struct{}, 12)
	release := make(chan struct{})
	want := []string{"alpha", "beta", "delta", "epsilon", "eta", "gamma", "iota", "kappa", "lambda", "mid", "theta", "zeta"}
	for _, id := range slices.Backward(want) {
		r.MustRegister(&barrierProbeDriver{id: id, entered: entered, release: release})
	}
	var wg sync.WaitGroup
	var descs []*pb.RuntimeDescriptor
	var err error
	wg.Go(func() {
		descs, err = r.ProbeAll(t.Context(), pb.ProbeLevel_PROBE_LEVEL_LOCAL, nil)
	})
	for range 3 {
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("ProbeAll did not start all driver probes concurrently")
		}
	}
	select {
	case <-entered:
		t.Fatal("more than three probes started while the first batch was blocked")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	wg.Wait()
	if err != nil || len(descs) != len(want) {
		t.Fatalf("ProbeAll = %v, %v", descs, err)
	}
	for i, id := range want {
		if descs[i].GetRuntimeId() != id {
			t.Fatalf("descs[%d] = %q, want %q", i, descs[i].GetRuntimeId(), id)
		}
	}
}
