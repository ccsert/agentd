package spi

import (
	"context"
	"errors"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type plainUsageDriver struct{ id string }

func (d plainUsageDriver) ID() string              { return d.id }
func (d plainUsageDriver) Family() pb.ProtocolFamily { return pb.ProtocolFamily_PROTOCOL_FAMILY_UNSPECIFIED }
func (d plainUsageDriver) Source() string          { return "builtin" }
func (d plainUsageDriver) Probe(context.Context, pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	return nil, nil
}
func (d plainUsageDriver) OpenSession(context.Context, OpenRequest) (RuntimeSession, error) {
	return nil, nil
}

type stubUsageDriver struct {
	id   string
	read func(context.Context, RunUsageQuery) (*ContextUsage, error)
}

func (d stubUsageDriver) ID() string              { return d.id }
func (d stubUsageDriver) Family() pb.ProtocolFamily { return pb.ProtocolFamily_PROTOCOL_FAMILY_UNSPECIFIED }
func (d stubUsageDriver) Source() string          { return "builtin" }
func (d stubUsageDriver) Probe(context.Context, pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	return nil, nil
}
func (d stubUsageDriver) OpenSession(context.Context, OpenRequest) (RuntimeSession, error) {
	return nil, nil
}
func (d stubUsageDriver) ReadContextUsage(ctx context.Context, q RunUsageQuery) (*ContextUsage, error) {
	return d.read(ctx, q)
}

func TestRuntimeRegistryReadContextUsage(t *testing.T) {
	var nilReg *RuntimeRegistry
	q := RunUsageQuery{RuntimeID: "r1", NativeSessionHandle: "h1", Workdir: "/tmp/proj"}
	if got, err := nilReg.ReadContextUsage(t.Context(), q); err != nil || got != nil {
		t.Fatalf("nil registry: got=%v err=%v", got, err)
	}

	reg := NewRuntimeRegistry()
	if got, err := reg.ReadContextUsage(t.Context(), q); err != nil || got != nil {
		t.Fatalf("missing driver: got=%v err=%v", got, err)
	}

	reg.MustRegister(plainUsageDriver{id: "plain"})
	plainQ := q
	plainQ.RuntimeID = "plain"
	if got, err := reg.ReadContextUsage(t.Context(), plainQ); err != nil || got != nil {
		t.Fatalf("non-reader driver: got=%v err=%v", got, err)
	}

	for _, tc := range []struct {
		name    string
		ret     *ContextUsage
		retErr  error
		want    *ContextUsage
		wantErr bool
	}{
		{name: "valid", ret: &ContextUsage{UsedTokens: 14099, WindowTokens: 200000}, want: &ContextUsage{UsedTokens: 14099, WindowTokens: 200000}},
		{name: "overflow allowed", ret: &ContextUsage{UsedTokens: 210000, WindowTokens: 200000}, want: &ContextUsage{UsedTokens: 210000, WindowTokens: 200000}},
		{name: "negative used dropped", ret: &ContextUsage{UsedTokens: -1, WindowTokens: 200000}},
		{name: "negative window dropped", ret: &ContextUsage{UsedTokens: 100, WindowTokens: -1}},
		{name: "both zero dropped", ret: &ContextUsage{}},
		{name: "error forwarded", retErr: errors.New("boom"), wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := NewRuntimeRegistry()
			r.MustRegister(stubUsageDriver{id: "r1", read: func(context.Context, RunUsageQuery) (*ContextUsage, error) {
				return tc.ret, tc.retErr
			}})
			got, err := r.ReadContextUsage(t.Context(), q)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err=%v wantErr=%v", err, tc.wantErr)
			}
			if (got == nil) != (tc.want == nil) {
				t.Fatalf("got=%v want=%v", got, tc.want)
			}
			if got != nil && *got != *tc.want {
				t.Fatalf("got=%+v want=%+v", *got, *tc.want)
			}
		})
	}

	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	called := false
	reg.MustRegister(stubUsageDriver{id: "r1", read: func(context.Context, RunUsageQuery) (*ContextUsage, error) {
		called = true
		return &ContextUsage{UsedTokens: 1, WindowTokens: 2}, nil
	}})
	if got, err := reg.ReadContextUsage(cancelled, q); err != nil || got != nil || called {
		t.Fatalf("cancelled ctx: got=%v err=%v called=%v", got, err, called)
	}
}
