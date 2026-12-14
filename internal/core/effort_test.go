package core_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"agentd.dev/agentd/internal/core"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type effortFixture struct {
	*fakeSession
	calls int
}

func (s *effortFixture) SetReasoningEffort(ctx context.Context, level string) (*pb.CommandResult, error) {
	s.calls++
	return &pb.CommandResult{Accepted: true, EffectiveReasoningEffort: "low"}, nil
}
func TestEffortReadback(t *testing.T) {
	session := &effortFixture{fakeSession: &fakeSession{events: make(chan *pb.RecordEnvelope)}}
	st := openRecoveryStore(t, filepath.Join(t.TempDir(), "state.db"))
	k := newHybridKernel(t, st, nil, &sessionDriver{session: session})
	ctx := t.Context()
	if _, err := k.StartRun(ctx, &pb.RunSpec{RunId: "run", RuntimeId: "fake"}, 0); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		result, err := k.SetReasoningEffort(ctx, "run", "one", "low")
		if err != nil || !result.GetAccepted() || result.GetEffectiveReasoningEffort() != "low" {
			t.Fatalf("%v %v", result, err)
		}
	}
	if _, err := k.SetReasoningEffort(ctx, "run", "one", "high"); err == nil || session.calls != 1 {
		t.Fatal("conflicting retry accepted")
	}
	if _, err := k.SetReasoningEffort(ctx, "run", "two", ""); !errors.Is(err, core.ErrInvalidSessionRequest) {
		t.Fatal("invalid input accepted")
	}
	result, err := k.SetReasoningEffort(ctx, "run", "two", "high")
	if err != nil || result.GetAccepted() || result.GetFailure() == nil || session.calls != 2 {
		t.Fatalf("unverified result %v %v", result, err)
	}
}
