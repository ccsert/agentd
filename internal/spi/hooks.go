package spi

import (
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"cmp"
	"context"
	"slices"
	"time"
)

// LifecycleHook participates in selected run lifecycle points. Methods must
// honor cancellation and may be invoked concurrently across runs.
type LifecycleHook interface {
	Name() string
	Priority() int
	Points() []pb.HookPoint
	FailurePolicy() pb.HookFailurePolicy
	Timeout() time.Duration
	BeforeStartRun(context.Context, *pb.BeforeStartRunRequest) (*pb.BeforeStartRunResponse, error)
	AfterWorkspacePrepare(context.Context, *pb.AfterWorkspacePrepareRequest) (*pb.AfterWorkspacePrepareResponse, error)
	BeforeDeliverInput(context.Context, *pb.BeforeDeliverInputRequest) (*pb.BeforeDeliverInputResponse, error)
	EvaluateInteraction(context.Context, *pb.EvaluateInteractionRequest) (*pb.EvaluateInteractionResponse, error)
	AfterRunCompleted(context.Context, *pb.AfterRunCompletedRequest) (*pb.AfterRunCompletedResponse, error)
}

func HookSupportsPoint(h LifecycleHook, pt pb.HookPoint) bool {
	return slices.Contains(h.Points(), pt)
}
func SortLifecycleHooks(hooks []LifecycleHook) []LifecycleHook {
	sorted := slices.Clone(hooks)
	slices.SortStableFunc(sorted, func(a, b LifecycleHook) int {
		if order := cmp.Compare(a.Priority(), b.Priority()); order != 0 {
			return order
		}
		return cmp.Compare(a.Name(), b.Name())
	})
	return sorted
}
