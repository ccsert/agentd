package plugin

import (
	"context"
	"strings"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type probeRPC struct {
	pb.DriverPluginServiceClient
	desc *pb.RuntimeDescriptor
	err  error
}

func (p probeRPC) ProbePluginRuntime(context.Context, *pb.ProbePluginRuntimeRequest, ...grpc.CallOption) (*pb.ProbePluginRuntimeResponse, error) {
	return &pb.ProbePluginRuntimeResponse{Runtime: proto.CloneOf(p.desc)}, p.err
}

func TestRemoteProbeReadiness(t *testing.T) {
	for _, timestamp := range []*timestamppb.Timestamp{nil, {Seconds: 123}} {
		want := &pb.RuntimeDescriptor{
			AuthState: pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED, ProbeError: "account unavailable",
			ProbedAt: timestamp, QuotaWindows: []*pb.RuntimeQuotaWindow{{WindowId: "first", UsedPercent: 11}},
		}
		driver := remoteDriver{rpc: probeRPC{desc: want}}
		got, err := driver.Probe(t.Context(), pb.ProbeLevel_PROBE_LEVEL_ACCOUNT)
		if err != nil || !got.GetProbedAt().IsValid() {
			t.Fatalf("plugin probe: %v, %v", got, err)
		}
		if timestamp == nil {
			got.ProbedAt = nil
		}
		if !proto.Equal(got, want) {
			t.Fatalf("plugin readiness changed: got %v, want %v", got, want)
		}
	}
	driver := remoteDriver{rpc: probeRPC{err: status.Error(codes.Unauthenticated, "raw-secret")}}
	if _, err := driver.Probe(t.Context(), pb.ProbeLevel_PROBE_LEVEL_ACCOUNT); status.Code(err) != codes.Unauthenticated || strings.Contains(err.Error(), "raw-secret") {
		t.Fatalf("unexpected plugin probe failure: %v", err)
	}
}
