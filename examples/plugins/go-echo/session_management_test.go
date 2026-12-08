// SPDX-License-Identifier: Apache-2.0

package main

import (
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestSessionManagement(t *testing.T) {
	server := &echoServer{}
	ctx := t.Context()
	spec := &pb.RunSpec{RuntimeId: runtimeID, RunId: "test"}
	request := &pb.OpenPluginSessionRequest{Spec: spec, ResolvedWorkdir: "/workspace"}
	parent, err := server.OpenPluginSession(ctx, request)
	if err != nil || parent.GetNativeSessionHandle() == "" {
		t.Fatalf("open: %v, %v", parent, err)
	}
	spec.ForkSession = true
	if _, err := server.OpenPluginSession(ctx, request); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("missing fork handle: %v", err)
	}
	spec.NativeSessionHandle = parent.GetNativeSessionHandle()
	child, err := server.OpenPluginSession(ctx, request)
	if err != nil || child.GetNativeSessionHandle() == "" || child.GetNativeSessionHandle() == parent.GetNativeSessionHandle() {
		t.Fatalf("fork: %v, %v", child, err)
	}
	result, err := server.CompactPluginSession(ctx, &pb.CompactPluginSessionRequest{
		PluginSessionId: child.GetPluginSessionId(), CommandId: "compact",
	})
	if err != nil || !result.GetResult().GetAccepted() || result.GetResult().GetCommandId() != "compact" ||
		result.GetResult().GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_STARTED {
		t.Fatalf("compact: %v, %v", result, err)
	}
	query := &pb.ListPluginSessionsRequest{RuntimeId: runtimeID, Workdir: "/workspace", Limit: 1}
	first, err := server.ListPluginSessions(ctx, query)
	if err != nil || len(first.GetSessions()) != 1 || first.GetNextCursor() == "" {
		t.Fatalf("first page: %v, %v", first, err)
	}
	query.Cursor = first.GetNextCursor()
	second, err := server.ListPluginSessions(ctx, query)
	if err != nil || len(second.GetSessions()) != 1 || second.GetNextCursor() != "" ||
		second.GetSessions()[0].GetNativeSessionHandle() <= first.GetNextCursor() {
		t.Fatalf("second page: %v, %v", second, err)
	}
	_, err = server.ClosePluginSession(ctx, &pb.ClosePluginSessionRequest{PluginSessionId: child.GetPluginSessionId()})
	if err != nil {
		t.Fatal(err)
	}
	query.Cursor = ""
	remaining, err := server.ListPluginSessions(ctx, query)
	if err != nil || len(remaining.GetSessions()) != 1 || remaining.GetNextCursor() != "" ||
		remaining.GetSessions()[0].GetNativeSessionHandle() != parent.GetNativeSessionHandle() {
		t.Fatalf("after close: %v, %v", remaining, err)
	}
}
