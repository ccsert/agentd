// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"sort"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (s *echoServer) CompactPluginSession(_ context.Context, req *agentdv1.CompactPluginSessionRequest) (*agentdv1.CompactPluginSessionResponse, error) {
	session, err := s.session(req.GetPluginSessionId())
	if err != nil {
		return nil, err
	}
	session.mu.Lock()
	defer session.mu.Unlock()
	if session.closed {
		return nil, status.Error(codes.FailedPrecondition, "echo session ended")
	}
	session.updatedAt = timestamppb.Now()
	return &agentdv1.CompactPluginSessionResponse{Result: &agentdv1.CommandResult{
		CommandId: req.GetCommandId(), RunId: session.runID, ProcessedAt: session.updatedAt,
		Accepted: true, DeliveryStatus: agentdv1.DeliveryStatus_DELIVERY_STATUS_STARTED,
	}}, nil
}

func (s *echoServer) ListPluginSessions(_ context.Context, req *agentdv1.ListPluginSessionsRequest) (*agentdv1.ListPluginSessionsResponse, error) {
	if req.GetRuntimeId() != "" && req.GetRuntimeId() != runtimeID {
		return nil, status.Error(codes.NotFound, "unknown echo runtime")
	}
	limit := int(req.GetLimit())
	if limit <= 0 {
		limit = 50
	}
	var sessions []*agentdv1.RuntimeSessionInfo
	s.sessions.Range(func(_, value any) bool {
		session := value.(*echoSession)
		session.mu.Lock()
		defer session.mu.Unlock()
		if session.nativeHandle > req.GetCursor() && (req.GetWorkdir() == "" || session.workdir == req.GetWorkdir()) {
			sessions = append(sessions, &agentdv1.RuntimeSessionInfo{
				RuntimeId: runtimeID, NativeSessionHandle: session.nativeHandle,
				Workdir: session.workdir, UpdatedAt: session.updatedAt,
			})
		}
		return true
	})
	sort.Slice(sessions, func(i, j int) bool {
		return sessions[i].GetNativeSessionHandle() < sessions[j].GetNativeSessionHandle()
	})
	response := &agentdv1.ListPluginSessionsResponse{Sessions: sessions}
	if len(sessions) > limit {
		response.Sessions = sessions[:limit]
		response.NextCursor = sessions[limit-1].GetNativeSessionHandle()
	}
	return response, nil
}
