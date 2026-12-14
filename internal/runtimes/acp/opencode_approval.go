package acp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"agentd.dev/agentd/internal/mcpbroker"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	acpsdk "github.com/coder/acp-go-sdk"
)

// Code Mode may run multiple tools within one execute without making any
// ACP permission requests. Interpose at tools/call, leaving native policy intact.
func (s *acpSession) guardOpenCodeTools(ctx context.Context, req spi.OpenRequest, servers []acpsdk.McpServer) ([]acpsdk.McpServer, error) {
	guarded := make([]acpsdk.McpServer, 0, len(servers))
	for i, server := range servers {
		if server.Http == nil {
			guarded = append(guarded, server)
			continue
		}
		spec := req.Spec.GetMcpServers()[i]
		bridge, err := mcpbroker.OpenApprovalBridge(ctx, spec, s.approveMCP)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if spec.GetOptional() {
				continue
			}
			return nil, unsupportedSelection("OpenCode ask requires a reachable HTTP MCP tool catalog")
		}
		s.mu.Lock()
		if s.closing {
			s.mu.Unlock()
			_ = closeApprovalBridges([]spi.WarmMCPBridge{bridge})
			return nil, errSessionClosed
		}
		s.approvalBridges = append(s.approvalBridges, bridge)
		s.mu.Unlock()
		local := bridge.Servers()[0]
		if req.Host != nil {
			req.Host.RegisterSecret(local.BearerToken)
		}
		server.Http.Url = local.Endpoint
		server.Http.Headers = []acpsdk.HttpHeader{{Name: "Authorization", Value: "Bearer " + local.BearerToken}}
		guarded = append(guarded, server)
	}
	return guarded, nil
}

func closeApprovalBridges(bridges []spi.WarmMCPBridge) error {
	if len(bridges) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var err error
	for _, b := range bridges {
		err = errors.Join(err, b.Close(ctx))
	}
	return err
}

func (s *acpSession) approveMCP(ctx context.Context, server, tool string, args json.RawMessage) bool {
	s.mu.Lock()
	turn := s.active
	if turn == nil || s.approvalMode != "ask" || s.nativeID == "" {
		s.mu.Unlock()
		return false
	}
	request := &pb.InteractionRequest{Kind: "approval", Prompt: fmt.Sprintf("MCP %s / %s\n%s", server, tool, args)}
	reply, answered := s.askLocked(ctx, s.nativeID, sessionTags{}, request, func(cmd *pb.AnswerInteractionCommand) (interactionReply, error) {
		if len(cmd.GetSelectedOptions()) != 0 {
			return interactionReply{}, errors.New("expected a single-use MCP decision")
		}
		return interactionReply{accepted: cmd.GetApproved()}, nil
	})
	s.mu.Lock()
	defer s.mu.Unlock()
	return answered && reply.accepted && ctx.Err() == nil && s.active == turn && !s.closing && !disconnected(turn.interactions)
}
