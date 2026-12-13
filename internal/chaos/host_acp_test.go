package chaos_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync/atomic"

	"github.com/coder/acp-go-sdk"
)

const hostACPSession = "host-approval-session"

type hostApprovalAgent struct {
	acp.Agent
	conn     *acp.AgentSideConnection
	ready    chan struct{}
	prompted atomic.Bool
}

func hostACPPeer() int {
	if slices.Contains(os.Args[1:], "--version") {
		fmt.Println("host-acp 0.1.0")
		return 0
	}
	peer := &hostApprovalAgent{ready: make(chan struct{})}
	peer.conn = acp.NewAgentSideConnection(peer, os.Stdout, os.Stdin)
	close(peer.ready)
	<-peer.conn.Done()
	return 0
}

func (*hostApprovalAgent) Initialize(_ context.Context, req acp.InitializeRequest) (acp.InitializeResponse, error) {
	if req.ProtocolVersion != acp.ProtocolVersionNumber {
		return acp.InitializeResponse{}, errors.New("unexpected ACP version")
	}
	return acp.InitializeResponse{ProtocolVersion: acp.ProtocolVersionNumber}, nil
}

func (*hostApprovalAgent) NewSession(context.Context, acp.NewSessionRequest) (acp.NewSessionResponse, error) {
	return acp.NewSessionResponse{SessionId: hostACPSession}, nil
}

func (*hostApprovalAgent) Cancel(context.Context, acp.CancelNotification) error {
	return nil // The SDK cancels the matching Prompt context.
}

func (a *hostApprovalAgent) Prompt(ctx context.Context, req acp.PromptRequest) (acp.PromptResponse, error) {
	if req.SessionId != hostACPSession || len(req.Prompt) == 0 || a.prompted.Swap(true) {
		return acp.PromptResponse{}, errors.New("expected one opening prompt")
	}
	<-a.ready
	reply, err := a.conn.RequestPermission(ctx, acp.RequestPermissionRequest{
		SessionId: req.SessionId,
		ToolCall: acp.ToolCallUpdate{
			ToolCallId: "sample-read", Title: acp.PatchSet("Read the sample file?"),
			Name: acp.PatchSet("read_fixture"), Kind: acp.PatchSet(acp.ToolKindRead),
		},
		Options: []acp.PermissionOption{
			{OptionId: "allow", Kind: acp.PermissionOptionKindAllowOnce, Name: "Allow once"},
			{OptionId: "deny", Kind: acp.PermissionOptionKindRejectOnce, Name: "Deny once"},
		},
	})
	if err != nil {
		return acp.PromptResponse{}, err
	}
	var text string
	switch selected := reply.Outcome.Selected; {
	case selected != nil && selected.OptionId == "allow":
		text = "host-allowed"
	case selected != nil && selected.OptionId == "deny":
		text = "host-denied"
	case reply.Outcome.Cancelled != nil:
		text = "host-cancelled"
	default:
		return acp.PromptResponse{}, errors.New("unexpected ACP permission response")
	}
	err = a.conn.SessionUpdate(ctx, acp.SessionNotification{
		SessionId: req.SessionId, Update: acp.UpdateAgentMessageText(text),
	})
	return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, err
}
