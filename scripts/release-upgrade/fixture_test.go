package releaseupgrade

import (
	"context"
	"os"
	"testing"

	acp "github.com/coder/acp-go-sdk"
)

const fixtureEnv = "AGENTD_RELEASE_ACP_FIXTURE"

type releaseACPAgent struct {
	acp.Agent
	connection *acp.AgentSideConnection
	ready      chan struct{}
}

func TestReleaseACPFixture(t *testing.T) {
	if os.Getenv(fixtureEnv) != "1" {
		t.Skip("stdio fixture for the release upgrade test")
	}
	agent := &releaseACPAgent{ready: make(chan struct{})}
	agent.connection = acp.NewAgentSideConnection(agent, os.Stdout, os.Stdin)
	close(agent.ready)
	<-agent.connection.Done()
	os.Exit(0)
}

func (*releaseACPAgent) Initialize(context.Context, acp.InitializeRequest) (acp.InitializeResponse, error) {
	return acp.InitializeResponse{ProtocolVersion: acp.ProtocolVersionNumber}, nil
}

func (*releaseACPAgent) NewSession(context.Context, acp.NewSessionRequest) (acp.NewSessionResponse, error) {
	return acp.NewSessionResponse{SessionId: "release-smoke"}, nil
}

func (*releaseACPAgent) Cancel(context.Context, acp.CancelNotification) error { return nil }

func (a *releaseACPAgent) Prompt(ctx context.Context, req acp.PromptRequest) (acp.PromptResponse, error) {
	<-a.ready
	err := a.connection.SessionUpdate(ctx, acp.SessionNotification{
		SessionId: req.SessionId,
		Update:    acp.UpdateAgentMessageText(message),
	})
	return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, err
}
