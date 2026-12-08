package mcpbroker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const agentHostName = "agentd-host"

var _ spi.AgentBrokerFactory = (*AgentBrokerFactory)(nil)

// AgentBrokerFactory starts an isolated Host MCP server for each run.
type AgentBrokerFactory struct{}

func NewAgentBrokerFactory() *AgentBrokerFactory {
	return &AgentBrokerFactory{}
}

func (*AgentBrokerFactory) Open(ctx context.Context, runID, workspaceGroup string, visibility agentdv1.AgentVisibility, api spi.AgentContextProvider) (spi.AgentBrokerSession, error) {
	if runID == "" || workspaceGroup == "" || api == nil {
		return nil, errors.New("host MCP requires a run ID, workspace group, and context provider")
	}
	if visibility < agentdv1.AgentVisibility_AGENT_VISIBILITY_SIBLINGS_READONLY {
		return nil, errors.New("host MCP requires sibling visibility")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	broker, err := Start(agentHostName, "0.10.0", func(server *mcp.Server) {
		registerAgentTools(server, runID, visibility, api)
	})
	if err != nil {
		return nil, err
	}
	return &agentBrokerSession{broker: broker}, nil
}

type agentBrokerSession struct {
	broker   *Broker
	once     sync.Once
	closeErr error
}

func (s *agentBrokerSession) MCPServer() *agentdv1.McpServerSpec {
	return &agentdv1.McpServerSpec{
		Name: agentHostName, Transport: "http", Optional: true,
		Endpoint: s.broker.Endpoint(), BearerToken: s.broker.BearerToken(),
	}
}

func (s *agentBrokerSession) Revoke() { s.broker.cancel() }

func (s *agentBrokerSession) Close(ctx context.Context) error {
	s.once.Do(func() {
		s.closeErr = s.broker.Close(ctx)
	})
	return s.closeErr
}

type listSiblingsInput struct {
	Limit int `json:"limit,omitempty"`
}

type siblingDiffInput struct {
	TargetRunID   string `json:"target_run_id"`
	IncludePatch  bool   `json:"include_patch,omitempty"`
	MaxPatchBytes int    `json:"max_patch_bytes,omitempty"`
}

type siblingTailInput struct {
	TargetRunID string `json:"target_run_id"`
	Limit       int    `json:"limit,omitempty"`
}

type messageSiblingInput struct {
	TargetRunID string `json:"target_run_id"`
	Content     string `json:"content"`
	CommandID   string `json:"command_id,omitempty"`
}

func registerAgentTools(server *mcp.Server, runID string, visibility agentdv1.AgentVisibility, api spi.AgentContextProvider) {
	// Bind the requester to the server instance. The provider authorizes each target.
	mcp.AddTool(server, &mcp.Tool{Name: "agentd_self_context", Description: "Read the current run summary."},
		func(ctx context.Context, _ *mcp.CallToolRequest, _ struct{}) (*mcp.CallToolResult, any, error) {
			return protoResult(api.SelfContext(ctx, runID))
		})
	mcp.AddTool(server, &mcp.Tool{Name: "agentd_list_siblings", Description: "List runs in the current workspace group."},
		func(ctx context.Context, _ *mcp.CallToolRequest, in listSiblingsInput) (*mcp.CallToolResult, any, error) {
			return protoResult(api.ListSiblings(ctx, runID, in.Limit))
		})
	mcp.AddTool(server, &mcp.Tool{Name: "agentd_sibling_diff", Description: "Read a sibling run's workspace changes and optionally its patch."},
		func(ctx context.Context, _ *mcp.CallToolRequest, in siblingDiffInput) (*mcp.CallToolResult, any, error) {
			if in.TargetRunID == "" {
				return nil, nil, errors.New("target_run_id is required")
			}
			return protoResult(api.SiblingDiff(ctx, runID, in.TargetRunID, in.IncludePatch, in.MaxPatchBytes))
		})
	mcp.AddTool(server, &mcp.Tool{Name: "agentd_read_sibling_tail", Description: "Read recent records from a sibling run."},
		func(ctx context.Context, _ *mcp.CallToolRequest, in siblingTailInput) (*mcp.CallToolResult, any, error) {
			if in.TargetRunID == "" {
				return nil, nil, errors.New("target_run_id is required")
			}
			records, err := api.ReadSiblingTail(ctx, runID, in.TargetRunID, in.Limit)
			if err != nil {
				return nil, nil, errors.New("agent context request failed")
			}
			items := make([]json.RawMessage, 0, len(records))
			for _, record := range records {
				item, err := protojson.Marshal(record)
				if err != nil {
					return nil, nil, err
				}
				items = append(items, item)
			}
			return jsonResult(json.Marshal(items))
		})
	if visibility == agentdv1.AgentVisibility_AGENT_VISIBILITY_SIBLINGS_COLLABORATE {
		mcp.AddTool(server, &mcp.Tool{Name: "agentd_message_sibling", Description: "Send a message to a sibling run."},
			func(ctx context.Context, _ *mcp.CallToolRequest, in messageSiblingInput) (*mcp.CallToolResult, any, error) {
				if in.TargetRunID == "" || in.Content == "" {
					return nil, nil, errors.New("target_run_id and content are required")
				}
				if in.CommandID == "" {
					id, err := uuid.NewV7()
					if err != nil {
						return nil, nil, fmt.Errorf("generate command ID: %w", err)
					}
					in.CommandID = id.String()
				}
				return protoResult(api.MessageSibling(ctx, runID, in.TargetRunID, in.CommandID, in.Content))
			})
	}
}

func protoResult(message proto.Message, err error) (*mcp.CallToolResult, any, error) {
	if err != nil {
		return nil, nil, errors.New("agent context request failed")
	}
	return jsonResult(protojson.Marshal(message))
}

func jsonResult(data []byte, err error) (*mcp.CallToolResult, any, error) {
	if err != nil {
		return nil, nil, err
	}
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: string(data)}}}, nil, nil
}
