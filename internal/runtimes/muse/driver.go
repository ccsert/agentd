// Package muse implements the Muse Session Protocol over stdio.
package muse

import (
	"context"
	"errors"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strings"

	"agentd.dev/agentd/internal/procgroup"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type Driver struct {
	executable string
	prefix     []string
	echo       bool
}

func New(executable string) *Driver {
	if executable == "" {
		executable = "muse"
	}
	return &Driver{executable: executable}
}

func (*Driver) ID() string { return "muse" }

func (*Driver) Family() pb.ProtocolFamily { return pb.ProtocolFamily_PROTOCOL_FAMILY_MUSE }

func (*Driver) Source() string { return "builtin" }

func capabilities(mcp bool) *pb.RuntimeCapabilities {
	return &pb.RuntimeCapabilities{SupportsResume: true, SupportsFork: true, SupportsForkAnchor: true, SupportsSteer: true, SupportsMcpStdio: mcp, SupportsMcpHttp: mcp, SupportedApprovalModes: []string{"unattended"}, AttributionTier: pb.AttributionTier_ATTRIBUTION_TIER_OPAQUE}
}

func (d *Driver) Probe(ctx context.Context, _ pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	path, err := exec.LookPath(d.executable)
	return &pb.RuntimeDescriptor{RuntimeId: d.ID(), DisplayName: "Muse Code (MSP)", Source: d.Source(), Installed: err == nil, ExecutablePath: path, ProtocolFamily: d.Family(), Capabilities: capabilities(false), ProbedAt: timestamppb.Now(), AuthState: pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED, ModelCatalogState: pb.ModelCatalogState_MODEL_CATALOG_STATE_UNSUPPORTED}, nil
}

type object map[string]any

func rejected(reason string) error {
	return &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: "Muse does not support " + reason}
}

func options(req spi.OpenRequest) (object, error) {
	sp := req.Spec
	switch {
	case sp == nil || req.ResolvedWorkdir == "":
		return nil, errors.New("Muse needs a run spec and workspace")
	case sp.GetApprovalMode() != "" && sp.GetApprovalMode() != "unattended":
		return nil, rejected("interactive or automatic approvals")
	case sp.GetUserQuestionsMode() != "" && sp.GetUserQuestionsMode() != "unattended":
		return nil, rejected("host questions")
	case sp.GetUserConfigurationMode() != "" && sp.GetUserConfigurationMode() != "include":
		return nil, rejected("excluding local configuration")
	case sp.ModelProvider != nil || sp.ReasoningEffort != "" || sp.SystemInstructions != "" || len(sp.Skills) > 0 || req.Skills.PromptSection() != "":
		return nil, rejected("provider, effort, instructions or skills")
	case sp.OutputSchemaJson != "" || sp.StrictOutputSchema || len(sp.InputParts) > 0:
		return nil, rejected("structured output or attachments")
	case sp.NativeSessionHandle != "" && uuid.Validate(sp.NativeSessionHandle) != nil:
		return nil, rejected("non-UUID handles")
	case sp.ForkSession && (sp.NativeSessionHandle == "" || len(sp.McpServers) > 0 || sp.Model != ""):
		return nil, rejected("fork without a handle or with MCP/model overrides")
	case sp.ForkAnchor != "" && (!sp.ForkSession || uuid.Validate(sp.ForkAnchor) != nil):
		return nil, rejected("invalid fork anchor")
	}
	servers := object{}
	for _, m := range sp.McpServers {
		if m == nil || strings.TrimSpace(m.Name) == "" || servers[m.Name] != nil || m.Locked || len(m.AllowedTools) > 0 {
			return nil, rejected("invalid, locked, or filtered MCP servers")
		}
		v := object{"mode": "required"}
		if m.Optional {
			v["mode"] = "optional"
		}
		switch m.Transport {
		case "http":
			u, err := url.Parse(m.Endpoint)
			if err != nil || u.User != nil || u.Host == "" || u.Scheme != "https" && u.Scheme != "http" || m.Command != "" || len(m.Args)+len(m.Env) > 0 {
				return nil, rejected("invalid HTTP MCP")
			}
			v["transport"] = "streamableHttp"
			v["url"] = m.Endpoint
			if m.BearerToken != "" {
				v["headers"] = object{"Authorization": "Bearer " + m.BearerToken}
				if req.Host != nil {
					req.Host.RegisterSecret(m.BearerToken)
				}
			}
		case "stdio":
			if m.Command == "" || m.Endpoint != "" || m.BearerToken != "" {
				return nil, rejected("invalid stdio MCP")
			}
			v["transport"] = "stdio"
			v["command"] = m.Command
			if len(m.Args) > 0 {
				v["args"] = m.Args
			}
			if len(m.Env) > 0 {
				v["env"] = m.Env
				for _, val := range m.Env {
					if req.Host != nil && val != "" {
						req.Host.RegisterSecret(val)
					}
				}
			}
		default:
			return nil, rejected("unknown MCP transport")
		}
		servers[m.Name] = v
	}
	return servers, nil
}

func (d *Driver) OpenSession(ctx context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	servers, err := options(req)
	if err != nil {
		return nil, err
	}
	path, err := exec.LookPath(d.executable)
	if err != nil {
		return nil, &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_RUNTIME_NOT_INSTALLED, Message: "Muse executable missing"}
	}
	args := append(slices.Clone(d.prefix), "serve", "--disable-request-user-input")
	if d.echo {
		args = append(args, "--provider", "echo")
	}
	cmd := exec.Command(path, args...)
	cmd.Dir = req.ResolvedWorkdir
	if d.echo {
		cmd.Env = []string{}
		for _, key := range []string{"HOME", "USERPROFILE", "XDG_CONFIG_HOME", "XDG_CACHE_HOME", "XDG_DATA_HOME", "XDG_STATE_HOME", "MUSE_HOME", "PATH", "SYSTEMROOT", "TMPDIR"} {
			cmd.Env = append(cmd.Env, key+"="+os.Getenv(key))
		}
	}
	env, err := spi.MergeRunEnvironment(cmd.Environ(), req.Spec)
	if err != nil {
		return nil, err
	}
	if env != nil {
		cmd.Env = env
	}
	if req.Host != nil {
		for _, entry := range cmd.Environ() {
			k, v, _ := strings.Cut(entry, "=")
			if v != "" && (k == "META_API_KEY" || req.Spec.GetWorkspace().GetEnvVars()[k] != "") {
				req.Host.RegisterSecret(v)
			}
		}
	}
	procgroup.Configure(cmd)
	in, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		in.Close()
		return nil, err
	}
	if err = cmd.Start(); err != nil {
		in.Close()
		out.Close()
		return nil, err
	}
	if err = procgroup.Assign(cmd); err != nil {
		procgroup.Terminate(cmd, 0)
		cmd.Wait()
		return nil, err
	}
	s := newSession(req.Spec)
	s.group.Go(func() { s.run(cmd, in, out) })
	err = s.invoke(ctx, func() error { return s.open(req, servers) })
	if err != nil {
		s.Close(context.Background(), true)
		return nil, err
	}
	return s, nil
}

func (s *session) open(req spi.OpenRequest, servers object) error {
	sp := req.Spec
	var init struct {
		ServerInfo          struct{ Name string }
		GrantedCapabilities []string
	}
	err := s.rpc("initialize", object{"clientInfo": object{"name": "agentd", "version": "1"}, "capabilities": object{"experimentalApi": true, "requestedCapabilities": []string{"sessionMcp"}, "userInputDialogs": false}}, &init)
	if err != nil || init.ServerInfo.Name != "muse" {
		return errors.New("invalid Muse handshake")
	}
	if !s.send(object{"jsonrpc": "2.0", "method": "initialized", "params": object{}}) {
		return errors.New("Muse connection closed")
	}
	s.mcp = slices.Contains(init.GrantedCapabilities, "sessionMcp")
	params := object{"commandId": commandID()}
	method := "session/start"
	if sp.NativeSessionHandle == "" {
		params["workspaceRoot"] = req.ResolvedWorkdir
		params["approvalMode"] = "denyUnmatched"
	} else {
		params["sessionId"] = sp.NativeSessionHandle
		method = "session/resume"
		if sp.ForkSession {
			method = "session/fork"
			if sp.ForkAnchor != "" {
				params["cutPoint"] = object{"lastTurnId": sp.ForkAnchor}
			}
		}
	}
	if sp.Model != "" {
		params["modelId"] = sp.Model
	}
	if len(servers) > 0 {
		if !s.mcp {
			return rejected("session MCP on this server")
		}
		params["config"] = object{"mcpServers": servers, "admitSessionMcpServers": true}
	}
	var response struct {
		Session struct {
			SessionID, WorkspaceRoot, ModelID, ActiveTurnID, Status string
			ApprovalMode                                            struct{ Mode string }
			ForkedFrom                                              struct {
				SessionID   string
				CutExplicit bool
			}
		}
		AdmittedSessionMcpServers []string
	}
	err = s.rpc(method, params, &response)
	data := response.Session
	if sp.NativeSessionHandle != "" {
		valid := data.SessionID == sp.NativeSessionHandle
		if sp.ForkSession {
			valid = !valid && data.ForkedFrom.SessionID == sp.NativeSessionHandle && (sp.ForkAnchor == "" || data.ForkedFrom.CutExplicit)
		}
		if err != nil || !valid {
			return &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_RESUME_REJECTED, Message: "Muse did not confirm session identity"}
		}
	}
	if err != nil {
		return err
	}
	actual, e := os.Stat(data.WorkspaceRoot)
	expected, e2 := os.Stat(req.ResolvedWorkdir)
	if e != nil || e2 != nil || !os.SameFile(actual, expected) || uuid.Validate(data.SessionID) != nil || data.ActiveTurnID != "" || data.Status != "idle" {
		return errors.New("Muse session or workspace mismatch")
	}
	if sp.Model != "" && data.ModelID != sp.Model {
		return rejected("requested model")
	}
	if data.ApprovalMode.Mode != "denyUnmatched" {
		if sp.NativeSessionHandle == "" {
			return rejected("unexpected approval mode")
		}
		id := commandID()
		var change struct {
			CommandID, Status string
			EffectiveMode     struct{ Mode string }
		}
		err = s.rpc("session/setApprovalMode", object{"commandId": id, "sessionId": data.SessionID, "mode": "denyUnmatched"}, &change)
		if err != nil || change.CommandID != id || change.Status != "accepted" || change.EffectiveMode.Mode != "denyUnmatched" {
			return rejected("approval mode not confirmed")
		}
	}
	for _, m := range sp.McpServers {
		if !m.Optional && !slices.Contains(response.AdmittedSessionMcpServers, m.Name) {
			return rejected("required MCP not admitted")
		}
	}
	s.mcp = s.mcp && len(response.AdmittedSessionMcpServers) > 0
	s.handle = data.SessionID
	s.control(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED, Capabilities: s.EffectiveCapabilities()})
	if sp.Prompt != "" {
		return s.submit(sp.InputId, sp.Sender, sp.Prompt, false)
	}
	return nil
}
