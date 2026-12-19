package codex

import (
	"encoding/json"
	"path/filepath"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

// Approval and sandboxing are independent in app-server. In particular,
// "never" alone leaves an untrusted working directory read-only.
func (p *threadParams) requestWorkspaceWrite() error {
	if !filepath.IsAbs(p.Cwd) || filepath.Dir(filepath.Clean(p.Cwd)) == filepath.Clean(p.Cwd) || p.ApprovalPolicy != "never" {
		return &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: "workspace-write requires an explicit working directory and auto approval"}
	}
	p.Sandbox = "workspace-write"
	if p.Config == nil {
		p.Config = make(map[string]json.RawMessage)
	}
	p.Config["sandbox_workspace_write"] = json.RawMessage(`{"writable_roots":[],"exclude_slash_tmp":true,"exclude_tmpdir_env_var":true,"network_access":false}`)
	return nil
}

type workspaceConfirmation struct {
	Cwd      string          `json:"cwd"`
	Approval json.RawMessage `json:"approvalPolicy"`
	Sandbox  struct {
		Type       string   `json:"type"`
		Roots      []string `json:"writableRoots"`
		Network    bool     `json:"networkAccess"`
		ExcludeTmp bool     `json:"excludeSlashTmp"`
		ExcludeEnv bool     `json:"excludeTmpdirEnvVar"`
	} `json:"sandbox"`
}

func (c workspaceConfirmation) confirmed(p threadParams) bool {
	var policy string
	if json.Unmarshal(c.Approval, &policy) != nil || policy != p.ApprovalPolicy ||
		c.Cwd != p.Cwd || c.Sandbox.Type != "workspaceWrite" || c.Sandbox.Network ||
		!c.Sandbox.ExcludeTmp || !c.Sandbox.ExcludeEnv {
		return false
	}
	for _, root := range c.Sandbox.Roots {
		if root != p.Cwd {
			return false
		}
	}
	return true
}
