package cli

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/vault"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"go.yaml.in/yaml/v3"
	"golang.org/x/net/http/httpguts"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

type runExtensionOptions struct {
	runReliabilityOptions
	runSandboxOptions
	worktreePath, worktreeCleanup                string
	reuseWorktree, detachHead, deleteBranch      bool
	closeAfterTurn                               bool
	snapshotBeforeCleanup                        bool
	restoreSnapshot, storageDriver               string
	providerID, providerBaseURL, providerWireAPI string
	providerKeyEnv, providerKeySecret            string
	providerHeaders, skills, mcp                 []string
}

func (opts runExtensionOptions) applySnapshotOptions(spec *agentdv1.RunSpec) {
	if !opts.snapshotBeforeCleanup && opts.restoreSnapshot == "" && opts.storageDriver == "" {
		return
	}
	if spec.Workspace == nil {
		spec.Workspace = &agentdv1.WorkspaceSpec{}
	}
	spec.Workspace.SnapshotBeforeCleanup = opts.snapshotBeforeCleanup
	spec.Workspace.RestoreSnapshotId = opts.restoreSnapshot
	spec.Workspace.StorageDriver = opts.storageDriver
}

func (opts runOptions) applyWorktreeOptions(spec *agentdv1.RunSpec) error {
	if opts.worktreePath == "" && !opts.reuseWorktree && !opts.detachHead && !opts.deleteBranch && opts.worktreeCleanup == "" {
		return nil
	}
	workspace := spec.GetWorkspace()
	switch workspace.GetMode() {
	case agentdv1.WorkspaceMode_WORKSPACE_MODE_DOCKER, agentdv1.WorkspaceMode_WORKSPACE_MODE_PLUGIN:
		return errors.New("worktree options cannot be used with --docker-image or --workspace-plugin")
	}
	if workspace == nil {
		workspace = &agentdv1.WorkspaceSpec{}
		spec.Workspace = workspace
	}
	if opts.reuseWorktree {
		workspace.Mode = agentdv1.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE
	} else if workspace.Mode == agentdv1.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR {
		// Let the daemon pick the profile default when the caller has not selected a workspace mode.
		workspace.Mode = agentdv1.WorkspaceMode_WORKSPACE_MODE_UNSPECIFIED
	}
	if opts.worktreePath != "" {
		path, err := filepath.Abs(opts.worktreePath)
		if err != nil {
			return fmt.Errorf("resolve --worktree-path: %w", err)
		}
		workspace.WorktreePath = path
	} else if opts.reuseWorktree && workspace.LocalPath == "" {
		dir := opts.workdir
		if dir == "" {
			dir = "."
		}
		path, err := filepath.Abs(dir)
		if err != nil {
			return fmt.Errorf("resolve reused worktree: %w", err)
		}
		workspace.LocalPath = path
	}
	workspace.ReuseExistingWorktree = opts.reuseWorktree
	workspace.DetachHead = opts.detachHead
	workspace.DeleteBranchOnCleanup = opts.deleteBranch
	switch opts.worktreeCleanup {
	case "":
	case "keep":
		workspace.CleanupPolicy = agentdv1.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_KEEP
	case "on_success":
		workspace.CleanupPolicy = agentdv1.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_ON_SUCCESS
	case "always":
		workspace.CleanupPolicy = agentdv1.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_ALWAYS
	default:
		return fmt.Errorf("invalid --worktree-cleanup %q (want keep, on_success, or always)", opts.worktreeCleanup)
	}
	return nil
}

func (opts runExtensionOptions) modelProvider() (*agentdv1.ModelProviderConfig, error) {
	provider := &agentdv1.ModelProviderConfig{ProviderId: strings.TrimSpace(opts.providerID), BaseUrl: opts.providerBaseURL}
	if provider.BaseUrl != "" && provider.ProviderId == "" {
		provider.ProviderId = "custom"
	}
	switch strings.ReplaceAll(opts.providerWireAPI, "-", "_") {
	case "":
	case "openai_chat":
		provider.WireApi = agentdv1.ModelWireAPI_MODEL_WIRE_API_OPENAI_CHAT
	case "openai_responses":
		provider.WireApi = agentdv1.ModelWireAPI_MODEL_WIRE_API_OPENAI_RESPONSES
	case "anthropic_messages":
		provider.WireApi = agentdv1.ModelWireAPI_MODEL_WIRE_API_ANTHROPIC_MESSAGES
	default:
		return nil, fmt.Errorf("invalid --provider-wire-api %q (want openai_chat, openai_responses, or anthropic_messages)", opts.providerWireAPI)
	}
	switch {
	case opts.providerKeyEnv != "":
		provider.ApiKey = os.Getenv(opts.providerKeyEnv)
		if provider.ApiKey == "" {
			return nil, fmt.Errorf("--provider-api-key-env: %q is unset or empty", opts.providerKeyEnv)
		}
	case opts.providerKeySecret != "":
		if err := vault.ValidateName(opts.providerKeySecret); err != nil {
			return nil, fmt.Errorf("--provider-api-key-secret: %w", err)
		}
		provider.ApiKey = vault.FormatPlaceholder(opts.providerKeySecret)
	}
	if len(opts.providerHeaders) > 0 {
		provider.Headers = make(map[string]string, len(opts.providerHeaders))
		for _, header := range opts.providerHeaders {
			key, value, ok := strings.Cut(header, "=")
			key = strings.TrimSpace(key)
			if !ok || !httpguts.ValidHeaderFieldName(key) || !httpguts.ValidHeaderFieldValue(value) {
				return nil, errors.New("invalid --provider-header (want a valid HTTP header as Key=Value)")
			}
			provider.Headers[key] = value
		}
	}
	if proto.Equal(provider, &agentdv1.ModelProviderConfig{}) {
		return nil, nil
	}
	return provider, nil
}

func resolveSkills(values []string, skillsDir string) ([]*agentdv1.SkillSpec, error) {
	var skills []*agentdv1.SkillSpec
	seen := make(map[string]*agentdv1.SkillSpec, len(values))
	for _, value := range values {
		skill, err := resolveSkill(value, skillsDir)
		if err != nil {
			return nil, fmt.Errorf("--skill %q: %w", value, err)
		}
		if previous, ok := seen[skill.Name]; ok {
			if !proto.Equal(previous, skill) {
				return nil, fmt.Errorf("--skill: conflicting sources for skill %q", skill.Name)
			}
			continue
		}
		seen[skill.Name] = skill
		skills = append(skills, skill)
	}
	return skills, nil
}

func resolveSkill(value, skillsDir string) (*agentdv1.SkillSpec, error) {
	if strings.TrimSpace(value) == "" {
		return nil, errors.New("provide a directory, Markdown file, or registered name")
	}
	path := value
	named := spi.ValidateSkillName(value) == nil
	if named {
		if skillsDir == "" {
			return nil, errors.New("named skill requires skills_dir in the CLI profile")
		}
		path = filepath.Join(skillsDir, value)
	}
	info, err := os.Stat(path)
	if named && errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("named skill not found in skills_dir %q", skillsDir)
	}
	if err != nil {
		return nil, err
	}
	if named && !info.IsDir() {
		return nil, errors.New("named skill must be a directory containing SKILL.md")
	}
	path, err = filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	skill := &agentdv1.SkillSpec{}
	switch {
	case info.IsDir():
		skill.SourceDir = path
		path = filepath.Join(path, "SKILL.md")
	case !info.Mode().IsRegular() || !strings.EqualFold(filepath.Ext(path), ".md"):
		return nil, errors.New("expected a directory containing SKILL.md or a Markdown file")
	case filepath.Base(path) == "SKILL.md":
		skill.SourceDir = filepath.Dir(path)
	}
	info, err = os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("skill Markdown must be a regular file")
	}
	content, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	name := strings.TrimSuffix(filepath.Base(path), filepath.Ext(path))
	if skill.SourceDir != "" {
		name = filepath.Base(skill.SourceDir)
		metadata, err := parseSkillFrontmatter(content)
		if err != nil {
			return nil, err
		}
		if metadata.Name != "" {
			name = metadata.Name
		}
		skill.Description = metadata.Description
	} else {
		if len(bytes.TrimSpace(content)) == 0 {
			return nil, errors.New("inline skill Markdown is empty")
		}
		skill.Content = string(content)
	}
	skill.Name = strings.ToLower(strings.TrimSpace(name))
	if err := spi.ValidateSkillName(skill.Name); err != nil {
		return nil, err
	}
	return skill, nil
}

type skillFrontmatter struct {
	Name        string
	Description string
}

func parseSkillFrontmatter(content []byte) (skillFrontmatter, error) {
	var metadata skillFrontmatter
	first, rest, _ := strings.Cut(strings.TrimPrefix(string(content), "\uFEFF"), "\n")
	if strings.TrimSpace(first) != "---" {
		return metadata, nil
	}
	offset := 0
	for line := range strings.Lines(rest) {
		if strings.TrimRight(line, "\r\n") == "---" {
			err := yaml.Unmarshal([]byte(rest[:offset]), &metadata)
			if err != nil {
				return metadata, fmt.Errorf("read SKILL.md frontmatter: %w", err)
			}
			return metadata, nil
		}
		offset += len(line)
	}
	return metadata, errors.New("SKILL.md frontmatter is missing its closing ---")
}

const mcpOptionUsage = "want name=https://host/path, name=stdio:command,arg, or @file.json"

func parseMCPOptions(values []string) ([]*agentdv1.McpServerSpec, error) {
	var servers []*agentdv1.McpServerSpec
	for i, value := range values {
		batch, err := parseMCPOption(value)
		if err != nil {
			return nil, fmt.Errorf("--mcp entry %d: %w (%s)", i+1, err, mcpOptionUsage)
		}
		servers = append(servers, batch...)
	}
	return servers, nil
}

func parseMCPOption(value string) ([]*agentdv1.McpServerSpec, error) {
	if path, ok := strings.CutPrefix(value, "@"); ok {
		return readMCPFile(path)
	}
	name, target, ok := strings.Cut(value, "=")
	if !ok {
		return nil, errors.New("missing name or target")
	}
	server := &agentdv1.McpServerSpec{Name: strings.TrimSpace(name)}
	if stdio, ok := strings.CutPrefix(target, "stdio:"); ok {
		parts := strings.Split(stdio, ",")
		server.Transport, server.Command, server.Args = "stdio", strings.TrimSpace(parts[0]), parts[1:]
	} else {
		server.Transport, server.Endpoint = "http", target
	}
	if err := validateMCPServer(server); err != nil {
		return nil, err
	}
	return []*agentdv1.McpServerSpec{server}, nil
}

func readMCPFile(path string) ([]*agentdv1.McpServerSpec, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var items []json.RawMessage
	if bytes.HasPrefix(bytes.TrimSpace(data), []byte("[")) {
		if err := json.Unmarshal(data, &items); err != nil {
			return nil, errors.New("invalid MCP JSON array")
		}
	} else {
		var object map[string]json.RawMessage
		if err := json.Unmarshal(data, &object); err != nil || object == nil {
			return nil, errors.New("invalid MCP JSON object")
		}
		if wrapped, ok := object["mcpServers"]; ok {
			return readNamedMCPServers(wrapped)
		}
		items = []json.RawMessage{data}
	}
	if len(items) == 0 {
		return nil, errors.New("MCP JSON contains no server definitions")
	}
	servers := make([]*agentdv1.McpServerSpec, 0, len(items))
	for i, item := range items {
		server, err := decodeMCPServer(item, "")
		if err != nil {
			return nil, fmt.Errorf("MCP JSON server %d: %w", i+1, err)
		}
		servers = append(servers, server)
	}
	return servers, nil
}

func readNamedMCPServers(data []byte) ([]*agentdv1.McpServerSpec, error) {
	var entries map[string]json.RawMessage
	if err := json.Unmarshal(data, &entries); err != nil || len(entries) == 0 {
		return nil, errors.New("mcpServers must be a non-empty object keyed by server name")
	}
	servers := make([]*agentdv1.McpServerSpec, 0, len(entries))
	for _, name := range slices.Sorted(maps.Keys(entries)) {
		if strings.TrimSpace(name) == "" {
			return nil, errors.New("mcpServers contains an empty server name")
		}
		server, err := decodeMCPServer(entries[name], name)
		if err != nil {
			return nil, fmt.Errorf("MCP JSON server %q: %w", name, err)
		}
		servers = append(servers, server)
	}
	return servers, nil
}

func decodeMCPServer(data []byte, name string) (*agentdv1.McpServerSpec, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil || fields == nil {
		return nil, errors.New("expected a server object")
	}
	for alias, field := range map[string]string{"type": "transport", "url": "endpoint"} {
		if value, ok := fields[alias]; ok {
			if _, exists := fields[field]; exists {
				return nil, fmt.Errorf("specify only one of %s and %s", alias, field)
			}
			fields[field] = value
			delete(fields, alias)
		}
	}
	data, err := json.Marshal(fields)
	if err != nil {
		return nil, err
	}
	server := &agentdv1.McpServerSpec{}
	if err := protojson.Unmarshal(data, server); err != nil {
		return nil, errors.New("invalid McpServerSpec fields")
	}
	if name != "" {
		if server.Name != "" && server.Name != name {
			return nil, errors.New("name does not match its mcpServers key")
		}
		server.Name = name
	}
	return server, validateMCPServer(server)
}

func validateMCPServer(server *agentdv1.McpServerSpec) error {
	if server.Name == "" || strings.ContainsAny(server.Name, " \t\r\n") {
		return errors.New("server name must be non-empty and contain no whitespace")
	}
	switch server.Transport {
	case "":
		if server.Endpoint != "" {
			server.Transport = "http"
		} else {
			server.Transport = "stdio"
		}
	case "sse", "streamable-http":
		server.Transport = "http"
	}
	switch server.Transport {
	case "http":
		endpoint, err := url.Parse(server.Endpoint)
		if err != nil || endpoint.Hostname() == "" || (endpoint.Scheme != "http" && endpoint.Scheme != "https") {
			return errors.New("HTTP server requires a valid http:// or https:// endpoint")
		}
		if server.Command != "" || len(server.Args) > 0 || len(server.Env) > 0 {
			return errors.New("HTTP server cannot specify stdio command, args, or env")
		}
	case "stdio":
		if strings.TrimSpace(server.Command) == "" || server.Endpoint != "" || server.BearerToken != "" {
			return errors.New("stdio server requires a command and accepts no endpoint or bearer token")
		}
	default:
		return errors.New("transport must be http or stdio")
	}
	return nil
}
