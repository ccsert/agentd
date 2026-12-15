package core

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"maps"
	"net/url"
	"slices"
	"strings"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

const (
	originLocal  = agentdv1.RunOrigin_RUN_ORIGIN_LOCAL
	originRemote = agentdv1.RunOrigin_RUN_ORIGIN_CONTROL_PLANE
	localOnly    = agentdv1.CollaborationMode_COLLABORATION_MODE_LOCAL_ONLY
	shared       = agentdv1.CollaborationMode_COLLABORATION_MODE_SHARED
	syncOff      = agentdv1.LocalSyncMode_LOCAL_SYNC_MODE_OFF
	syncFull     = agentdv1.LocalSyncMode_LOCAL_SYNC_MODE_FULL_REDACTED
	localDir     = agentdv1.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR
)

func originForEpoch(epoch int64) agentdv1.RunOrigin {
	if epoch > 0 {
		return originRemote
	}
	return originLocal
}

func localCollaborationAllowed(guard *agentdv1.PolicyGuardrails) bool {
	return guard == nil || guard.GetAllowSharedLocalCollaboration()
}

// syncBounds treats the profile as the privacy ceiling. A platform floor is
// bounded by that ceiling and by the platform's own maximum, if supplied.
func syncBounds(policy HybridPolicy, guard *agentdv1.PolicyGuardrails) (floor, ceiling agentdv1.LocalSyncMode) {
	ceiling = policy.LocalSyncMode
	if ceiling < syncOff || ceiling > syncFull {
		ceiling = syncOff
	}
	if maxMode := guard.GetMaxLocalSyncMode(); maxMode >= syncOff && maxMode <= syncFull {
		ceiling = min(ceiling, maxMode)
	}
	return min(max(syncOff, guard.GetMinLocalSyncMode()), ceiling), ceiling
}

func applyRunPolicy(spec *agentdv1.RunSpec, origin agentdv1.RunOrigin, policy HybridPolicy, guard *agentdv1.PolicyGuardrails) error {
	switch spec.GetApprovalMode() {
	case "", "auto", "ask", "auto_safe", "unattended":
	default:
		return &spi.StartupError{Code: agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: "unsupported approval_mode"}
	}
	if spec.GetWarmIdleSeconds() < 0 || spec.GetWarmIdleSeconds() > maxWarmIdleSeconds {
		return policyRejected("warm_idle_seconds must be between 0 and 600")
	}
	if err := applyVisibilityPolicy(spec, guard); err != nil {
		return err
	}
	if origin == originRemote && policy.remoteDispatchMode() == "disabled" {
		return policyRejected("remote dispatch is disabled")
	}
	if err := checkWorkspacePolicy(spec.GetWorkspace(), origin, policy, guard, false); err != nil {
		return err
	}
	if slices.Contains(guard.GetDeniedRuntimes(), spec.GetRuntimeId()) ||
		(len(guard.GetAllowedRuntimes()) > 0 && !slices.Contains(guard.GetAllowedRuntimes(), spec.GetRuntimeId())) {
		return policyRejected("runtime is disallowed by policy")
	}
	if spec.GetModel() != "" && len(guard.GetAllowedModels()) > 0 && !slices.Contains(guard.GetAllowedModels(), spec.GetModel()) {
		return policyRejected("model is disallowed by policy")
	}
	if limit := guard.GetMaxDurationSeconds(); limit > 0 && (spec.GetMaxDurationSeconds() < 0 || spec.GetMaxDurationSeconds() > limit) {
		return policyRejected("requested run duration exceeds policy")
	}
	if err := applyWatchdogPolicy(spec, guard); err != nil {
		return err
	}
	if origin == originLocal {
		if spec.GetCollaborationMode() == shared && !localCollaborationAllowed(guard) {
			return policyRejected("shared local collaboration is disabled by policy")
		}
		if spec.GetLocalSyncMode() < 0 || spec.GetLocalSyncMode() > syncFull {
			return policyRejected("invalid local sync mode")
		}
		_, profileCeiling := syncBounds(policy, nil)
		if spec.GetLocalSyncMode() > profileCeiling {
			return policyRejected("requested local sync mode exceeds profile policy")
		}
	}
	return nil
}

func applyWatchdogPolicy(spec *agentdv1.RunSpec, guard *agentdv1.PolicyGuardrails) error {
	if spec.GetIdleTimeoutSeconds() < 0 || spec.GetToolIdleTimeoutSeconds() < 0 || spec.GetInteractionTimeoutSeconds() < 0 {
		return policyRejected("run watchdog timeouts must be non-negative")
	}
	if limit := guard.GetMaxIdleTimeoutSeconds(); limit > 0 && spec.GetIdleTimeoutSeconds() > limit {
		return policyRejected("requested idle timeout exceeds policy")
	}
	if limit := guard.GetMaxInteractionTimeoutSeconds(); limit > 0 && spec.GetInteractionTimeoutSeconds() > limit {
		return policyRejected("requested interaction timeout exceeds policy")
	}
	spec.IdleTimeoutSeconds = watchdogTimeout(spec.GetIdleTimeoutSeconds(), guard.GetDefaultIdleTimeoutSeconds(), guard.GetMaxIdleTimeoutSeconds())
	spec.ToolIdleTimeoutSeconds = watchdogTimeout(spec.GetToolIdleTimeoutSeconds(), guard.GetDefaultToolIdleTimeoutSeconds(), 0)
	spec.InteractionTimeoutSeconds = watchdogTimeout(spec.GetInteractionTimeoutSeconds(), guard.GetDefaultInteractionTimeoutSeconds(), guard.GetMaxInteractionTimeoutSeconds())
	return nil
}

func watchdogTimeout(requested, fallback, limit int32) int32 {
	if requested > 0 {
		return requested
	}
	if limit > 0 && (fallback <= 0 || fallback > limit) {
		return limit
	}
	return max(0, fallback)
}

func checkWorkspacePolicy(workspace *agentdv1.WorkspaceSpec, origin agentdv1.RunOrigin, policy HybridPolicy, guard *agentdv1.PolicyGuardrails, resolved bool) error {
	mode := workspace.GetMode()
	if origin == originRemote && (workspace == nil || mode == localDir || resolved && mode == 0) {
		if policy.remoteDispatchMode() == "isolated_only" {
			return policyRejected("remote dispatch mode isolated_only requires an isolated workspace")
		}
		if guard.GetRequireIsolatedRemoteWorkspace() {
			return policyRejected("remote runs require an isolated workspace")
		}
	}
	if allowed := guard.GetAllowedWorkspaceModes(); len(allowed) > 0 &&
		mode != agentdv1.WorkspaceMode_WORKSPACE_MODE_UNSPECIFIED && !slices.Contains(allowed, mode) {
		return policyRejected("workspace mode is disallowed by policy")
	}
	return nil
}

func (k *Kernel) mergeRunCapabilities(ctx context.Context, spec *agentdv1.RunSpec, origin agentdv1.RunOrigin, policy HybridPolicy, bundle *agentdv1.CapabilityBundle) error {
	guard := bundle.GetPolicy()
	if err := applyRunPolicy(spec, origin, policy, guard); err != nil {
		return err
	}
	if spec.GetForkAnchor() != "" && !spec.GetForkSession() {
		return unsupportedSessionOption("fork_anchor requires fork_session")
	}
	if spec.GetForkSession() {
		if err := k.checkForkCapability(ctx, spec); err != nil {
			return err
		}
	}
	if limit := guard.GetMaxDurationSeconds(); limit > 0 && spec.GetMaxDurationSeconds() == 0 {
		spec.MaxDurationSeconds = limit
	}
	if origin == originRemote {
		spec.CollaborationMode, spec.LocalSyncMode = shared, syncOff
	} else {
		if spec.GetCollaborationMode() != shared {
			spec.CollaborationMode = localOnly
		}
		floor, ceiling := syncBounds(policy, guard)
		if spec.GetLocalSyncMode() == agentdv1.LocalSyncMode_LOCAL_SYNC_MODE_UNSPECIFIED {
			spec.LocalSyncMode = ceiling
		} else {
			spec.LocalSyncMode = max(floor, min(spec.GetLocalSyncMode(), ceiling))
		}
	}
	for _, server := range spec.GetMcpServers() {
		if server.GetAllowEphemeralBearerToken() {
			return policyRejected("only platform MCP defaults may request ephemeral credentials")
		}
	}
	if bundle == nil {
		return nil
	}
	caps := k.probeOptionalMCP(ctx, spec.GetRuntimeId(), bundle.GetMcpServers())
	if err := mergeMCPServers(spec, bundle.GetMcpServers(), caps); err != nil {
		return err
	}
	layers := slices.Clone(bundle.GetInstructionLayers())
	slices.SortStableFunc(layers, func(a, b *agentdv1.InstructionLayer) int {
		if priority := cmp.Compare(a.GetPriority(), b.GetPriority()); priority != 0 {
			return priority
		}
		return cmp.Compare(a.GetId(), b.GetId())
	})
	instructions := make([]string, 0, len(layers)+1)
	for _, layer := range layers {
		if layer.GetContent() != "" {
			instructions = append(instructions, layer.GetContent())
		}
	}
	if spec.GetSystemInstructions() != "" {
		instructions = append(instructions, spec.GetSystemInstructions())
	}
	spec.SystemInstructions = strings.Join(instructions, "\n\n")
	if workspace := spec.GetWorkspace(); workspace != nil && len(bundle.GetEnvDefaults()) > 0 {
		if workspace.EnvVars == nil {
			workspace.EnvVars = make(map[string]string)
		}
		for key, value := range bundle.GetEnvDefaults() {
			if _, exists := workspace.EnvVars[key]; !exists {
				workspace.EnvVars[key] = value
			}
		}
	}
	return nil
}

func targetsRuntime(server *agentdv1.McpServerSpec, runtimeID string) bool {
	return matchesRuntime(server.GetTargetRuntimes(), runtimeID)
}

func (k *Kernel) probeOptionalMCP(ctx context.Context, runtimeID string, defaults []*agentdv1.McpServerSpec) *agentdv1.RuntimeCapabilities {
	for _, server := range defaults {
		if !server.GetOptional() || !targetsRuntime(server, runtimeID) {
			continue
		}
		driver, ok := k.runtimes.Get(runtimeID)
		if !ok {
			return nil
		}
		desc, err := driver.Probe(ctx, agentdv1.ProbeLevel_PROBE_LEVEL_LOCAL)
		if err == nil {
			return desc.GetCapabilities()
		}
		return nil
	}
	return nil
}

func mergeMCPServers(spec *agentdv1.RunSpec, defaults []*agentdv1.McpServerSpec, caps *agentdv1.RuntimeCapabilities) error {
	servers := make([]*agentdv1.McpServerSpec, 0, len(defaults)+len(spec.GetMcpServers()))
	index := make(map[string]int)
	locked := make(map[string]bool)
	add := func(server *agentdv1.McpServerSpec) {
		if i, exists := index[server.GetName()]; exists {
			servers[i] = server
			return
		}
		index[server.GetName()] = len(servers)
		servers = append(servers, server)
	}
	for _, server := range defaults {
		if server == nil || !targetsRuntime(server, spec.GetRuntimeId()) {
			continue
		}
		locked[server.GetName()] = locked[server.GetName()] || server.GetLocked()
		if server.GetOptional() && caps != nil &&
			((server.GetTransport() == "http" && !caps.GetSupportsMcpHttp()) ||
				(server.GetTransport() == "stdio" && !caps.GetSupportsMcpStdio())) {
			continue
		}
		add(proto.CloneOf(server))
	}
	for _, server := range spec.GetMcpServers() {
		if server != nil {
			if locked[server.GetName()] {
				return policyRejected("run cannot override a locked MCP server")
			}
			add(server)
		}
	}
	spec.McpServers = servers
	return nil
}

func (k *Kernel) newRunRedactor(spec *agentdv1.RunSpec) *Redactor {
	r := k.trackStartupRedactor()
	for _, value := range spec.GetRunCredentials() {
		r.registerKnownSecret(value)
	}
	return r
}

func registerMCPSecrets(r *Redactor, servers []*agentdv1.McpServerSpec) {
	for _, server := range servers {
		r.registerKnownSecret(server.GetBearerToken())
		registerEnvSecrets(r, server.GetEnv())
	}
}

func registerEnvSecrets(r *Redactor, env map[string]string) {
	for key, value := range env {
		if _, matched := r.Scrub(value); sensitiveEnvKey(key) || matched {
			r.registerKnownSecret(value)
		}
	}
}

func sensitiveEnvKey(key string) bool {
	key = strings.ReplaceAll(strings.ToUpper(key), "-", "_")
	for _, marker := range []string{
		"TOKEN", "SECRET", "PASSWORD", "PASSWD", "API_KEY", "APIKEY", "PRIVATE_KEY",
		"CREDENTIAL", "AUTH", "ACCESS_KEY", "COOKIE", "DSN", "CONNECTION_STRING",
	} {
		if strings.Contains(key, marker) {
			return true
		}
	}
	return false
}

func (k *Kernel) redactCapabilityBundle(bundle *agentdv1.CapabilityBundle) *agentdv1.CapabilityBundle {
	if bundle == nil {
		return nil
	}
	bundle = proto.CloneOf(bundle)
	bundle.ProtoReflect().SetUnknown(nil)
	if stamp := bundle.GetUpdatedAt(); stamp != nil {
		stamp.ProtoReflect().SetUnknown(nil)
	}
	r := k.newRedactor()
	registerMCPSecrets(r, bundle.GetMcpServers())
	registerEnvSecrets(r, bundle.GetEnvDefaults())
	for _, provider := range bundle.GetModelProviders() {
		registerModelProviderSecrets(r, provider)
	}
	for _, provider := range bundle.GetModelProviders() {
		if provider != nil {
			redactModelProvider(r, provider)
		}
	}
	registerSkillTransferSecrets(r, bundle.GetSkills())
	stripSkillTransfers(bundle.GetSkills())
	for _, skill := range bundle.GetSkills() {
		if skill != nil {
			scrubHookMessage(r, skill.ProtoReflect())
		}
	}
	bundle.BundleVersion = scrub(r, bundle.GetBundleVersion())
	bundle.EnvDefaults = maskedEnv(r, bundle.GetEnvDefaults())
	bundle.Metadata = scrubLabels(r, bundle.GetMetadata(), true)
	for _, server := range bundle.GetMcpServers() {
		if server == nil {
			continue
		}
		server.ProtoReflect().SetUnknown(nil)
		server.BearerToken = ""
		server.Endpoint = scrub(r, safeRepositoryURL(server.GetEndpoint()))
		server.Name, server.Command = scrub(r, server.GetName()), scrub(r, server.GetCommand())
		server.Transport = scrub(r, server.GetTransport())
		scrubStrings(r, server.Args)
		scrubStrings(r, server.AllowedTools)
		scrubStrings(r, server.TargetRuntimes)
		server.Env = maskedEnv(r, server.GetEnv())
	}
	for _, layer := range bundle.GetInstructionLayers() {
		if layer != nil {
			layer.ProtoReflect().SetUnknown(nil)
			layer.Id, layer.Scope, layer.Content = scrub(r, layer.GetId()), scrub(r, layer.GetScope()), scrub(r, layer.GetContent())
		}
	}
	if guard := bundle.GetPolicy(); guard != nil {
		guard.ProtoReflect().SetUnknown(nil)
		scrubStrings(r, guard.AllowedRuntimes)
		scrubStrings(r, guard.DeniedRuntimes)
		scrubStrings(r, guard.AllowedModels)
	}
	return bundle
}

func scrub(r *Redactor, value string) string {
	out, _ := r.Scrub(value)
	return out
}

func scrubStrings(r *Redactor, values []string) {
	for i, value := range values {
		values[i] = scrub(r, value)
	}
}

func maskedEnv(r *Redactor, env map[string]string) map[string]string {
	// Environment values may be credentials even when their names are generic.
	out := maps.Clone(env)
	for key := range out {
		if _, sensitive := r.Scrub(key); sensitive {
			delete(out, key)
		} else {
			out[key] = redactedMarker
		}
	}
	return out
}

func scrubLabels(r *Redactor, labels map[string]string, redactSensitiveKeys bool) map[string]string {
	out := maps.Clone(labels)
	for key, value := range labels {
		cleanKey, redacted := r.Scrub(key)
		if redacted {
			delete(out, key)
			continue
		}
		if redactSensitiveKeys && sensitiveEnvKey(key) {
			out[cleanKey] = redactedMarker
		} else {
			out[cleanKey] = scrub(r, value)
		}
	}
	return out
}

func workspaceSummary(spec *agentdv1.WorkspaceSpec, prepared spi.PreparedWorkspace, r *Redactor) *agentdv1.WorkspaceSummary {
	if spec == nil {
		return nil
	}
	// Keep the workspace reference stable without exposing directory names.
	ref := ""
	if path := spec.GetLocalPath(); path != "" {
		hash := sha256.Sum256([]byte(path))
		ref = hex.EncodeToString(hash[:16])
	}
	branch := prepared.Branch
	if branch == "" {
		branch = spec.GetCheckoutBranch()
	}
	return &agentdv1.WorkspaceSummary{
		Driver: scrub(r, prepared.Driver), Mode: spec.GetMode(), RepoUrl: scrub(r, safeRepositoryURL(spec.GetRepoUrl())),
		BaseRef: scrub(r, spec.GetBaseRef()), CheckoutBranch: scrub(r, branch),
		BaseSha: scrub(r, prepared.BaseSHA), ShadowGit: prepared.ShadowGit, HeadSha: scrub(r, prepared.HeadSHA), WorkspaceRef: ref,
		ManagedWorktree: prepared.ManagedWT, CleanupPolicy: prepared.CleanupPolicy,
	}
}

func safeRepositoryURL(raw string) string {
	if u, err := url.Parse(raw); err == nil && u.Host != "" && u.Opaque == "" {
		u.User, u.RawQuery, u.Fragment, u.RawFragment, u.ForceQuery = nil, "", "", "", false
		return u.String()
	}
	// Preserve host/path from SCP-style remotes while omitting user info.
	if hostPath := raw[strings.LastIndex(raw, "@")+1:]; !strings.ContainsAny(hostPath, "?#% \\") {
		host, path, ok := strings.Cut(hostPath, ":")
		if ok && host != "" && !strings.Contains(host, "/") && !strings.HasPrefix(path, "//") && path != "" {
			if strings.Contains(raw, "@") || strings.Contains(host, ".") {
				return hostPath
			}
		}
	}
	return ""
}
