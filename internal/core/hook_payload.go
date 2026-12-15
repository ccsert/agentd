package core

import (
	"errors"
	"maps"
	"slices"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func maskWorkspace(r *Redactor, w *pb.WorkspaceSpec) {
	if w != nil {
		w.EnvVars = maskedEnv(r, w.EnvVars)
		w.PluginOptions = maskedEnv(r, w.PluginOptions)
		w.RepoCredentialsRef = ""
		w.RepoUrl = safeRepositoryURL(w.RepoUrl)
	}
}

func preparedInfo(p spi.PreparedWorkspace) *pb.PreparedWorkspaceInfo {
	return &pb.PreparedWorkspaceInfo{Driver: p.Driver, Path: p.Path, Branch: p.Branch, HeadSha: p.HeadSHA,
		ManagedWorktree: p.ManagedWT, ContainerId: p.ContainerID, ContainerWorkdir: p.ContainerWorkdir}
}

func mergeHookLabels(dst, src map[string]string) map[string]string {
	if dst == nil {
		return maps.Clone(src)
	}
	maps.Copy(dst, src)
	return dst
}

func registerNamedRedactions(r *Redactor, named map[string]string) {
	for _, placeholder := range slices.Sorted(maps.Keys(named)) {
		secret := named[placeholder]
		if !r.RegisterNamedSecret(placeholder, secret) {
			r.registerKnownSecret(secret)
		}
	}
}

func applyHookExtras(spec *pb.RunSpec, env, metadata, credentials map[string]string, r *Redactor) {
	if len(env) > 0 {
		if spec.Workspace == nil {
			spec.Workspace = &pb.WorkspaceSpec{}
		}
		spec.Workspace.EnvVars = mergeHookLabels(spec.Workspace.EnvVars, env)
	}
	spec.Metadata = mergeHookLabels(spec.Metadata, metadata)
	spec.RunCredentials = mergeHookLabels(spec.RunCredentials, credentials)
	for _, v := range env {
		r.registerKnownSecret(v)
	}
	for _, v := range credentials {
		r.registerKnownSecret(v)
	}
}

func applyHookPatch(spec *pb.RunSpec, bundle *pb.CapabilityBundle, patch *pb.RunSpecPatch, r *Redactor) error {
	registerNamedRedactions(r, patch.GetNamedRedactions())
	if err := applyHookProviderAndSkills(spec, bundle, patch, r); err != nil {
		return err
	}
	if prompt := patch.GetPromptOverride(); prompt != "" {
		spec.Prompt = prompt
	}
	for _, server := range patch.GetExtraMcpServers() {
		if server.GetAllowEphemeralBearerToken() {
			return errors.New("hook cannot set MCP credential policy")
		}
		if server == nil || server.GetName() == "" {
			return errors.New("hook MCP server requires a name")
		}
		for _, locked := range bundle.GetMcpServers() {
			if locked.GetLocked() && locked.GetName() == server.GetName() && targetsRuntime(locked, spec.GetRuntimeId()) {
				return errors.New("hook cannot override a locked MCP server")
			}
		}
	}
	for _, server := range patch.GetExtraMcpServers() {
		i := slices.IndexFunc(spec.McpServers, func(existing *pb.McpServerSpec) bool { return existing.GetName() == server.GetName() })
		if i < 0 {
			spec.McpServers = append(spec.McpServers, proto.CloneOf(server))
		} else {
			spec.McpServers[i] = proto.CloneOf(server)
		}
		r.registerKnownSecret(server.GetBearerToken())
		for _, v := range server.GetEnv() {
			r.registerKnownSecret(v)
		}
	}
	if err := applyMCPBearerTokens(spec, patch.GetMcpBearerTokens()); err != nil {
		return err
	}
	applyHookExtras(spec, patch.GetExtraEnv(), patch.GetExtraMetadata(), patch.GetExtraRunCredentials(), r)
	spec.CorrelationRef = mergeHookLabels(spec.CorrelationRef, patch.GetExtraCorrelationRef())
	if v := patch.GetAppendSystemInstructions(); v != "" {
		if spec.SystemInstructions != "" {
			spec.SystemInstructions += "\n\n"
		}
		spec.SystemInstructions += v
	}
	if v := patch.GetModelOverride(); v != "" {
		spec.Model = v
	}
	if v := patch.GetReasoningEffortOverride(); v != "" {
		spec.ReasoningEffort = v
	}
	if v := patch.GetMaxDurationSecondsOverride(); v != 0 {
		spec.MaxDurationSeconds = v
	}
	return nil
}

// Hook requests use only string-to-string maps. Discard unknown wire fields
// throughout the clone before exposing it to extensions.
func scrubHookMessage(r *Redactor, m protoreflect.Message) {
	m.SetUnknown(nil)
	m.Range(func(f protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case f.IsMap():
			values := v.Map()
			clean := make(map[string]string, values.Len())
			values.Range(func(key protoreflect.MapKey, value protoreflect.Value) bool {
				clean[key.String()] = value.String()
				return true
			})
			values.Range(func(key protoreflect.MapKey, _ protoreflect.Value) bool { values.Clear(key); return true })
			for key, value := range scrubLabels(r, clean, true) {
				values.Set(protoreflect.ValueOfString(key).MapKey(), protoreflect.ValueOfString(value))
			}
		case f.IsList():
			list := v.List()
			for i := 0; i < list.Len(); i++ {
				switch f.Kind() {
				case protoreflect.MessageKind:
					if list.Get(i).Message().IsValid() {
						scrubHookMessage(r, list.Get(i).Message())
					}
				case protoreflect.StringKind:
					list.Set(i, protoreflect.ValueOfString(scrub(r, list.Get(i).String())))
				}
			}
		case f.Kind() == protoreflect.StringKind:
			m.Set(f, protoreflect.ValueOfString(scrub(r, v.String())))
		case f.Kind() == protoreflect.BytesKind:
			m.Clear(f)
		case f.Kind() == protoreflect.MessageKind:
			if v.Message().IsValid() {
				scrubHookMessage(r, v.Message())
			}
		}
		return true
	})
}
