// SPDX-License-Identifier: Apache-2.0

package main

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"

	"agentd.dev/agentd/internal/vault"
	"agentd.dev/agentd/internal/version"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	pluginName     = "agentd-hook-secret-vault"
	maxTrackedRuns = 4096
)

type trackedRun struct {
	id         string
	envByAlias map[string]string
}

type vaultServer struct {
	pb.UnimplementedHookPluginServiceServer
	opts options

	mu       sync.Mutex
	runs     map[string]*list.Element
	runOrder list.List
}

func newVaultServer(opts options) *vaultServer {
	return &vaultServer{opts: opts, runs: make(map[string]*list.Element)}
}

func (*vaultServer) GetHookPluginManifest(context.Context, *pb.GetHookPluginManifestRequest) (*pb.GetHookPluginManifestResponse, error) {
	return &pb.GetHookPluginManifestResponse{
		PluginName: pluginName, PluginVersion: version.Version, ApiVersion: "1",
		HookPoints: []pb.HookPoint{
			pb.HookPoint_HOOK_POINT_BEFORE_START_RUN,
			pb.HookPoint_HOOK_POINT_BEFORE_DELIVER_INPUT,
			pb.HookPoint_HOOK_POINT_AFTER_RUN_COMPLETED,
		},
		DefaultFailurePolicy: pb.HookFailurePolicy_HOOK_FAILURE_POLICY_FAIL_CLOSED,
		DefaultTimeoutMs:     5000, Priority: 5, OptionSchemas: optionSchemas(),
	}, nil
}

func collectReferences(aliases map[string]bool, text string, parts []*pb.InputPart) {
	for _, alias := range vault.ExtractReferences(text) {
		aliases[alias] = true
	}
	for _, part := range parts {
		for _, alias := range vault.ExtractReferences(part.GetText()) {
			aliases[alias] = true
		}
	}
}

func (s *vaultServer) BeforeStartRun(ctx context.Context, req *pb.BeforeStartRunRequest) (*pb.BeforeStartRunResponse, error) {
	spec := req.GetSpec()
	explicit := make(map[string]bool)
	collectReferences(explicit, spec.GetPrompt(), spec.GetInputParts())
	collectReferences(explicit, spec.GetSystemInstructions(), nil)
	for _, alias := range splitList(spec.GetMetadata()["vault_refs"]) {
		if vault.ValidateName(alias) != nil {
			if s.opts.strictMode {
				return &pb.BeforeStartRunResponse{DenyReason: "invalid vault secret alias in run metadata"}, nil
			}
			continue
		}
		explicit[alias] = true
	}
	envRequested := maps.Clone(explicit)
	provider := spec.GetModelProvider()
	providerRefs := make(map[string]bool)
	collectReferences(providerRefs, provider.GetApiKey(), nil)
	for _, value := range provider.GetHeaders() {
		collectReferences(providerRefs, value, nil)
	}
	maps.Copy(explicit, providerRefs)
	requested := maps.Clone(explicit)
	runtimeID := spec.GetRuntimeId()
	for _, tag := range s.opts.autoInjectTags {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		listed, err := vault.List(s.opts.vaultConfig, tag)
		if err != nil {
			return nil, status.Error(codes.Internal, "cannot list tagged vault secrets")
		}
		for _, summary := range listed {
			if vault.AuthorizeForRun(summary.SecretMeta, runtimeID) == nil {
				requested[summary.Name] = true
				envRequested[summary.Name] = true
			}
		}
	}

	patch := &pb.RunSpecPatch{
		ExtraEnv:            make(map[string]string),
		ExtraRunCredentials: make(map[string]string),
		NamedRedactions:     make(map[string]string),
	}
	envByAlias := make(map[string]string)
	var annotations, aliases, instructions, replacements []string
	for _, alias := range slices.Sorted(maps.Keys(requested)) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		summary, value, err := vault.Reveal(s.opts.vaultConfig, alias)
		if err != nil && !errors.Is(err, vault.ErrSecretNotFound) {
			return nil, status.Error(codes.Internal, "cannot read vault secret")
		}
		unauthorized := vault.AuthorizeForRun(summary.SecretMeta, runtimeID) != nil
		if err != nil || unauthorized {
			// Tag matches are optional when their authorization changes.
			if s.opts.strictMode && (explicit[alias] || !unauthorized) {
				return &pb.BeforeStartRunResponse{
					DenyReason: fmt.Sprintf("vault secret %q is not available or not authorized for runtime %q", alias, runtimeID),
				}, nil
			}
			continue
		}
		envVar, placeholder := summary.EnvVar, summary.Placeholder
		patch.NamedRedactions[placeholder] = value
		aliases = append(aliases, alias)
		if providerRefs[alias] {
			replacements = append(replacements, placeholder, value)
		}
		if !envRequested[alias] {
			continue
		}
		if _, exists := patch.ExtraEnv[envVar]; exists {
			return &pb.BeforeStartRunResponse{DenyReason: fmt.Sprintf("conflicting env var %q for vault secrets", envVar)}, nil
		}
		patch.ExtraEnv[envVar] = value
		patch.ExtraRunCredentials[alias] = value
		envByAlias[alias] = envVar
		instructions = append(instructions, fmt.Sprintf("- $%s (placeholder %s)", envVar, placeholder))
		if strings.Contains(spec.GetPrompt(), placeholder) {
			annotations = append(annotations, placeholder, annotate(envVar, placeholder))
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.opts.magpieExportPath != "" {
		if _, err := vault.WriteMagpieExport(s.opts.vaultConfig, s.opts.magpieExportPath, vault.ExportOptions{IncludeValues: false}); err != nil {
			slog.Warn("secret vault could not sync the Magpie placeholder catalog")
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(aliases) == 0 {
		return &pb.BeforeStartRunResponse{Allow: true}, nil
	}
	if s.opts.rewritePromptMode == annotateEnv && len(annotations) > 0 {
		patch.PromptOverride = secretReplacer(annotations, patch.NamedRedactions).Replace(spec.GetPrompt())
	}
	if len(replacements) > 0 {
		override := proto.CloneOf(provider)
		replacer := strings.NewReplacer(replacements...)
		override.ApiKey = replacer.Replace(provider.GetApiKey())
		for key, value := range provider.GetHeaders() {
			override.Headers[key] = replacer.Replace(value)
		}
		patch.ModelProviderOverride = override
	}
	if len(instructions) > 0 {
		patch.AppendSystemInstructions = "Use these environment variables directly when a task needs their credentials. Never print raw secret values.\n" +
			strings.Join(instructions, "\n")
	}
	patch.ExtraMetadata = map[string]string{"vault_injected": strings.Join(aliases, ",")}
	runID := req.GetContext().GetRunId()
	if runID == "" {
		runID = spec.GetRunId()
	}
	if len(envByAlias) > 0 {
		s.remember(runID, envByAlias)
	}
	return &pb.BeforeStartRunResponse{Allow: true, Patch: patch}, nil
}

func (s *vaultServer) BeforeDeliverInput(ctx context.Context, req *pb.BeforeDeliverInputRequest) (*pb.BeforeDeliverInputResponse, error) {
	input := req.GetInput()
	references := make(map[string]bool)
	collectReferences(references, input.GetContent(), input.GetParts())
	response := &pb.BeforeDeliverInputResponse{Allow: true}
	if len(references) == 0 {
		return response, nil
	}
	injected := s.injected(req.GetContext().GetRunId())
	named := make(map[string]string)
	var annotations []string
	for _, alias := range slices.Sorted(maps.Keys(references)) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		envVar, ok := injected[alias]
		if !ok {
			if s.opts.strictMode {
				return &pb.BeforeDeliverInputResponse{DenyReason: fmt.Sprintf(
					"vault secret %q was not injected when run started; start or fork a run with --secret %s", alias, alias)}, nil
			}
			continue
		}
		summary, value, err := vault.Reveal(s.opts.vaultConfig, alias)
		switch {
		case errors.Is(err, vault.ErrSecretNotFound):
			if s.opts.strictMode {
				return &pb.BeforeDeliverInputResponse{DenyReason: fmt.Sprintf("vault secret %q is no longer available", alias)}, nil
			}
			continue
		case err != nil:
			return nil, status.Error(codes.Internal, "cannot read vault secret")
		}
		named[summary.Placeholder] = value
		annotations = append(annotations, summary.Placeholder, annotate(envVar, summary.Placeholder))
	}
	if len(named) == 0 {
		return response, nil
	}
	response.NamedRedactions = named
	if s.opts.rewritePromptMode == annotateEnv {
		replacer := secretReplacer(annotations, named)
		mutated := proto.CloneOf(input)
		mutated.Content = replacer.Replace(input.GetContent())
		for _, part := range mutated.GetParts() {
			if part != nil {
				part.Text = replacer.Replace(part.GetText())
			}
		}
		response.MutatedInput = mutated
	}
	return response, nil
}

func annotate(envVar, placeholder string) string {
	return fmt.Sprintf("$%s (%s)", envVar, placeholder)
}

// Rewrite existing placeholders and scrub any accompanying copy of a known
// value in one pass, so replacements are never processed a second time.
func secretReplacer(annotations []string, named map[string]string) *strings.Replacer {
	placeholders := slices.Sorted(maps.Keys(named))
	slices.SortStableFunc(placeholders, func(a, b string) int {
		return len(named[b]) - len(named[a])
	})
	for _, placeholder := range placeholders {
		annotations = append(annotations, named[placeholder], placeholder)
	}
	return strings.NewReplacer(annotations...)
}

func (s *vaultServer) remember(id string, envByAlias map[string]string) {
	if id == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if entry := s.runs[id]; entry != nil {
		s.runOrder.Remove(entry)
	}
	s.runs[id] = s.runOrder.PushBack(trackedRun{id: id, envByAlias: envByAlias})
	if len(s.runs) > maxTrackedRuns {
		oldest := s.runOrder.Front()
		delete(s.runs, oldest.Value.(trackedRun).id)
		s.runOrder.Remove(oldest)
	}
}

func (s *vaultServer) injected(id string) map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if entry := s.runs[id]; entry != nil {
		return entry.Value.(trackedRun).envByAlias
	}
	return nil
}

func (s *vaultServer) AfterRunCompleted(_ context.Context, req *pb.AfterRunCompletedRequest) (*pb.AfterRunCompletedResponse, error) {
	id := req.GetContext().GetRunId()
	s.mu.Lock()
	if entry := s.runs[id]; entry != nil {
		s.runOrder.Remove(entry)
		delete(s.runs, id)
	}
	s.mu.Unlock()
	return &pb.AfterRunCompletedResponse{ExtraMetadata: map[string]string{"vault_audited": "true"}}, nil
}
