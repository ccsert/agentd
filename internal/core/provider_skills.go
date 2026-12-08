package core

import (
	"fmt"
	"regexp"
	"slices"
	"strings"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

const lockedModelProvider = "model provider is locked by platform policy"

var (
	providerKeyReference    = regexp.MustCompile(`^\{\{agentd:secret:[a-z][a-z0-9_-]{0,63}\}\}$`)
	providerHeaderReference = regexp.MustCompile(`^(?:(?:Bearer|Basic|Token)\s+)?\{\{agentd:secret:[a-z][a-z0-9_-]{0,63}\}\}$`)
)

func matchesRuntime(targets []string, runtimeID string) bool {
	return len(targets) == 0 || slices.Contains(targets, runtimeID)
}

func platformModelProvider(bundle *pb.CapabilityBundle, runtimeID string) *pb.ModelProviderConfig {
	var fallback *pb.ModelProviderConfig
	for _, provider := range bundle.GetModelProviders() {
		if provider == nil || !matchesRuntime(provider.GetTargetRuntimes(), runtimeID) {
			continue
		}
		if provider.GetLocked() {
			return provider
		}
		if fallback == nil {
			fallback = provider
		}
	}
	return fallback
}

func mergeProviderAndSkills(spec *pb.RunSpec, bundle *pb.CapabilityBundle) error {
	platform := platformModelProvider(bundle, spec.GetRuntimeId())
	override := spec.GetModelProvider()
	if override == nil || proto.Equal(override, &pb.ModelProviderConfig{}) {
		spec.ModelProvider = proto.CloneOf(platform)
	} else if platform.GetLocked() && !proto.Equal(platform, override) {
		return policyRejected(lockedModelProvider)
	}
	if spec.GetModel() == "" {
		spec.Model = spec.GetModelProvider().GetDefaultModel()
	}

	skills := newSkillSet(spec.GetRuntimeId())
	if err := skills.add(bundle.GetSkills(), true); err != nil {
		return err
	}
	if err := skills.add(spec.GetSkills(), false); err != nil {
		return err
	}
	spec.Skills = skills.items
	return nil
}

type skillSet struct {
	runtimeID string
	items     []*pb.SkillSpec
	indices   map[string]int
	locked    map[string]bool
}

func newSkillSet(runtimeID string) *skillSet {
	return &skillSet{runtimeID: runtimeID, indices: make(map[string]int), locked: make(map[string]bool)}
}

func (s *skillSet) add(entries []*pb.SkillSpec, platform bool) error {
	for _, skill := range entries {
		if !matchesRuntime(skill.GetTargetRuntimes(), s.runtimeID) {
			continue
		}
		name := skill.GetName()
		if err := spi.ValidateSkillName(name); err != nil {
			return policyRejected(err.Error())
		}
		if skill.GetSourceDir() == "" && skill.GetContent() == "" {
			return policyRejected(fmt.Sprintf("skill %q requires source_dir or content", name))
		}
		if s.locked[name] {
			if platform {
				continue
			}
			return policyRejected(fmt.Sprintf("skill %q is locked by platform policy", name))
		}
		if i, ok := s.indices[name]; ok {
			s.items[i] = proto.CloneOf(skill)
		} else {
			s.indices[name] = len(s.items)
			s.items = append(s.items, proto.CloneOf(skill))
		}
		s.locked[name] = platform && skill.GetLocked()
	}
	return nil
}

func applyHookProviderAndSkills(spec *pb.RunSpec, bundle *pb.CapabilityBundle, patch *pb.RunSpecPatch, r *Redactor) error {
	if override := patch.GetModelProviderOverride(); override != nil {
		registerModelProviderSecrets(r, override)
		platform := platformModelProvider(bundle, spec.GetRuntimeId())
		if platform.GetLocked() && !lockedProviderMatchesHookOverride(platform, override) {
			return policyRejected(lockedModelProvider)
		}
		spec.ModelProvider = proto.CloneOf(override)
	}
	if len(patch.GetExtraSkills()) == 0 {
		return nil
	}
	skills := newSkillSet(spec.GetRuntimeId())
	if err := skills.add(spec.GetSkills(), false); err != nil {
		return err
	}
	for _, platform := range bundle.GetSkills() {
		if platform.GetLocked() && matchesRuntime(platform.GetTargetRuntimes(), spec.GetRuntimeId()) {
			skills.locked[platform.GetName()] = true
		}
	}
	if err := skills.add(patch.GetExtraSkills(), false); err != nil {
		return err
	}
	spec.Skills = skills.items
	return nil
}

func lockedProviderMatchesHookOverride(platform, override *pb.ModelProviderConfig) bool {
	if proto.Equal(platform, override) {
		return true
	}
	left := proto.CloneOf(platform)
	right := proto.CloneOf(override)
	if providerKeyReference.MatchString(left.GetApiKey()) {
		left.ApiKey = ""
		right.ApiKey = ""
	}
	for k, v := range left.GetHeaders() {
		if providerHeaderReference.MatchString(strings.TrimSpace(v)) {
			delete(left.Headers, k)
			delete(right.Headers, k)
		}
	}
	return proto.Equal(left, right)
}

func restoreProviderPlaceholderRefs(dst, src *pb.ModelProviderConfig) {
	if dst == nil || src == nil {
		return
	}
	if key := src.GetApiKey(); providerKeyReference.MatchString(key) {
		dst.ApiKey = key
	}
	for k, v := range src.GetHeaders() {
		if providerHeaderReference.MatchString(strings.TrimSpace(v)) {
			if dst.Headers == nil {
				dst.Headers = make(map[string]string)
			}
			dst.Headers[k] = v
		}
	}
}

func registerModelProviderSecrets(r *Redactor, provider *pb.ModelProviderConfig) {
	if key := provider.GetApiKey(); !providerKeyReference.MatchString(key) {
		r.registerKnownSecret(key)
	}
	for key, value := range provider.GetHeaders() {
		if providerHeaderReference.MatchString(strings.TrimSpace(value)) {
			continue
		}
		if _, matched := r.Scrub(value); sensitiveEnvKey(key) || matched {
			r.registerKnownSecret(value)
		}
		if !strings.EqualFold(key, "Authorization") && !strings.EqualFold(key, "Proxy-Authorization") {
			continue
		}
		if _, credential, ok := strings.Cut(value, " "); ok {
			r.registerKnownSecret(strings.TrimSpace(credential))
		}
	}
}

func redactModelProvider(r *Redactor, provider *pb.ModelProviderConfig) {
	provider.ApiKey = ""
	provider.BaseUrl = safeRepositoryURL(provider.GetBaseUrl())
	scrubHookMessage(r, provider.ProtoReflect())
}

func capabilityBundleForCache(bundle *pb.CapabilityBundle) *pb.CapabilityBundle {
	if len(bundle.GetModelProviders()) == 0 {
		return bundle
	}
	cached := proto.CloneOf(bundle)
	r := NewRedactor()
	for _, provider := range bundle.GetModelProviders() {
		registerModelProviderSecrets(r, provider)
	}
	for i, provider := range cached.GetModelProviders() {
		if provider == nil {
			continue
		}
		orig := bundle.GetModelProviders()[i]
		redactModelProvider(r, provider)
		for name, value := range provider.Headers {
			if value == redactedMarker {
				delete(provider.Headers, name)
			}
		}
		restoreProviderPlaceholderRefs(provider, orig)
	}
	return cached
}

func (k *Kernel) WithAllowedSkillRoots(roots ...string) *Kernel {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.allowedSkillRoots = append([]string(nil), roots...)
	return k
}

func (k *Kernel) materializeSkills(skills []*pb.SkillSpec) (*spi.MaterializedSkills, error) {
	if len(skills) == 0 {
		return nil, nil
	}
	k.mu.RLock()
	roots := append([]string(nil), k.allowedSkillRoots...)
	k.mu.RUnlock()
	return spi.MaterializeSkillsIn(k.scratchDir(), skills, roots)
}
