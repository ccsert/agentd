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
	providerKeyReference    = regexp.MustCompile(`^` + providerReferencePattern + `$`)
	providerHeaderReference = regexp.MustCompile(`^(?:(?:Bearer|Basic|Token)\s+)?` + providerReferencePattern + `$`)
	providerReference       = regexp.MustCompile(providerReferencePattern)
)

const providerReferencePattern = `\{\{agentd:secret:[a-z][a-z0-9_-]{0,63}\}\}`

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

func mergeProviderAndSkills(spec *pb.RunSpec, bundle *pb.CapabilityBundle, r *Redactor) error {
	platform := platformModelProvider(bundle, spec.GetRuntimeId())
	override := spec.GetModelProvider()
	if override == nil || proto.Equal(override, &pb.ModelProviderConfig{}) {
		spec.ModelProvider = proto.CloneOf(platform)
	} else if platform.GetLocked() {
		if platform.GetAllowEphemeralApiKey() && lockedProviderAcceptsRunKey(platform, override) {
			spec.ModelProvider = proto.CloneOf(platform)
			spec.ModelProvider.ApiKey = override.GetApiKey()
		} else if !proto.Equal(platform, override) {
			return policyRejected(lockedModelProvider)
		}
	}
	registerModelProviderSecrets(r, spec.GetModelProvider())
	if spec.GetModel() == "" {
		spec.Model = spec.GetModelProvider().GetDefaultModel()
	}

	skills := newSkillSet(spec.GetRuntimeId())
	if err := skills.add(bundle.GetSkills(), true); err != nil {
		return policyRejected(scrub(r, err.Error()))
	}
	if err := skills.add(spec.GetSkills(), false); err != nil {
		return policyRejected(scrub(r, err.Error()))
	}
	spec.Skills = skills.items
	return nil
}

func lockedProviderAcceptsRunKey(platform, override *pb.ModelProviderConfig) bool {
	if override.GetApiKey() != "" && proto.Equal(override, &pb.ModelProviderConfig{ApiKey: override.GetApiKey()}) {
		return true
	}
	comparison := proto.CloneOf(override)
	comparison.ApiKey = platform.GetApiKey()
	// Proto3 scalar booleans have no presence. False on this override can mean omitted.
	comparison.Locked = platform.GetLocked()
	comparison.AllowEphemeralApiKey = platform.GetAllowEphemeralApiKey()
	return proto.Equal(platform, comparison)
}

func validateProviderCredentials(provider, platform *pb.ModelProviderConfig) error {
	const unresolved = "unresolved model provider credential placeholder"
	const missing = "missing required model provider credential"
	if providerReference.MatchString(provider.GetApiKey()) {
		return policyRejected(unresolved)
	}
	for _, value := range provider.GetHeaders() {
		if providerReference.MatchString(value) {
			return policyRejected(unresolved)
		}
	}
	if !platform.GetLocked() {
		return nil
	}
	missingKey := strings.TrimSpace(provider.GetApiKey()) == ""
	if missingKey && providerReference.MatchString(platform.GetApiKey()) {
		return policyRejected(missing)
	}
	for key, value := range platform.GetHeaders() {
		if providerReference.MatchString(value) && strings.TrimSpace(provider.GetHeaders()[key]) == "" {
			return policyRejected(missing)
		}
	}
	if missingKey && platform.GetAllowEphemeralApiKey() && platform.GetApiKey() == "" {
		return policyRejected("locked model provider requires an ephemeral api_key")
	}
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
		transfer := skill.GetBundleTransfer()
		cachedPlatformSkill := platform && validSnapshotSHA(transfer.GetExpectedSha256())
		if skill.GetSourceDir() == "" && skill.GetContent() == "" && len(skill.GetFiles()) == 0 &&
			transfer.GetDownloadUrl() == "" && !cachedPlatformSkill {
			return policyRejected(fmt.Sprintf("skill %q requires source_dir, content, files, or a bundle download", name))
		}
		if s.locked[name] {
			if platform {
				continue
			}
			return policyRejected(fmt.Sprintf("skill %q is locked by platform policy", name))
		}
		if transfer.GetDownloadUrl() != "" && !validSnapshotSHA(transfer.GetExpectedSha256()) {
			return policyRejected("skill bundle requires a valid expected_sha256")
		}
		candidate := proto.CloneOf(skill)
		if transfer.GetDownloadUrl() == "" && !cachedPlatformSkill {
			candidate.BundleTransfer = nil
		}
		if i, ok := s.indices[name]; ok {
			s.items[i] = candidate
		} else {
			s.indices[name] = len(s.items)
			s.items = append(s.items, candidate)
		}
		s.locked[name] = platform && skill.GetLocked()
	}
	return nil
}

func applyHookProviderAndSkills(spec *pb.RunSpec, bundle *pb.CapabilityBundle, patch *pb.RunSpecPatch, r *Redactor) error {
	if override := patch.GetModelProviderOverride(); override != nil {
		platform := platformModelProvider(bundle, spec.GetRuntimeId())
		override = proto.CloneOf(override)
		if platform.GetLocked() && platform.GetAllowEphemeralApiKey() {
			// A hook may echo the masked Run key while resolving a header.
			current := spec.GetModelProvider().GetApiKey()
			if masked, changed := r.Scrub(current); changed && override.GetApiKey() == masked {
				override.ApiKey = current
			}
		}
		registerModelProviderSecrets(r, override)
		if platform.GetLocked() && !lockedProviderMatchesHookOverride(platform, override) {
			return policyRejected(lockedModelProvider)
		}
		spec.ModelProvider = override
	}
	if len(patch.GetExtraSkills()) == 0 {
		return nil
	}
	skills := newSkillSet(spec.GetRuntimeId())
	skills.items = append(skills.items, spec.GetSkills()...)
	for i, skill := range skills.items {
		skills.indices[skill.GetName()] = i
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
	if platform.GetAllowEphemeralApiKey() || providerKeyReference.MatchString(left.GetApiKey()) {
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
	if len(bundle.GetModelProviders()) == 0 && len(bundle.GetSkills()) == 0 {
		return bundle
	}
	cached := proto.CloneOf(bundle)
	r := NewRedactor()
	registerSkillTransferSecrets(r, bundle.GetSkills())
	for _, skill := range cached.GetSkills() {
		if skill == nil {
			continue
		}
		transfer := skill.GetBundleTransfer()
		skill.BundleTransfer = nil
		scrubHookMessage(r, skill.ProtoReflect())
		if transfer != nil {
			// Offline startup can use an already verified bundle by digest.
			// Presigned URLs and headers are kept only in the live bundle.
			skill.BundleTransfer = &pb.ArtifactTransferTarget{ExpectedSha256: transfer.GetExpectedSha256()}
		}
	}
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
