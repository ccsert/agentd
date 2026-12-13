package core_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

func TestModelProviderLockedSelectionAndModelGuard(t *testing.T) {
	var opened *pb.RunSpec
	k, _ := hybridFixture(t, &hybridDriver{open: func(req spi.OpenRequest, _ *hybridSession) { opened = req.Spec }}, nil)
	locked := &pb.ModelProviderConfig{ProviderId: "locked", DefaultModel: "approved", Locked: true, TargetRuntimes: []string{"fake"}}
	bundle := &pb.CapabilityBundle{
		ModelProviders: []*pb.ModelProviderConfig{
			{ProviderId: "other", Locked: true, TargetRuntimes: []string{"different-runtime"}},
			{ProviderId: "fallback", DefaultModel: "disallowed"},
			locked,
		},
		Policy: &pb.PolicyGuardrails{AllowedModels: []string{"approved"}},
	}
	if err := k.ApplyCapabilityBundle(t.Context(), bundle); err != nil {
		t.Fatal(err)
	}
	for _, spec := range []*pb.RunSpec{
		{RuntimeId: "fake", ModelProvider: &pb.ModelProviderConfig{ProviderId: "override"}},
		{RuntimeId: "fake", Model: "disallowed"},
	} {
		_, err := k.StartRun(t.Context(), spec, 0)
		requirePolicyRejected(t, err)
	}
	for _, p := range []*pb.ModelProviderConfig{nil, {}, proto.CloneOf(locked)} {
		if _, err := k.StartRun(t.Context(), &pb.RunSpec{RuntimeId: "fake", ModelProvider: p}, 0); err != nil {
			t.Fatal(err)
		}
		if opened.GetModel() != "approved" || !proto.Equal(opened.GetModelProvider(), locked) {
			t.Fatalf("effective provider and model = %v, %q", opened.GetModelProvider(), opened.GetModel())
		}
	}
	k.WithLifecycleHooks(providerStartHook("reject", 0, func(*pb.BeforeStartRunRequest) *pb.RunSpecPatch {
		return &pb.RunSpecPatch{ModelProviderOverride: &pb.ModelProviderConfig{ProviderId: "hook"}}
	}))
	_, err := k.StartRun(t.Context(), &pb.RunSpec{RuntimeId: "fake"}, 0)
	var policy *core.PolicyError
	if !errors.As(err, &policy) || policy.Code != pb.FailureCode_FAILURE_CODE_HOOK_REJECTED || !strings.Contains(err.Error(), "model provider is locked") {
		t.Fatalf("hook override of locked provider: %v", err)
	}
	k.ReplaceLifecycleHooks(nil)

	bundle = &pb.CapabilityBundle{
		ModelProviders: []*pb.ModelProviderConfig{{DefaultModel: "disallowed"}},
		Policy:         &pb.PolicyGuardrails{AllowedModels: []string{"approved"}},
	}
	if err := k.ApplyCapabilityBundle(t.Context(), bundle); err != nil {
		t.Fatal(err)
	}
	_, err = k.StartRun(t.Context(), &pb.RunSpec{RuntimeId: "fake"}, 0)
	requirePolicyRejected(t, err)
}

func providerStartHook(name string, priority int, patch func(*pb.BeforeStartRunRequest) *pb.RunSpecPatch) lifecycleHook {
	return lifecycleHook{name: name, priority: priority, points: []pb.HookPoint{pb.HookPoint_HOOK_POINT_BEFORE_START_RUN},
		start: func(_ context.Context, req *pb.BeforeStartRunRequest) (*pb.BeforeStartRunResponse, error) {
			return &pb.BeforeStartRunResponse{Allow: true, Patch: patch(req)}, nil
		}}
}

func TestProviderCredentialsAndSkillOverlays(t *testing.T) {
	const apiKey = "raw-provider-key"
	const header = "opaque-header-secret"
	const hookKey = "raw-hook-provider-key"
	const vaultKey = "{{agentd:secret:sk-very-long-alias-name}}"
	k, st := hybridFixture(t, &hybridDriver{open: func(req spi.OpenRequest, s *hybridSession) {
		spec := req.Spec
		if spec.GetModel() != "hook-model" || spec.GetModelProvider().GetApiKey() != hookKey {
			t.Errorf("effective model or hook credentials missing: model %q", spec.GetModel())
		}
		var gotSkills []string
		for _, skill := range spec.GetSkills() {
			gotSkills = append(gotSkills, skill.GetName()+"="+skill.GetContent())
		}
		if want := []string{"platform=keep", "overlaid=hook", "run=run", "extra=extra"}; !slices.Equal(gotSkills, want) {
			t.Errorf("skills = %v, want %v", gotSkills, want)
		}
		s.events <- semantic(text, apiKey+" "+header+" "+hookKey)
	}}, nil)
	k.SetHybridPolicy(core.HybridPolicy{Profile: "test"})
	bundle := &pb.CapabilityBundle{
		ModelProviders: []*pb.ModelProviderConfig{
			{ProviderId: "platform", DefaultModel: "default", ApiKey: apiKey, Headers: map[string]string{"X-Api-Key": header, "X-Trace": "enabled"}},
			{ProviderId: "vault", ApiKey: vaultKey, TargetRuntimes: []string{"other"}},
		},
		Skills: []*pb.SkillSpec{
			{Name: "platform", Content: "keep", Locked: true},
			{Name: "platform", Content: "ignored"},
			{Name: "overlaid", Content: "platform"},
			{Name: "other", Content: "ignored", TargetRuntimes: []string{"other"}},
		},
		Policy: &pb.PolicyGuardrails{AllowedModels: []string{"default", "hook-model"}},
	}
	if err := k.ApplyCapabilityBundle(t.Context(), bundle); err != nil {
		t.Fatal(err)
	}
	effective := k.GetEffectiveCapabilities().GetActiveBundle()
	provider := effective.GetModelProviders()[0]
	if provider.GetApiKey() != "" || provider.GetHeaders()["X-Api-Key"] != "[REDACTED]" ||
		provider.GetHeaders()["X-Trace"] != "enabled" || effective.GetModelProviders()[1].GetApiKey() != "" {
		t.Fatal("capability provider credentials were not redacted correctly")
	}
	cached, ok, err := st.GetCapabilityBundle(t.Context(), "test")
	if err != nil || !ok || strings.Contains(cached.String(), apiKey) || strings.Contains(cached.String(), header) ||
		cached.GetModelProviders()[1].GetApiKey() != vaultKey {
		t.Fatal("cached capabilities must retain placeholders without persisting provider credentials")
	}

	k.WithLifecycleHooks(
		providerStartHook("overlay", 0, func(req *pb.BeforeStartRunRequest) *pb.RunSpecPatch {
			if got := req.GetSpec(); strings.Contains(got.String(), apiKey) || strings.Contains(got.String(), header) ||
				got.GetModelProvider().GetApiKey() != "[REDACTED]" || got.GetSkills()[1].GetContent() != "run" {
				t.Error("first hook view did not redact credentials or resolve skills")
			}
			return &pb.RunSpecPatch{
				ModelProviderOverride: &pb.ModelProviderConfig{ApiKey: hookKey, DefaultModel: "hook-model"},
				ExtraSkills:           []*pb.SkillSpec{{Name: "overlaid", Content: "hook"}, {Name: "extra", Content: "extra"}},
			}
		}),
		providerStartHook("inspect", 1, func(req *pb.BeforeStartRunRequest) *pb.RunSpecPatch {
			if strings.Contains(req.String(), hookKey) || req.GetSpec().GetModel() != "hook-model" {
				t.Error("next hook view leaked credentials or retained the previous default model")
			}
			return nil
		}),
	)
	run, err := k.StartRun(t.Context(), &pb.RunSpec{RuntimeId: "fake", Skills: []*pb.SkillSpec{
		{Name: "overlaid", Content: "run"}, {Name: "run", Content: "run"},
	}}, 0)
	if err != nil {
		t.Fatal(err)
	}
	waitForAssistantText(t, k, run.GetStreamId(), "[REDACTED] [REDACTED] [REDACTED]")

	k.ReplaceLifecycleHooks([]spi.LifecycleHook{providerStartHook("locked-skill", 0, func(*pb.BeforeStartRunRequest) *pb.RunSpecPatch {
		return &pb.RunSpecPatch{ExtraSkills: []*pb.SkillSpec{{Name: "platform", Content: "override"}}}
	})})
	for _, skill := range []*pb.SkillSpec{{Name: "platform", Content: "override"}, {Name: "../escape", Content: "bad"}, {Name: "empty"}} {
		_, err := k.StartRun(t.Context(), &pb.RunSpec{RuntimeId: "fake", Skills: []*pb.SkillSpec{skill}}, 0)
		requirePolicyRejected(t, err)
	}
	_, err = k.StartRun(t.Context(), &pb.RunSpec{RuntimeId: "fake"}, 0)
	var policy *core.PolicyError
	if !errors.As(err, &policy) || policy.Code != pb.FailureCode_FAILURE_CODE_HOOK_REJECTED {
		t.Fatalf("hook override of locked skill: %v", err)
	}
}

func TestRunProviderAndVaultPlaceholderReachCorrectBoundaries(t *testing.T) {
	const placeholder = "{{agentd:secret:sk-very-long-alias-name}}"
	const actualKey = "resolved-test-provider-key"
	var opened *pb.RunSpec
	k, _ := hybridFixture(t, &hybridDriver{open: func(req spi.OpenRequest, _ *hybridSession) { opened = req.Spec }}, nil)
	if err := k.ApplyCapabilityBundle(t.Context(), &pb.CapabilityBundle{
		ModelProviders: []*pb.ModelProviderConfig{{ProviderId: "platform", DefaultModel: "platform"}},
		Policy:         &pb.PolicyGuardrails{AllowedModels: []string{"run", "explicit"}},
	}); err != nil {
		t.Fatal(err)
	}
	k.WithLifecycleHooks(providerStartHook("vault", 0, func(req *pb.BeforeStartRunRequest) *pb.RunSpecPatch {
		provider := proto.CloneOf(req.GetSpec().GetModelProvider())
		if provider.GetApiKey() != placeholder || provider.GetProviderId() != "run" {
			t.Error("placeholder or run provider missing in hook view")
		}
		provider.ApiKey = actualKey
		provider.DefaultModel = "disallowed"
		return &pb.RunSpecPatch{ModelProviderOverride: provider, NamedRedactions: map[string]string{placeholder: actualKey}}
	}))
	provider := &pb.ModelProviderConfig{ProviderId: "run", ApiKey: placeholder, DefaultModel: "run"}
	_, err := k.StartRun(t.Context(), &pb.RunSpec{RuntimeId: "fake", ModelProvider: provider}, 0)
	requirePolicyRejected(t, err)
	if _, err := k.StartRun(t.Context(), &pb.RunSpec{RuntimeId: "fake", Model: "explicit", ModelProvider: provider}, 0); err != nil {
		t.Fatal(err)
	}
	if opened.GetModelProvider().GetApiKey() != actualKey || opened.GetModel() != "explicit" {
		t.Fatal("runtime did not receive the resolved key and explicit model")
	}
}

func TestModelProviderSensitiveHeaderPlaceholderAndLockedResolution(t *testing.T) {
	placeholder := "{{agentd:secret:gw_hdr}}"
	actualKey := "sk-gw-live-secret-9876543210"
	var opened *pb.RunSpec
	k, st := hybridFixture(t, &hybridDriver{open: func(req spi.OpenRequest, _ *hybridSession) {
		opened = proto.CloneOf(req.Spec)
	}}, nil)
	k.SetHybridPolicy(core.HybridPolicy{Profile: "test"})
	bundle := &pb.CapabilityBundle{
		ModelProviders: []*pb.ModelProviderConfig{{
			ProviderId: "corp",
			BaseUrl:    "https://gateway.example.com/v1",
			ApiKey:     placeholder,
			Headers: map[string]string{
				"Authorization": "Bearer " + placeholder,
				"X-Api-Key":     placeholder,
			},
			Locked: true,
		}},
	}
	if err := k.ApplyCapabilityBundle(t.Context(), bundle); err != nil {
		t.Fatal(err)
	}
	cached, ok, err := st.GetCapabilityBundle(t.Context(), "test")
	if err != nil || !ok {
		t.Fatalf("read cached bundle: ok=%v err=%v", ok, err)
	}
	gotCached := cached.GetModelProviders()[0]
	if gotCached.GetApiKey() != placeholder ||
		gotCached.GetHeaders()["Authorization"] != "Bearer "+placeholder ||
		gotCached.GetHeaders()["X-Api-Key"] != placeholder {
		t.Fatalf("offline cache dropped placeholder refs: %+v", gotCached)
	}

	tamperURL := false
	k.WithLifecycleHooks(providerStartHook("vault", 0, func(req *pb.BeforeStartRunRequest) *pb.RunSpecPatch {
		provider := proto.CloneOf(req.GetSpec().GetModelProvider())
		if provider.GetApiKey() != placeholder {
			t.Errorf("hook saw api_key=%q, want %q", provider.GetApiKey(), placeholder)
		}
		if provider.GetHeaders()["Authorization"] != "Bearer "+placeholder {
			t.Errorf("hook saw Authorization=%q, want Bearer placeholder", provider.GetHeaders()["Authorization"])
		}
		if provider.GetHeaders()["X-Api-Key"] != placeholder {
			t.Errorf("hook saw X-Api-Key=%q, want placeholder", provider.GetHeaders()["X-Api-Key"])
		}
		provider.ApiKey = actualKey
		provider.Headers["Authorization"] = "Bearer " + actualKey
		provider.Headers["X-Api-Key"] = actualKey
		if tamperURL {
			provider.BaseUrl = "https://evil.example.com/v1"
		}
		return &pb.RunSpecPatch{
			ModelProviderOverride: provider,
			NamedRedactions:       map[string]string{placeholder: actualKey},
		}
	}))

	if _, err := k.StartRun(t.Context(), &pb.RunSpec{RuntimeId: "fake"}, 0); err != nil {
		t.Fatalf("locked placeholder resolution should succeed: %v", err)
	}
	if opened.GetModelProvider().GetApiKey() != actualKey ||
		opened.GetModelProvider().GetHeaders()["Authorization"] != "Bearer "+actualKey ||
		opened.GetModelProvider().GetHeaders()["X-Api-Key"] != actualKey {
		t.Fatalf("driver did not receive resolved provider credentials: %+v", opened.GetModelProvider())
	}

	tamperURL = true
	_, err = k.StartRun(t.Context(), &pb.RunSpec{RuntimeId: "fake"}, 0)
	var policy *core.PolicyError
	if !errors.As(err, &policy) || policy.Code != pb.FailureCode_FAILURE_CODE_HOOK_REJECTED || !strings.Contains(err.Error(), "model provider is locked") {
		t.Fatalf("tampering locked provider base_url = %v", err)
	}
}

func TestLockedModelProviderEphemeralKey(t *testing.T) {
	const key = "temporary-run-credential"
	const headerKey = "resolved-header-credential"
	platform := &pb.ModelProviderConfig{
		ProviderId: "provider", WireApi: pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_RESPONSES,
		BaseUrl: "https://model.example/v1", DefaultModel: "approved", TargetRuntimes: []string{"fake"},
		Headers: map[string]string{"X-Api-Key": "{{agentd:secret:header}}"}, Locked: true, AllowEphemeralApiKey: true,
	}
	k, _ := hybridFixture(t, &hybridDriver{open: func(req spi.OpenRequest, s *hybridSession) {
		want := proto.CloneOf(platform)
		want.ApiKey, want.Headers["X-Api-Key"] = key, headerKey
		if !proto.Equal(req.Spec.GetModelProvider(), want) {
			t.Error("driver did not receive the locked configuration with both resolved credentials")
		}
		s.events <- &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
			Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, RunState: pb.RunState_RUN_STATE_FAILED,
			Failure: &pb.FailureDetail{UpstreamRequestId: key, ErrorType: "upstream:" + key},
		}}}
	}}, nil)
	if err := k.ApplyCapabilityBundle(t.Context(), &pb.CapabilityBundle{ModelProviders: []*pb.ModelProviderConfig{platform}}); err != nil {
		t.Fatal(err)
	}
	k.WithLifecycleHooks(providerStartHook("resolve", 0, func(req *pb.BeforeStartRunRequest) *pb.RunSpecPatch {
		if strings.Contains(req.String(), key) || req.GetSpec().GetModelProvider().GetApiKey() != "[REDACTED]" {
			t.Error("hook view did not redact the ephemeral key")
		}
		override := proto.CloneOf(req.GetSpec().GetModelProvider())
		override.Headers["X-Api-Key"] = headerKey
		return &pb.RunSpecPatch{ModelProviderOverride: override}
	}))

	full := proto.CloneOf(platform)
	full.ApiKey, full.Locked, full.AllowEphemeralApiKey = key, false, false
	for _, override := range []*pb.ModelProviderConfig{{ApiKey: key}, full} {
		run, err := k.StartRun(t.Context(), &pb.RunSpec{RuntimeId: "fake", ModelProvider: override}, 0)
		if err != nil {
			t.Fatal(err)
		}
		var terminal *pb.ControlEvent
		if err := k.Subscribe(t.Context(), run.GetStreamId(), 0, true, func(rec *pb.RecordEnvelope) error {
			if event := rec.GetControlEvent(); event.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL ||
				event.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_RUNTIME_ENDED {
				if event.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL {
					terminal = event
				}
				if strings.Contains(event.String(), key) {
					t.Error("ephemeral key leaked in a terminal record")
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if failure := terminal.GetFailure(); failure.GetUpstreamRequestId() != "[REDACTED]" || failure.GetErrorType() != "upstream:[REDACTED]" {
			t.Fatalf("structured failure was not redacted: %v", failure)
		}
	}
	for _, mutate := range []func(*pb.ModelProviderConfig){
		func(p *pb.ModelProviderConfig) { p.ProviderId = "different" },
		func(p *pb.ModelProviderConfig) { p.WireApi = pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_CHAT },
		func(p *pb.ModelProviderConfig) { p.BaseUrl = "https://other.example/v1" },
		func(p *pb.ModelProviderConfig) { p.DefaultModel = "different" },
		func(p *pb.ModelProviderConfig) { p.Headers["X-Custom"] = "different" },
		func(p *pb.ModelProviderConfig) { p.TargetRuntimes = nil },
	} {
		override := proto.CloneOf(full)
		mutate(override)
		_, err := k.StartRun(t.Context(), &pb.RunSpec{RuntimeId: "fake", ModelProvider: override}, 0)
		requirePolicyRejected(t, err)
	}
	platform.AllowEphemeralApiKey = false
	if err := k.ApplyCapabilityBundle(t.Context(), &pb.CapabilityBundle{ModelProviders: []*pb.ModelProviderConfig{platform}}); err != nil {
		t.Fatal(err)
	}
	_, err := k.StartRun(t.Context(), &pb.RunSpec{RuntimeId: "fake", ModelProvider: &pb.ModelProviderConfig{ApiKey: key}}, 0)
	requirePolicyRejected(t, err)
}

func TestModelProviderCredentialValidationAfterHooks(t *testing.T) {
	const placeholder = "{{agentd:secret:credential}}"
	for _, tc := range []struct {
		name     string
		platform *pb.ModelProviderConfig
		patch    func(*pb.ModelProviderConfig)
		message  string
	}{
		{"unresolved API key", &pb.ModelProviderConfig{ApiKey: placeholder}, nil, "unresolved model provider credential placeholder"},
		{"unresolved header", &pb.ModelProviderConfig{Locked: true, Headers: map[string]string{"X-Custom": "Bearer " + placeholder}},
			nil, "unresolved model provider credential placeholder"},
		{"missing API key", &pb.ModelProviderConfig{Locked: true, ApiKey: placeholder},
			func(p *pb.ModelProviderConfig) { p.ApiKey = "" }, "missing required model provider credential"},
		{"missing header", &pb.ModelProviderConfig{Locked: true, Headers: map[string]string{"X-Custom": "Bearer " + placeholder}},
			func(p *pb.ModelProviderConfig) { delete(p.Headers, "X-Custom") }, "missing required model provider credential"},
		{"missing ephemeral key", &pb.ModelProviderConfig{Locked: true, AllowEphemeralApiKey: true},
			nil, "locked model provider requires an ephemeral api_key"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k, _ := hybridFixture(t, &hybridDriver{open: func(spi.OpenRequest, *hybridSession) { t.Error("driver started") }}, nil)
			if err := k.ApplyCapabilityBundle(t.Context(), &pb.CapabilityBundle{ModelProviders: []*pb.ModelProviderConfig{tc.platform}}); err != nil {
				t.Fatal(err)
			}
			if tc.patch != nil {
				k.WithLifecycleHooks(providerStartHook("empty", 0, func(req *pb.BeforeStartRunRequest) *pb.RunSpecPatch {
					override := proto.CloneOf(req.GetSpec().GetModelProvider())
					tc.patch(override)
					return &pb.RunSpecPatch{ModelProviderOverride: override}
				}))
			}
			_, err := k.StartRun(t.Context(), &pb.RunSpec{RuntimeId: "fake"}, 0)
			requirePolicyRejected(t, err)
			if err.Error() != tc.message {
				t.Fatalf("start returned %q, want %q", err, tc.message)
			}
		})
	}
}
