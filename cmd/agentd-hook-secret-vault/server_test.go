// SPDX-License-Identifier: Apache-2.0

package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/vault"
	"agentd.dev/agentd/internal/version"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

const (
	token     = "opaque-test-credential-012345"
	rotated   = "opaque-rotated-credential-543210"
	marker    = "{{agentd:secret:github_token}}"
	annotated = "$GITHUB_TOKEN (" + marker + ")"
)

func TestManifestAndOptions(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("USERPROFILE", os.Getenv("HOME"))
	defaults, err := loadOptions(func(string) (string, bool) { return "", false })
	if err != nil {
		t.Fatal(err)
	}
	if defaults.vaultConfig.Profile != "default" ||
		defaults.vaultConfig.DataDir != filepath.Join(os.Getenv("HOME"), ".agentd", "profiles", "default") ||
		!defaults.strictMode || defaults.rewritePromptMode != annotateEnv {
		t.Fatalf("unexpected defaults: %+v", defaults)
	}

	manifest, err := newVaultServer(defaults).GetHookPluginManifest(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if manifest.GetPluginName() != "agentd-hook-secret-vault" || manifest.GetPluginVersion() != version.Version ||
		manifest.GetApiVersion() != "1" || manifest.GetDefaultTimeoutMs() != 5000 || manifest.GetPriority() != 5 ||
		manifest.GetDefaultFailurePolicy() != pb.HookFailurePolicy_HOOK_FAILURE_POLICY_FAIL_CLOSED ||
		!reflect.DeepEqual(manifest.GetHookPoints(), []pb.HookPoint{
			pb.HookPoint_HOOK_POINT_BEFORE_START_RUN, pb.HookPoint_HOOK_POINT_BEFORE_DELIVER_INPUT, pb.HookPoint_HOOK_POINT_AFTER_RUN_COMPLETED,
		}) {
		t.Fatal("incorrect hook manifest")
	}
	want := map[string]struct {
		typ   pb.PluginOptionType
		value string
	}{
		"profile":             {pb.PluginOptionType_PLUGIN_OPTION_TYPE_STRING, "default"},
		"data_dir":            {pb.PluginOptionType_PLUGIN_OPTION_TYPE_STRING, ""},
		"strict_mode":         {pb.PluginOptionType_PLUGIN_OPTION_TYPE_BOOL, "true"},
		"rewrite_prompt_mode": {pb.PluginOptionType_PLUGIN_OPTION_TYPE_ENUM, "annotate_env"},
		"auto_inject_tags":    {pb.PluginOptionType_PLUGIN_OPTION_TYPE_STRING, ""},
		"magpie_export_path":  {pb.PluginOptionType_PLUGIN_OPTION_TYPE_STRING, ""},
	}
	for _, schema := range manifest.GetOptionSchemas() {
		key := schema.GetKey()
		expected, ok := want[key]
		if !ok || schema.GetType() != expected.typ || schema.GetDefaultValue() != expected.value || schema.GetDescription() == "" || schema.GetSecret() || schema.GetRequired() {
			t.Fatalf("unexpected schema for %q", key)
		}
		delete(want, key)
		if key == "rewrite_prompt_mode" && !reflect.DeepEqual(schema.GetAllowedValues(), []string{annotateEnv, keepPlaceholder}) {
			t.Fatal("incorrect prompt mode choices")
		}
	}
	if len(want) != 0 {
		t.Fatalf("missing option schemas: %v", want)
	}

	dir := t.TempDir()
	values := map[string]string{
		"PROFILE": "secondary", "DATA_DIR": dir, "STRICT_MODE": "false", "REWRITE_PROMPT_MODE": keepPlaceholder,
		"AUTO_INJECT_TAGS": " ci, , deploy ", "MAGPIE_EXPORT_PATH": filepath.Join(dir, "magpie.json"),
	}
	lookup := func(key string) (string, bool) {
		value, ok := values[strings.TrimPrefix(key, optionPrefix)]
		return value, ok
	}
	opts, err := loadOptions(lookup)
	if err != nil {
		t.Fatal(err)
	}
	if opts.vaultConfig.Profile != "secondary" || opts.vaultConfig.DataDir != dir || opts.strictMode ||
		opts.rewritePromptMode != keepPlaceholder || opts.magpieExportPath != values["MAGPIE_EXPORT_PATH"] ||
		!reflect.DeepEqual(opts.autoInjectTags, []string{"ci", "deploy"}) {
		t.Fatalf("unexpected configured options: %+v", opts)
	}
	for _, invalid := range []struct{ key, value string }{
		{"PROFILE", "../other"}, {"PROFILE", `..\other`}, {"STRICT_MODE", "yes"}, {"REWRITE_PROMPT_MODE", token}, {"DATA_DIR", "x\x00y"},
	} {
		t.Run(invalid.key, func(t *testing.T) {
			prev := values[invalid.key]
			defer func() { values[invalid.key] = prev }()
			values[invalid.key] = invalid.value
			_, err := loadOptions(lookup)
			if err == nil || strings.Contains(err.Error(), invalid.value) {
				t.Fatal("invalid option was accepted or echoed")
			}
		})
	}
}

func fixtureOptions(t *testing.T) options {
	t.Helper()
	return options{
		vaultConfig:       config.Config{Profile: "vault-hook-test", DataDir: t.TempDir()},
		strictMode:        true,
		rewritePromptMode: annotateEnv,
	}
}

func setSecret(t *testing.T, opts options, req vault.SetRequest) {
	t.Helper()
	if _, err := vault.Set(opts.vaultConfig, req); err != nil {
		t.Fatal(err)
	}
}

func checkPublicFields(t *testing.T, res *pb.BeforeStartRunResponse, secrets ...string) {
	t.Helper()
	patch := res.GetPatch()
	public := []string{res.GetDenyReason(), patch.GetPromptOverride(), patch.GetAppendSystemInstructions()}
	for key, value := range patch.GetExtraMetadata() {
		public = append(public, key, value)
	}
	for _, field := range public {
		for _, secret := range secrets {
			if strings.Contains(field, secret) {
				t.Fatal("secret leaked in public hook response")
			}
		}
	}
}

func TestBeforeStartRunInjectsEachReferenceSource(t *testing.T) {
	opts := fixtureOptions(t)
	server := newVaultServer(opts)
	spec := &pb.RunSpec{RunId: "run", RuntimeId: "allowed", Prompt: "Use " + marker + " twice " + marker + " with " + token,
		SystemInstructions: vault.FormatPlaceholder("instructions"),
		InputParts:         []*pb.InputPart{nil, {Text: vault.FormatPlaceholder("part")}},
		Metadata:           map[string]string{"vault_refs": " external, github_token, external "},
	}
	for _, alias := range []string{"github_token", "instructions", "part", "external"} {
		setSecret(t, opts, vault.SetRequest{Name: alias, Value: token + "-" + alias, AllowedRuntimes: []string{"allowed"}})
	}
	setSecret(t, opts, vault.SetRequest{Name: "github_token", Value: token, AllowedRuntimes: []string{"allowed"}})
	res, err := server.BeforeStartRun(t.Context(), &pb.BeforeStartRunRequest{Spec: spec})
	if err != nil || !res.GetAllow() {
		t.Fatal("referenced secrets were denied")
	}
	checkPublicFields(t, res, token)
	patch := res.GetPatch()
	if got, want := patch.GetPromptOverride(), "Use "+annotated+" twice "+annotated+" with "+marker; got != want {
		t.Fatal("prompt was not annotated and scrubbed")
	}
	if patch.GetExtraMetadata()["vault_injected"] != "external,github_token,instructions,part" ||
		len(patch.GetExtraEnv()) != 4 || len(patch.GetExtraRunCredentials()) != 4 || len(patch.GetNamedRedactions()) != 4 {
		t.Fatal("expected four unique injected aliases in sorted order")
	}
	for _, alias := range []string{"github_token", "instructions", "part", "external"} {
		envVar, placeholder := vault.DeriveEnvVar(alias), vault.FormatPlaceholder(alias)
		want := token
		if alias != "github_token" {
			want += "-" + alias
		}
		if patch.GetExtraEnv()[envVar] != want || patch.GetExtraRunCredentials()[alias] != want || patch.GetNamedRedactions()[placeholder] != want ||
			!strings.Contains(patch.GetAppendSystemInstructions(), "- $"+envVar+" (placeholder "+placeholder+")") {
			t.Fatalf("missing injection or annotation for alias %q", alias)
		}
	}
	if !strings.Contains(patch.GetAppendSystemInstructions(), "Never print raw secret values") {
		t.Fatal("missing agent instructions")
	}
}

func TestBeforeStartRunPolicy(t *testing.T) {
	opts := fixtureOptions(t)
	setSecret(t, opts, vault.SetRequest{Name: "github_token", Value: token, AllowedRuntimes: []string{"allowed"}})
	setSecret(t, opts, vault.SetRequest{Name: "other", Value: rotated, EnvVar: "GITHUB_TOKEN"})
	for _, tc := range []struct {
		name, prompt, runtimeID, metadata, mode, reason string
		lenient, allow, injected                        bool
	}{
		{name: "no aliases", allow: true},
		{name: "missing", prompt: "{{agentd:secret:unknown}}", runtimeID: "allowed", reason: `vault secret "unknown" is not available or not authorized for runtime "allowed"`},
		{name: "unauthorized", prompt: marker, runtimeID: "blocked", reason: `vault secret "github_token" is not available or not authorized for runtime "blocked"`},
		{name: "invalid alias is omitted from denial", metadata: token + "?", reason: "invalid vault secret alias in run metadata"},
		{name: "collision", metadata: "other,github_token", runtimeID: "allowed", lenient: true, reason: `conflicting env var "GITHUB_TOKEN" for vault secrets`},
		{name: "lenient skips missing and invalid", metadata: "unknown,INVALID,other", allow: true, lenient: true, injected: true},
		{name: "lenient skips unauthorized", prompt: marker, runtimeID: "blocked", allow: true, lenient: true},
		{name: "keep placeholder", prompt: marker, runtimeID: "allowed", mode: keepPlaceholder, allow: true, injected: true},
		{name: "metadata only", metadata: "github_token", runtimeID: "allowed", mode: annotateEnv, allow: true, injected: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			settings := opts
			settings.strictMode, settings.rewritePromptMode = !tc.lenient, tc.mode
			server := newVaultServer(settings)
			res, err := server.BeforeStartRun(t.Context(), &pb.BeforeStartRunRequest{Spec: &pb.RunSpec{
				RunId: "run", RuntimeId: tc.runtimeID, Prompt: tc.prompt, Metadata: map[string]string{"vault_refs": tc.metadata},
			}})
			if err != nil {
				t.Fatal(err)
			}
			checkPublicFields(t, res, token, rotated)
			if res.GetAllow() != tc.allow || res.GetDenyReason() != tc.reason || (res.GetPatch() != nil) != tc.injected ||
				(res.GetPatch().GetPromptOverride() != "") || (len(server.injected("run")) > 0) != tc.injected {
				t.Fatalf("unexpected policy result for %s", tc.name)
			}
		})
	}
}

func TestTaggedInjectionAndMagpieExport(t *testing.T) {
	opts := fixtureOptions(t)
	opts.autoInjectTags = []string{"ci", "team"}
	opts.magpieExportPath = filepath.Join(t.TempDir(), "magpie.json")
	setSecret(t, opts, vault.SetRequest{Name: "github_token", Value: token, Tags: []string{"ci", "team"}})
	setSecret(t, opts, vault.SetRequest{Name: "blocked", Value: rotated, Tags: []string{"ci"}, AllowedRuntimes: []string{"other"}})
	setSecret(t, opts, vault.SetRequest{Name: "untagged", Value: rotated})
	server := newVaultServer(opts)
	spec := &pb.RunSpec{RunId: "run", RuntimeId: "allowed"}
	res, err := server.BeforeStartRun(t.Context(), &pb.BeforeStartRunRequest{Spec: spec})
	if err != nil || !res.GetAllow() || res.GetPatch().GetExtraMetadata()["vault_injected"] != "github_token" {
		t.Fatal("tag injection omitted an allowed secret or included an unexpected one")
	}
	checkPublicFields(t, res, token, rotated)
	data, err := os.ReadFile(opts.magpieExportPath)
	if err != nil {
		t.Fatal(err)
	}
	var bundle vault.MagpieExportBundle
	if err := json.Unmarshal(data, &bundle); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), token) || strings.Contains(string(data), rotated) || len(bundle.Rules) != 3 ||
		bundle.Rules[1].Placeholder != marker || bundle.Rules[1].EnvVar != "GITHUB_TOKEN" {
		t.Fatal("invalid or sensitive Magpie catalog")
	}
	spec.Prompt = "{{agentd:secret:blocked}}"
	res, err = server.BeforeStartRun(t.Context(), &pb.BeforeStartRunRequest{Spec: spec})
	if err != nil || res.GetAllow() || res.GetDenyReason() == "" {
		t.Fatal("an explicitly requested tagged secret bypassed authorization")
	}
	checkPublicFields(t, res, token, rotated)
}

func TestBeforeDeliverInputAndCompletion(t *testing.T) {
	for _, mode := range []string{annotateEnv, keepPlaceholder} {
		t.Run(mode, func(t *testing.T) {
			opts := fixtureOptions(t)
			opts.rewritePromptMode = mode
			setSecret(t, opts, vault.SetRequest{Name: "github_token", Value: token})
			server := newVaultServer(opts)
			run := &pb.HookRunContext{RunId: "active"}
			res, err := server.BeforeStartRun(t.Context(), &pb.BeforeStartRunRequest{Context: run, Spec: &pb.RunSpec{Prompt: marker}})
			if err != nil || !res.GetAllow() {
				t.Fatal("start hook failed")
			}
			setSecret(t, opts, vault.SetRequest{Name: "github_token", Value: rotated, EnvVar: "NEW_TOKEN"})
			input := &pb.DeliverInputCommand{InputId: "steer", Mode: pb.DeliveryMode_DELIVERY_MODE_NOW,
				Content: "Use " + marker, Parts: []*pb.InputPart{{Text: marker}, {Kind: "image", DataBase64: "aW1hZ2U="}},
			}
			want := proto.CloneOf(input)
			steer := func(input *pb.DeliverInputCommand) *pb.BeforeDeliverInputResponse {
				t.Helper()
				res, err := server.BeforeDeliverInput(t.Context(), &pb.BeforeDeliverInputRequest{Context: run, Input: input})
				if err != nil {
					t.Fatal(err)
				}
				if strings.Contains(res.GetDenyReason(), token) || strings.Contains(res.GetDenyReason(), rotated) {
					t.Fatal("steer response exposed a secret")
				}
				return res
			}
			got := steer(input)
			if !got.GetAllow() || got.GetNamedRedactions()[marker] != rotated || !proto.Equal(input, want) {
				t.Fatal("steer did not register the new value or mutated its request")
			}
			if mode == annotateEnv {
				want.Content, want.Parts[0].Text = "Use "+annotated, annotated
				if !proto.Equal(want, got.GetMutatedInput()) {
					t.Fatal("steer lost input fields or used an environment variable absent from the run")
				}
			} else if got.GetMutatedInput() != nil {
				t.Fatal("keep_placeholder returned a replacement input")
			}
			unknown := steer(&pb.DeliverInputCommand{Parts: []*pb.InputPart{{Text: "{{agentd:secret:other}}"}}})
			if unknown.GetAllow() || unknown.GetDenyReason() != `vault secret "other" was not injected when run started; start or fork a run with --secret other` {
				t.Fatal("steer did not reject an uninjected reference")
			}
			if got := steer(&pb.DeliverInputCommand{Content: "hello"}); !got.GetAllow() || got.GetMutatedInput() != nil || len(got.GetNamedRedactions()) != 0 {
				t.Fatal("steer with no references did not pass through")
			}
			audit, err := server.AfterRunCompleted(t.Context(), &pb.AfterRunCompletedRequest{Context: run})
			if err != nil || !reflect.DeepEqual(audit.GetExtraMetadata(), map[string]string{"vault_audited": "true"}) ||
				server.injected(run.GetRunId()) != nil || steer(input).GetAllow() {
				t.Fatal("completion did not audit and clear injection state")
			}
			opts.strictMode = false
			lenient := newVaultServer(opts)
			skip, err := lenient.BeforeDeliverInput(t.Context(), &pb.BeforeDeliverInputRequest{Context: run, Input: input})
			if err != nil || !skip.GetAllow() || skip.GetMutatedInput() != nil || len(skip.GetNamedRedactions()) != 0 {
				t.Fatal("lenient steer did not skip an uninjected reference")
			}
		})
	}
}

func TestTrackedRunsAreBoundedAndConcurrent(t *testing.T) {
	server := newVaultServer(fixtureOptions(t))
	for i := range maxTrackedRuns + 1 {
		server.remember(fmt.Sprint(i), map[string]string{"github_token": "GITHUB_TOKEN"})
	}
	if len(server.runs) != maxTrackedRuns || server.injected("0") != nil || server.injected("1") == nil {
		t.Fatal("tracking did not evict the oldest run")
	}
	for i := range 16 {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			t.Parallel()
			id := fmt.Sprintf("parallel-%d", i)
			server.remember(id, map[string]string{"github_token": "GITHUB_TOKEN"})
			if server.injected(id)["github_token"] != "GITHUB_TOKEN" {
				t.Fatal("missing tracked run")
			}
			if _, err := server.AfterRunCompleted(t.Context(), &pb.AfterRunCompletedRequest{Context: &pb.HookRunContext{RunId: id}}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestModelProviderVaultReferences(t *testing.T) {
	const keyAlias = "magpie_key"
	const headerAlias = "provider_header"
	keyRef, headerRef := vault.FormatPlaceholder(keyAlias), vault.FormatPlaceholder(headerAlias)
	opts := fixtureOptions(t)
	setSecret(t, opts, vault.SetRequest{Name: keyAlias, Value: token, AllowedRuntimes: []string{"allowed"}})
	// A replacement that contains a different reference must survive literally.
	headerValue := "header literal " + keyRef
	setSecret(t, opts, vault.SetRequest{Name: headerAlias, Value: headerValue})
	server := newVaultServer(opts)
	spec := &pb.RunSpec{RunId: "model-provider", RuntimeId: "allowed", ModelProvider: &pb.ModelProviderConfig{
		ProviderId: "magpie", ApiKey: keyRef,
		Headers: map[string]string{"Authorization": "Bearer " + keyRef, "X-Test": headerRef + " / " + keyRef},
	}}
	req := &pb.BeforeStartRunRequest{Spec: spec}
	res, err := server.BeforeStartRun(t.Context(), req)
	patch := res.GetPatch()
	provider := patch.GetModelProviderOverride()
	if err != nil || !res.GetAllow() || provider.GetApiKey() != token || provider.GetProviderId() != "magpie" ||
		provider.GetHeaders()["Authorization"] != "Bearer "+token || provider.GetHeaders()["X-Test"] != headerValue+" / "+token ||
		patch.GetNamedRedactions()[keyRef] != token || patch.GetNamedRedactions()[headerRef] != headerValue {
		t.Fatal("model provider values were not resolved and registered for named redaction")
	}
	if spec.GetModelProvider().GetApiKey() != keyRef || spec.GetModelProvider().GetHeaders()["Authorization"] != "Bearer "+keyRef {
		t.Fatal("hook mutated the input provider configuration")
	}
	if len(patch.GetExtraEnv()) != 0 || len(patch.GetExtraRunCredentials()) != 0 || patch.GetAppendSystemInstructions() != "" ||
		len(server.injected(spec.GetRunId())) != 0 || patch.GetExtraMetadata()["vault_injected"] != keyAlias+","+headerAlias {
		t.Fatal("provider-only credentials were exposed to the agent or omitted from audit metadata")
	}
	checkPublicFields(t, res, token, headerValue)

	spec.Metadata = map[string]string{"vault_refs": keyAlias}
	res, err = server.BeforeStartRun(t.Context(), req)
	patch = res.GetPatch()
	if err != nil || !res.GetAllow() || len(patch.GetExtraEnv()) != 1 || patch.GetExtraEnv()["MAGPIE_KEY"] != token ||
		patch.GetExtraRunCredentials()[keyAlias] != token || patch.GetModelProviderOverride().GetApiKey() != token {
		t.Fatal("explicit agent injection did not coexist with model provider resolution")
	}

	spec.Metadata = nil
	spec.RuntimeId = "restricted"
	res, err = server.BeforeStartRun(t.Context(), req)
	if err != nil || res.GetAllow() || res.GetPatch() != nil || !strings.Contains(res.GetDenyReason(), keyAlias) {
		t.Fatal("strict mode did not reject the unauthorized model provider credential")
	}
	checkPublicFields(t, res, token, headerValue)
}
