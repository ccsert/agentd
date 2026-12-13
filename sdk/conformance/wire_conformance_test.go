package agentdsdk_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const wireDir = "../../testdata/wire"

type wireEntry struct {
	Name    string `json:"name"`
	Message string `json:"message"`
	Binary  string `json:"binary"`
	JSON    string `json:"json"`
}

type wireFixture struct {
	name string
	want proto.Message
}

func (f wireFixture) entry() wireEntry {
	return wireEntry{
		Name:    f.name,
		Message: string(f.want.ProtoReflect().Descriptor().FullName()),
		Binary:  f.name + ".binpb",
		JSON:    f.name + ".json",
	}
}

func TestWireConformance(t *testing.T) {
	fixtures := wireFixtures()
	wantManifest := make([]wireEntry, 0, len(fixtures))
	for _, fixture := range fixtures {
		wantManifest = append(wantManifest, fixture.entry())
	}

	// Regenerate explicitly with AGENTD_UPDATE_WIRE_FIXTURES=1 go test ./sdk/conformance -run '^TestWireConformance$' -count=1.
	if os.Getenv("AGENTD_UPDATE_WIRE_FIXTURES") == "1" {
		for _, fixture := range fixtures {
			entry := fixture.entry()
			writeWireFile(t, entry.Binary, encodeWireBinary(t, fixture.want))
			writeWireFile(t, entry.JSON, encodeWireJSON(t, fixture.want))
		}
		manifest, err := json.MarshalIndent(wantManifest, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		writeWireFile(t, "manifest.json", append(manifest, '\n'))
	}

	var manifest []wireEntry
	if err := json.Unmarshal(readWireFile(t, "manifest.json"), &manifest); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(wantManifest, manifest) {
		t.Fatalf("manifest mismatch\n got: %+v\nwant: %+v", manifest, wantManifest)
	}

	for i, entry := range manifest {
		t.Run(entry.Name, func(t *testing.T) {
			want := fixtures[i].want
			newMessage := func() proto.Message { return want.ProtoReflect().New().Interface() }

			binary := readWireFile(t, entry.Binary)
			jsonData := readWireFile(t, entry.JSON)
			fromBinary, fromJSON := newMessage(), newMessage()
			if err := proto.Unmarshal(binary, fromBinary); err != nil {
				t.Fatalf("decode binary: %v", err)
			}
			if err := protojson.Unmarshal(jsonData, fromJSON); err != nil {
				t.Fatalf("decode ProtoJSON: %v", err)
			}
			assertWireEqual(t, "binary and ProtoJSON", fromBinary, fromJSON)
			assertWireEqual(t, "decoded fixture and expected fields", fromBinary, want)

			binaryRoundTrip := encodeWireBinary(t, fromJSON)
			jsonRoundTrip := encodeWireJSON(t, fromBinary)
			if !bytes.Equal(binaryRoundTrip, binary) {
				t.Error("deterministic binary encoding differs from the golden file")
			}
			if !bytes.Equal(jsonRoundTrip, jsonData) {
				t.Error("canonical ProtoJSON encoding differs from the golden file")
			}

			decodedBinary, decodedJSON := newMessage(), newMessage()
			if err := proto.Unmarshal(binaryRoundTrip, decodedBinary); err != nil {
				t.Fatalf("decode re-encoded binary: %v", err)
			}
			if err := protojson.Unmarshal(jsonRoundTrip, decodedJSON); err != nil {
				t.Fatalf("decode re-encoded ProtoJSON: %v", err)
			}
			assertWireEqual(t, "binary round trip", decodedBinary, fromJSON)
			assertWireEqual(t, "ProtoJSON round trip", decodedJSON, fromBinary)
		})
	}
}

func readWireFile(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(wireDir, name))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func writeWireFile(t *testing.T, name string, data []byte) {
	t.Helper()
	path := filepath.Join(wireDir, name)
	if existing, err := os.ReadFile(path); err == nil && bytes.Equal(existing, data) {
		return
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
}

func encodeWireBinary(t *testing.T, msg proto.Message) []byte {
	t.Helper()
	data, err := (proto.MarshalOptions{Deterministic: true}).Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func encodeWireJSON(t *testing.T, msg proto.Message) []byte {
	t.Helper()
	data, err := protojson.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	// Normalize insignificant whitespace, which protojson can vary between builds.
	var formatted bytes.Buffer
	if err := json.Indent(&formatted, data, "", "  "); err != nil {
		t.Fatal(err)
	}
	formatted.WriteByte('\n')
	return formatted.Bytes()
}

func assertWireEqual(t *testing.T, label string, got, want proto.Message) {
	t.Helper()
	if !proto.Equal(got, want) {
		t.Errorf("%s differ\n got: %v\nwant: %v", label, got, want)
	}
}

func wireFixtures() []wireFixture {
	const vaultPlaceholder = "{{agentd:secret:github_token}}"
	const vaultValue = "fixture-secret-value-1"

	actor := &pb.ActorRef{
		ActorId:     "actor-7",
		DisplayName: "林",
		Kind:        "human",
		Metadata:    map[string]string{"locale": "zh-CN", "source": "desktop"},
	}
	observed := &timestamppb.Timestamp{Seconds: 1735787045, Nanos: 123456789}
	issued := &timestamppb.Timestamp{Seconds: 1735787046, Nanos: 120000000}
	finished := &timestamppb.Timestamp{Seconds: 1735787047, Nanos: 654321000}
	lockedMCP := &pb.McpServerSpec{
		Name:         "catalog",
		Transport:    "http",
		Endpoint:     "https://mcp.example.test/catalog",
		AllowedTools: []string{"lookup", "list"},
		Locked:       true,
	}
	usage := &pb.UsageMetrics{
		InputTokens:      9007199254740993, // 2^53+1 requires exact 64-bit decoding.
		OutputTokens:     81,
		CacheReadTokens:  12,
		CacheWriteTokens: 4,
		EstimatedCostUsd: 0.125,
		IncludesChildren: true,
	}
	workspace := &pb.WorkspaceSummary{
		Mode:           pb.WorkspaceMode_WORKSPACE_MODE_DOCKER,
		RepoUrl:        "https://git.example.test/fixture.git",
		BaseRef:        "refs/heads/main",
		CheckoutBranch: "fixture/wire",
		HeadSha:        "0123456789abcdef0123456789abcdef01234567",
		WorkspaceRef:   "sandbox-12",
	}
	loadedDriver := &pb.PluginRuntimeStatus{
		Name:             "agentd-driver-fixture",
		Kind:             pb.PluginKind_PLUGIN_KIND_DRIVER,
		ApiVersion:       "1",
		PluginVersion:    "2.1.0",
		InstalledVersion: "2.1.0",
		Enabled:          true,
		AllowlistStatus:  "allowed",
		State:            pb.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_LOADED,
		Generation:       9007199254740993, // 2^53+1 requires exact 64-bit decoding.
		ActiveUses:       1,
		Capabilities:     []string{"resume", "steer"},
		OptionSchemas: []*pb.PluginOptionSchema{
			{Key: "endpoint", Type: pb.PluginOptionType_PLUGIN_OPTION_TYPE_STRING, Description: "Service URL", Required: true},
			{Key: "streaming", Type: pb.PluginOptionType_PLUGIN_OPTION_TYPE_BOOL, DefaultValue: "true"},
			{Key: "timeout", Type: pb.PluginOptionType_PLUGIN_OPTION_TYPE_INT, DefaultValue: "30"},
			{Key: "mode", Type: pb.PluginOptionType_PLUGIN_OPTION_TYPE_ENUM, DefaultValue: "safe", AllowedValues: []string{"safe", "fast"}},
			{Key: "api_key", Type: pb.PluginOptionType_PLUGIN_OPTION_TYPE_STRING, Required: true, Secret: true},
		},
		Options: []*pb.PluginOptionState{
			{Key: "endpoint", Type: pb.PluginOptionType_PLUGIN_OPTION_TYPE_STRING, Value: "https://plugin.example.test", IsSet: true, Source: "profile"},
			{Key: "api_key", Type: pb.PluginOptionType_PLUGIN_OPTION_TYPE_STRING, Value: "", IsSet: true, Secret: true, Source: "secret-store"},
		},
		LoadedAt: issued,
	}
	drainingHook := &pb.PluginRuntimeStatus{
		Name:          "agentd-hook-fixture",
		Kind:          pb.PluginKind_PLUGIN_KIND_HOOK,
		ApiVersion:    "1",
		PluginVersion: "1.4.0",
		State:         pb.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_DRAINING,
		Generation:    7,
		ActiveUses:    2,
		Capabilities:  []string{"before_start_run"},
		LoadedAt:      observed,
	}
	return []wireFixture{
		{"record_envelope_semantic", &pb.RecordEnvelope{
			StreamId:       "stream-2",
			ParentStreamId: "stream-1",
			Seq:            9223372036854775809, // 2^63+1 exercises the unsigned wire value.
			ObservedAt:     observed,
			SessionId:      "session-7",
			RunId:          "run-7",
			TurnId:         "turn-3",
			AgentPath:      []string{"agent-parent", "agent-child"},
			SpanId:         "span-3",
			Redacted:       true,
			Payload: &pb.RecordEnvelope_SemanticEvent{SemanticEvent: &pb.SemanticEvent{
				Kind:       pb.SemanticEventKind_SEMANTIC_EVENT_KIND_USER_INPUT,
				Text:       "复查配置 [REDACTED]",
				Sender:     actor,
				Attributes: map[string]string{"channel": "chat", "format": "plain"},
			}},
		}},
		{"record_envelope_control", &pb.RecordEnvelope{
			StreamId:   "stream-7",
			Seq:        42,
			ObservedAt: issued,
			RunId:      "run-7",
			Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
				Kind:     pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED,
				RunState: pb.RunState_RUN_STATE_WAITING_INTERACTION,
				Usage:    usage,
				Interaction: &pb.InteractionRequest{
					RequestId:        "request-9",
					Kind:             "question",
					Prompt:           "Choose output formats",
					Options:          []string{"markdown", "text"},
					AllowMultiSelect: true,
				},
				Failure: &pb.FailureDetail{
					Code:      pb.FailureCode_FAILURE_CODE_RATE_LIMITED,
					Message:   "Previous attempt hit a rate limit",
					Retryable: true,
					Details:   map[string]string{"retryAfterSeconds": "30"},
				},
			}},
		}},
		{"run_spec_hybrid", &pb.RunSpec{
			RunId:     "run-7",
			SessionId: "session-7",
			RuntimeId: "fixture-runtime",
			Model:     "fixture-model",
			Prompt:    "Inspect the fixture repository",
			Workspace: &pb.WorkspaceSpec{
				Mode:             pb.WorkspaceMode_WORKSPACE_MODE_DOCKER,
				RepoUrl:          workspace.RepoUrl,
				BaseRef:          workspace.BaseRef,
				ContainerImage:   "fixture-runner:1",
				ContainerWorkdir: "/workspace",
				NetworkMode:      "none",
				EnvVars:          map[string]string{"LANG": "C.UTF-8", "TERM": "dumb"},
			},
			McpServers:        []*pb.McpServerSpec{lockedMCP},
			CollaborationMode: pb.CollaborationMode_COLLABORATION_MODE_SHARED,
			LocalSyncMode:     pb.LocalSyncMode_LOCAL_SYNC_MODE_FULL_REDACTED,
			CorrelationRef:    map[string]string{"key": "ref-42", "namespace": "fixture"},
			Metadata:          map[string]string{"source": "desktop", "trace": "trace-7"},
		}},
		{"command_envelope_deliver", &pb.CommandEnvelope{
			CommandId: "command-3",
			RunId:     "run-7",
			SessionId: "session-7",
			IssuedAt:  issued,
			Sender:    actor,
			Command: &pb.CommandEnvelope_DeliverInput{DeliverInput: &pb.DeliverInputCommand{
				InputId: "input-4",
				Content: "请继续\nKeep the summary brief.",
				Mode:    pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN,
			}},
		}},
		{"capability_bundle", &pb.CapabilityBundle{
			BundleVersion: "bundle-8",
			UpdatedAt:     observed,
			McpServers: []*pb.McpServerSpec{
				lockedMCP,
				{
					Name: "formatter", Transport: "stdio", Command: "fixture-formatter",
					Args: []string{"--format", "text"}, Env: map[string]string{"LANG": "C.UTF-8"},
				},
			},
			InstructionLayers: []*pb.InstructionLayer{
				{Id: "base", Scope: "global", Priority: -10, Content: "Include evidence.", Locked: true},
				{Id: "session", Scope: "session", Priority: 20, Content: "Use concise output."},
			},
			Policy: &pb.PolicyGuardrails{
				AllowedRuntimes:                []string{"fixture-runtime"},
				DeniedRuntimes:                 []string{"disabled-runtime"},
				AllowedModels:                  []string{"fixture-model"},
				AllowedWorkspaceModes:          []pb.WorkspaceMode{pb.WorkspaceMode_WORKSPACE_MODE_DOCKER, pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE},
				RequireIsolatedRemoteWorkspace: true,
				MaxDurationSeconds:             600,
				MinLocalSyncMode:               pb.LocalSyncMode_LOCAL_SYNC_MODE_METADATA_USAGE,
				MaxLocalSyncMode:               pb.LocalSyncMode_LOCAL_SYNC_MODE_FULL_REDACTED,
				AllowSharedLocalCollaboration:  true,
			},
			EnvDefaults: map[string]string{"LANG": "C.UTF-8", "TERM": "dumb"},
			Metadata:    map[string]string{"channel": "stable"},
		}},
		{"sync_local_run_request", &pb.SyncLocalRunRequest{
			MachineId:    "machine-7",
			FinalSummary: "Run stopped after the time limit.",
			Run: &pb.RunSummary{
				RunId:               "run-7",
				SessionId:           "session-7",
				RuntimeId:           "fixture-runtime",
				StreamId:            "stream-7",
				Origin:              pb.RunOrigin_RUN_ORIGIN_LOCAL,
				CollaborationMode:   pb.CollaborationMode_COLLABORATION_MODE_SHARED,
				LocalSyncMode:       pb.LocalSyncMode_LOCAL_SYNC_MODE_FULL_REDACTED,
				State:               pb.RunState_RUN_STATE_FAILED,
				CleanupState:        pb.CleanupState_CLEANUP_STATE_CONFIRMED,
				NativeSessionHandle: "native-session-7",
				LatestSeq:           9007199254740995,
				WorkspaceSummary:    workspace,
				Usage:               usage,
				Failure: &pb.FailureDetail{
					Code:    pb.FailureCode_FAILURE_CODE_TIMEOUT,
					Message: "Run deadline exceeded",
					Details: map[string]string{"phase": "execution"},
				},
				StartedAt:      observed,
				UpdatedAt:      finished,
				CompletedAt:    finished,
				CorrelationRef: map[string]string{"key": "ref-42"},
				Metadata:       map[string]string{"trace": "trace-7"},
			},
		}},
		{"daemon_event", &pb.DaemonEvent{
			Kind:                    pb.DaemonEventKind_DAEMON_EVENT_KIND_COLLABORATION_UPDATED,
			OccurredAt:              issued,
			CapabilityBundleVersion: "bundle-8",
			ConnectedToControlPlane: true,
			Run: &pb.RunSummary{
				RunId:             "run-7",
				SessionId:         "session-7",
				Origin:            pb.RunOrigin_RUN_ORIGIN_LOCAL,
				CollaborationMode: pb.CollaborationMode_COLLABORATION_MODE_SHARED,
				LocalSyncMode:     pb.LocalSyncMode_LOCAL_SYNC_MODE_FULL_REDACTED,
				State:             pb.RunState_RUN_STATE_RUNNING,
				WorkspaceSummary:  workspace,
				StartedAt:         observed,
				UpdatedAt:         issued,
			},
		}},
		{"compact_run_request", &pb.CompactRunRequest{
			RunId:        "run-7",
			CommandId:    "compact-1",
			Instructions: "Keep decisions and open questions.",
		}},
		{"multimodal_run_spec", &pb.RunSpec{
			RunId:               "run-multimodal",
			RuntimeId:           "codex",
			NativeSessionHandle: "native-session-7",
			ForkSession:         true,
			InputParts: []*pb.InputPart{
				{Kind: "text", Text: "Compare the screenshot with the code."},
				{
					Kind:       "image",
					MimeType:   "image/png",
					DataBase64: "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGNgYGD4DwABBAEAX+XDSwAAAABJRU5ErkJggg==",
				},
				{Kind: "file_ref", Path: "src/render.go", StartLine: 12, EndLine: 24, Label: "Render entry point"},
			},
			McpServers: []*pb.McpServerSpec{{
				Name:           "preview",
				Transport:      "http",
				Endpoint:       "https://mcp.example.test/preview",
				Optional:       true,
				TargetRuntimes: []string{"claude", "codex"},
			}},
		}},
		{"fork_run_request", &pb.ForkRunRequest{
			SourceRunId: "run-7",
			OverrideSpec: &pb.RunSpec{
				ForkSession: true,
				InputParts:  []*pb.InputPart{{Kind: "text", Text: "Explore the fallback design."}},
			},
		}},
		{"list_runtime_sessions_response", &pb.ListRuntimeSessionsResponse{
			Sessions: []*pb.RuntimeSessionInfo{
				{
					RuntimeId:           "codex",
					NativeSessionHandle: "native-session-8",
					Title:               "Review screenshot",
					Workdir:             "/workspace/review",
					UpdatedAt:           finished,
					Metadata:            map[string]string{"model": "fixture-model", "source": "terminal"},
				},
				{
					RuntimeId:           "codex",
					NativeSessionHandle: "native-session-7",
					Title:               "Inspect renderer",
					Workdir:             "/workspace/review",
					UpdatedAt:           observed,
					Metadata:            map[string]string{"source": "desktop"},
				},
			},
			NextCursor: "next-page:fixture-2",
		}},
		{"daemon_heartbeat_disabled", &pb.GetStatusResponse{
			HeartbeatProbeLevel: pb.ProbeLevel_PROBE_LEVEL_UNSPECIFIED.Enum(),
		}},
		{"probe_runtimes_response", &pb.ProbeRuntimesResponse{
			Runtimes: []*pb.RuntimeDescriptor{
				{
					RuntimeId:         "pi",
					ProtocolFamily:    pb.ProtocolFamily_PROTOCOL_FAMILY_PI,
					Capabilities:      &pb.RuntimeCapabilities{SupportsCompact: true},
					DefaultModel:      "local/default-model",
					Installed:         true,
					AuthState:         pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN,
					ModelCatalogState: pb.ModelCatalogState_MODEL_CATALOG_STATE_AVAILABLE,
					Models:            []*pb.ModelDescriptor{{Id: "local/default-model", IsDefault: true}, {Id: "local/alternate-model"}},
				},
				{
					RuntimeId:         "cursor",
					ProtocolFamily:    pb.ProtocolFamily_PROTOCOL_FAMILY_CURSOR,
					Installed:         true,
					ModelCatalogState: pb.ModelCatalogState_MODEL_CATALOG_STATE_UNSUPPORTED,
				},
				{
					RuntimeId:         "codex",
					ProtocolFamily:    pb.ProtocolFamily_PROTOCOL_FAMILY_CODEX,
					Installed:         true,
					Authenticated:     true,
					AuthState:         pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED,
					ModelCatalogState: pb.ModelCatalogState_MODEL_CATALOG_STATE_FAILED,
					ModelCatalogIssue: pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_TIMEOUT,
					Capabilities: &pb.RuntimeCapabilities{
						SupportsFork:        true,
						SupportsSessionList: true,
						SupportsImageInput:  true,
					},
				},
			},
		}},
		{"workspace_plugin_spec", &pb.WorkspaceSpec{
			Mode:          pb.WorkspaceMode_WORKSPACE_MODE_PLUGIN,
			PluginDriver:  "k8s-pod",
			PluginOptions: map[string]string{"namespace": "agents", "profile": "restricted"},
			EnvVars:       map[string]string{"CI": "true"},
		}},
		{"hook_before_start_run_response", &pb.BeforeStartRunResponse{
			Allow: true,
			Patch: &pb.RunSpecPatch{
				ExtraEnv: map[string]string{"HOOK_ENABLED": "true"},
				ExtraMcpServers: []*pb.McpServerSpec{{
					Name:           "catalog",
					Transport:      "http",
					Endpoint:       "https://mcp.example.test/catalog",
					Optional:       true,
					TargetRuntimes: []string{"claude", "codex"},
				}},
				AppendSystemInstructions:   "Summarize findings in Chinese.",
				ExtraMetadata:              map[string]string{"source": "hook"},
				ExtraCorrelationRef:        map[string]string{"key": "ref-42"},
				ModelOverride:              "fixture-model",
				ReasoningEffortOverride:    "high",
				MaxDurationSecondsOverride: 300,
			},
		}},
		{"hook_evaluate_interaction_response", &pb.EvaluateInteractionResponse{
			Action: pb.InteractionHookAction_INTERACTION_HOOK_ACTION_AUTO_ANSWER,
			Answer: &pb.AnswerInteractionCommand{
				RequestId:       "request-9",
				Approved:        true,
				AnswerText:      "已批准",
				SelectedOptions: []string{"markdown", "text"},
			},
			Responder: &pb.ActorRef{
				ActorId:     "actor-hook",
				DisplayName: "策略助手",
				Kind:        "hook",
				Metadata:    map[string]string{"source": "policy"},
			},
		}},
		{"shadow_worktree_run_spec", &pb.RunSpec{
			Workspace: &pb.WorkspaceSpec{
				Mode:           pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE,
				LocalPath:      "/workspace/notes",
				AllowShadowGit: true,
				ShadowBaseId:   "batch-42",
			},
			WorkspaceGroup:  "group-docs-42",
			AgentVisibility: pb.AgentVisibility_AGENT_VISIBILITY_SIBLINGS_READONLY,
		}},
		{"get_run_diff_response", &pb.GetRunDiffResponse{
			RunId:           "run-docs-42",
			WorkspaceDriver: "git_worktree",
			ShadowGit:       true,
			BaseSha:         "0123456789abcdef0123456789abcdef01234567",
			HeadSha:         "89abcdef0123456789abcdef0123456789abcdef",
			Branch:          "fixture/docs",
			Dirty:           true,
			Files: []*pb.ChangedFile{
				{Path: "docs/plan.md", Status: "M", Additions: 1, Deletions: 1},
				{Path: "docs/notes.md", Status: "A", Additions: 1},
			},
			Patch: "--- a/docs/plan.md\n+++ b/docs/plan.md\n@@ -1 +1 @@\n-Draft\n+Final\n" +
				"--- /dev/null\n+++ b/docs/notes.md\n@@ -0,0 +1 @@\n+Notes\n",
		}},
		{"check_merge_workspaces_response", &pb.CheckMergeWorkspacesResponse{
			ConflictFiles: []string{"docs/plan.md"},
			ChangedFiles:  []string{"docs/plan.md", "docs/notes.md"},
			Message:       "Merge has conflicts",
			Conflicts: []*pb.MergeConflictDetail{
				{Path: "docs/plan.md", Reason: "content conflict"},
			},
		}},
		{"apply_workspace_merge_request", &pb.ApplyWorkspaceMergeRequest{
			RunIds:                []string{"run-docs-42", "run-notes-43"},
			ExpectedMergedTreeSha: "0123456789abcdef0123456789abcdef01234567",
			TargetBaseRef:         "refs/heads/main",
			IdempotencyKey:        "apply-docs-42-notes-43",
		}},
		{"list_plugins_response", &pb.ListPluginsResponse{
			Plugins: []*pb.PluginRuntimeStatus{loadedDriver, drainingHook},
		}},
		{"reload_plugins_request", &pb.ReloadPluginsRequest{
			PluginNames:         []string{loadedDriver.Name, drainingHook.Name, "agentd-hook-missing"},
			DrainTimeoutSeconds: 30,
		}},
		{"reload_plugins_response", &pb.ReloadPluginsResponse{
			Plugins:  []*pb.PluginRuntimeStatus{loadedDriver, drainingHook},
			Reloaded: []string{loadedDriver.Name},
			Draining: []string{drainingHook.Name},
			Errors:   []string{"agentd-hook-missing: plugin not found"},
		}},
		{"hook_before_start_run_secret_vault_response", &pb.BeforeStartRunResponse{
			Allow: true,
			Patch: &pb.RunSpecPatch{
				ExtraEnv:                 map[string]string{"GITHUB_TOKEN": vaultValue},
				AppendSystemInstructions: "Read the token from the runtime environment.",
				ExtraMetadata:            map[string]string{"vault_injected": "github_token"},
				PromptOverride:           "Use $GITHUB_TOKEN (" + vaultPlaceholder + ") to inspect PRs.",
				NamedRedactions:          map[string]string{vaultPlaceholder: vaultValue},
			},
		}},
		{"hook_before_deliver_input_secret_vault_response", &pb.BeforeDeliverInputResponse{
			Allow: true,
			MutatedInput: &pb.DeliverInputCommand{
				InputId: "input-vault-24",
				Content: "Use $GITHUB_TOKEN (" + vaultPlaceholder + ") to check the next PR.",
				Mode:    pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN,
			},
			NamedRedactions: map[string]string{vaultPlaceholder: vaultValue},
		}},
		{"run_spec_orchestrator_v14", &pb.RunSpec{
			RunId: "run-orchestrator-25", RuntimeId: "codex", ApprovalMode: "ask",
			Workspace: &pb.WorkspaceSpec{
				Mode:                  pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE,
				WorktreePath:          "/workspace/wt1",
				ReuseExistingWorktree: true,
				DetachHead:            true,
				CleanupPolicy:         pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_ON_SUCCESS,
				DeleteBranchOnCleanup: true,
			},
			ModelProvider: &pb.ModelProviderConfig{
				ProviderId: "magpie",
				BaseUrl:    "http://127.0.0.1:3425/v1",
				ApiKey:     "{{agentd:secret:magpie_key}}",
				WireApi:    pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_RESPONSES,
				Headers:    map[string]string{"X-Client": "agentd-fixture"},
			},
			Metadata: map[string]string{"vault_refs": "magpie_key"},
			Skills: []*pb.SkillSpec{
				{Name: "review", Description: "Review the patch", Content: "# Review\nCheck the changed code.\n"},
				{Name: "build", Description: "Build the project", SourceDir: "/fixtures/skills/build"},
			},
			McpServers: []*pb.McpServerSpec{
				{Name: "catalog", Transport: "http", Endpoint: "https://mcp.example.test/catalog"},
				{Name: "formatter", Transport: "stdio", Command: "fixture-formatter", Args: []string{"--format", "text"}},
			},
		}},
		{"cleanup_run_workspace_response", &pb.CleanupRunWorkspaceResponse{
			Cleaned: true, BranchDeleted: true, Message: "removed managed worktree and branch agentd/wt1",
		}},
		{"list_managed_artifacts_response", &pb.ListManagedArtifactsResponse{
			Artifacts: []*pb.ManagedArtifact{
				{
					ArtifactId: "worktree-27", Kind: pb.ManagedArtifactKind_MANAGED_ARTIFACT_KIND_WORKTREE,
					Status: pb.ManagedArtifactStatus_MANAGED_ARTIFACT_STATUS_ACTIVE,
					RunId:  "run-27", Path: "/agentd/worktrees/run-27", Managed: true, SizeBytes: 4096, ExistsOnDisk: true,
				},
				{
					ArtifactId: "snapshot-27", Kind: pb.ManagedArtifactKind_MANAGED_ARTIFACT_KIND_SNAPSHOT,
					Status: pb.ManagedArtifactStatus_MANAGED_ARTIFACT_STATUS_ARCHIVED,
					RunId:  "run-27", Path: "/agentd/artifacts/snapshot-27.tar.gz", Managed: true, SizeBytes: 9007199254740993, ExistsOnDisk: true,
				},
				{
					ArtifactId: "staging-orphan-27", Kind: pb.ManagedArtifactKind_MANAGED_ARTIFACT_KIND_STAGING,
					Status: pb.ManagedArtifactStatus_MANAGED_ARTIFACT_STATUS_ORPHAN,
					Path:   "/agentd/tmp/staging/orphan-27", SizeBytes: 128, ExistsOnDisk: true,
				},
			},
			TotalSizeBytes: 9007199254745217, ScratchDir: "/agentd/tmp", ArtifactsDir: "/agentd/artifacts",
			Warnings: []string{"orphan staging directory found"},
		}},
		{"restore_workspace_snapshot_request", &pb.RestoreWorkspaceSnapshotRequest{
			SnapshotId: "snapshot-28",
			Transfer: &pb.ArtifactTransferTarget{
				DownloadUrl:    "https://objects.example.test/snapshots/28.tar.gz?signature=fixture",
				Headers:        map[string]string{"X-Transfer-Id": "transfer-28"},
				ExpectedSha256: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
				LogicalUri:     "s3://fixtures/snapshots/28.tar.gz",
				MaxBytes:       9007199254740993,
			},
			DestinationPath: "/agentd/restored/run-28", Branch: "restore/fixture-28", DetachHead: true,
		}},
		{"run_spec_gateway_v17", &pb.RunSpec{
			RunId: "run-29",
			Workspace: &pb.WorkspaceSpec{
				Mode: pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE, WriteLockWaitSeconds: 30,
			},
			ModelProvider: &pb.ModelProviderConfig{
				ProviderId: "fixture-provider", BaseUrl: "https://gateway.example.test/v1",
				WireApi: pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_RESPONSES, AllowEphemeralApiKey: true,
			},
		}},
		{"record_envelope_usage_failure_v17", &pb.RecordEnvelope{
			StreamId: "stream-30", Seq: 30, RunId: "run-30",
			Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
				Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, RunState: pb.RunState_RUN_STATE_FAILED,
				Failure: &pb.FailureDetail{
					Code: pb.FailureCode_FAILURE_CODE_BUDGET_EXCEEDED, Message: "Upstream budget exceeded",
					HttpStatus: 402, RetryAfterSeconds: 90, UpstreamRequestId: "req-fixture-30", ErrorType: "budget_exceeded",
				},
				Usage: &pb.UsageMetrics{
					InputTokens: 9007199254740993, OutputTokens: 120,
					Source: pb.UsageSource_USAGE_SOURCE_RUNTIME_REPORTED, Scope: pb.UsageScope_USAGE_SCOPE_CUMULATIVE,
					Complete: true, ModelId: "fixture-model", ProviderId: "fixture-provider",
					ReasoningTokens: 33, ContextWindowTokens: 128000, ContextUsedTokens: 2048,
				},
			}},
		}},
		{"run_spec_reliability_v18", &pb.RunSpec{
			RunId: "run-31", IdleTimeoutSeconds: 120, ToolIdleTimeoutSeconds: 300, InteractionTimeoutSeconds: 60,
			OutputSchemaJson: `{"type":"object","required":["result"]}`, StrictOutputSchema: true,
			Skills: []*pb.SkillSpec{
				{Name: "inline-review", Version: "1.2.0", Content: "# Review",
					Files: []*pb.SkillFile{{Path: "scripts/check.txt", Content: []byte("ready\n"), Executable: true}}},
				{Name: "remote-review", Version: "2.0.0", BundleTransfer: &pb.ArtifactTransferTarget{
					DownloadUrl:    "https://objects.example.test/skills/review.tar.gz?signature=fixture",
					ExpectedSha256: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
				}},
			},
		}},
		{"complete_run_handoff_v18", &pb.CompleteRunRequest{
			MachineId: "machine-32", RunId: "run-32", LeaseEpoch: 7, TerminalState: pb.RunState_RUN_STATE_FAILED,
			Failure: &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_IDLE_TIMEOUT, Message: "Run idle timeout"},
			AppliedSkills: []*pb.SkillReceipt{{
				Name: "remote-review", Version: "2.0.0", SourceKind: "remote_bundle_cached",
				Sha256: "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210", FileCount: 2, TotalBytes: 4097,
			}},
			WorkspaceSummary: &pb.WorkspaceSummary{
				Mode: pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE,
				DiffStats: &pb.WorkspaceDiffStats{
					FilesChanged: 1, Additions: 12, Deletions: 3, Dirty: true,
					Files: []*pb.WorkspaceDiffFile{{Path: "notes.md", Status: "M", Additions: 12, Deletions: 3}},
				},
			},
			StructuredOutput: &pb.StructuredOutputResult{
				Validated: true, JsonPayload: `{}`, ValidationError: "missing result",
			},
			RecoveryHandoff: &pb.RecoveryHandoff{
				Classification: pb.RecoveryClassification_RECOVERY_CLASSIFICATION_DIRTY_WORKSPACE,
				PreviousState:  pb.RunState_RUN_STATE_RUNNING, HasNativeSessionHandle: true, WorkspaceExists: true,
				WorkspaceDirty: true, FilesChanged: 1, ToolCallsStarted: 3, ToolCallsCompleted: 2,
				LastSeq: 9007199254740993, Recommendation: "Inspect workspace changes before resuming",
				ChangedFiles: []string{"notes.md"}, WorkspaceDiffSummary: "1 files changed, +12/-3",
				LastAssistantExcerpt: "Updated notes.", RecentToolSummaries: []string{"edit: completed"},
			},
		}},
		{"heartbeat_readiness_v18", &pb.HeartbeatRequest{
			MachineId: "machine-33", HeldRunIds: []string{"run-33"}, ActiveRunCount: 1,
			Runtimes: []*pb.RuntimeDescriptor{
				{RuntimeId: "fixture-ready", Installed: true, Authenticated: true,
					AuthState: pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED, ProbedAt: observed,
					QuotaWindows: []*pb.RuntimeQuotaWindow{{
						WindowId: "daily", Label: "Daily quota", UsedPercent: 12.5,
						Remaining: 9007199254740993, Limit: 10293942005418278, Unit: "tokens", ResetsAt: finished,
					}}},
				{RuntimeId: "fixture-auth-unknown", Installed: true,
					AuthState: pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN, ProbedAt: observed},
				{RuntimeId: "fixture-probe-error", Installed: true,
					AuthState: pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED, ProbeError: "probe deadline exceeded", ProbedAt: issued},
			},
		}},
		{"record_envelope_interaction_ttl_v18", &pb.RecordEnvelope{
			StreamId: "stream-34", Seq: 34, RunId: "run-34", ObservedAt: observed,
			Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
				Kind:     pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED,
				RunState: pb.RunState_RUN_STATE_WAITING_INTERACTION,
				Interaction: &pb.InteractionRequest{
					RequestId: "interaction-34", Kind: "approval", Prompt: "Apply changes?", Options: []string{"yes", "no"},
					TimeoutSeconds: 90, ExpiresAt: &timestamppb.Timestamp{Seconds: 1735787135, Nanos: 123456789}, TimeoutAction: "abort_run",
				},
			}},
		}},
		{"enroll_machine_request", &pb.EnrollMachineRequest{
			EnrollmentToken:    "enroll-token-35",
			RequestedMachineId: "machine-35",
			DisplayName:        "Workstation 35",
			Machine: &pb.MachineDescriptor{
				MachineId:         "machine-35",
				ProfileName:       "work",
				Hostname:          "ws-35.local",
				Os:                "darwin",
				Arch:              "arm64",
				AgentdVersion:     "0.18.1",
				TrustTier:         pb.TrustTier_TRUST_TIER_PERSONAL,
				Labels:            map[string]string{"env": "dev", "gpu": "apple"},
				MaxConcurrentRuns: 4,
			},
		}},
		{"enroll_machine_response", &pb.EnrollMachineResponse{
			MachineId:                     "machine-35",
			ControlPlaneToken:             "machine-token-36",
			ControlPlaneEndpoint:          "https://cp.example.test/api/v1/agent-rpc",
			RecommendedLocalSyncMode:      pb.LocalSyncMode_LOCAL_SYNC_MODE_FULL_REDACTED,
			RecommendedRemoteDispatchMode: "isolated_only",
			CapabilityBundle: &pb.CapabilityBundle{
				BundleVersion: "bundle-36",
				UpdatedAt:     observed,
			},
		}},
	}
}
