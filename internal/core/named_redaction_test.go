package core_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

const (
	gitPlaceholder = "{{agentd:secret:github_token}}"
	gitCredential  = "local-github-credential"
	unknownToken   = "sk-0123456789abcdefghijkl"
)

func TestNamedRedactorProcess(t *testing.T) {
	r := core.NewRedactor(gitCredential)
	if !r.RegisterNamedSecret(gitPlaceholder, gitCredential) {
		t.Fatal("named credential rejected")
	}
	r.RegisterSecret(gitCredential)
	const pem = "-----BEGIN PRIVATE KEY-----\nprivate bytes\n-----END PRIVATE KEY-----"
	const pemPlaceholder = "{{agentd:secret:pem}}"
	if !r.RegisterNamedSecret(pemPlaceholder, pem) {
		t.Fatal("multiline credential rejected")
	}
	raw, err := json.Marshal(map[string]string{"key": pem, "token": gitCredential})
	if err != nil {
		t.Fatal(err)
	}
	newActor := func() *pb.ActorRef {
		return &pb.ActorRef{ActorId: gitCredential, DisplayName: gitCredential, Kind: gitCredential, Metadata: map[string]string{"ref": gitCredential}}
	}
	se := &pb.SemanticEvent{Text: gitCredential + " " + unknownToken, Sender: newActor(), ArgumentsJson: string(raw), Attributes: map[string]string{"token": gitCredential}}
	ce := &pb.ControlEvent{Message: gitCredential, Failure: &pb.FailureDetail{Message: gitCredential, Evidence: gitCredential, Details: map[string]string{"value": gitCredential}}, Sender: newActor()}
	frame := &pb.NativeFrame{FrameType: gitCredential, RawJson: string(raw)}
	for _, env := range []*pb.RecordEnvelope{
		{Payload: &pb.RecordEnvelope_SemanticEvent{SemanticEvent: se}},
		{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: ce}},
		{Payload: &pb.RecordEnvelope_NativeFrame{NativeFrame: frame}},
	} {
		for range 2 {
			if err := r.Process(t.Context(), env); err != nil || !env.GetRedacted() {
				t.Fatalf("redaction did not mark record: %v", err)
			}
		}
	}
	if se.GetText() != gitPlaceholder+" [REDACTED]" {
		t.Fatalf("semantic text = %q", se.GetText())
	}
	for _, got := range []string{se.GetAttributes()["token"], ce.GetMessage(), ce.GetFailure().GetMessage(),
		ce.GetFailure().GetEvidence(), ce.GetFailure().GetDetails()["value"], frame.GetFrameType()} {
		if got != gitPlaceholder {
			t.Fatalf("record field = %q", got)
		}
	}
	for _, actor := range []*pb.ActorRef{se.GetSender(), ce.GetSender()} {
		if actor.GetActorId() != gitPlaceholder || actor.GetDisplayName() != gitPlaceholder ||
			actor.GetKind() != gitPlaceholder || actor.GetMetadata()["ref"] != gitPlaceholder {
			t.Fatalf("actor = %v", actor)
		}
	}
	for _, field := range []string{se.GetArgumentsJson(), frame.GetRawJson()} {
		var values map[string]string
		if err := json.Unmarshal([]byte(field), &values); err != nil || values["key"] != pemPlaceholder || values["token"] != gitPlaceholder {
			t.Fatalf("JSON redaction failed: %v", err)
		}
	}
}

func TestNamedRedactorExactOrderAndValidation(t *testing.T) {
	r := core.NewRedactor()
	for placeholder, value := range map[string]string{
		"{{short}}": "abcde", "{{z-long}}": "bcdefgh", "{{a-long}}": "bcdefgh",
		gitPlaceholder: gitCredential, "{{dash}}": "-",
		"{{agentd:secret:" + unknownToken + "}}": "regex-shaped-placeholder",
	} {
		if !r.RegisterNamedSecret(placeholder, value) {
			t.Fatal("valid mapping rejected")
		}
	}
	const input = "abcdefgh abcde " + gitCredential + " regex-shaped-placeholder"
	const want = "a{{a-long}} {{short}} " + gitPlaceholder + " {{agentd:secret:" + unknownToken + "}}"
	if out, changed := r.Scrub(input); !changed || out != want {
		t.Fatalf("overlap redaction = %q", out)
	}
	if out, changed := r.Scrub(want); changed || out != want {
		t.Fatalf("second redaction changed replacements: %q", out)
	}
	for _, placeholder := range []string{"", "{{}}", "{{a b}}", "{{a\nb}}", "{{dir/secret}}", "{{" + strings.Repeat("a", 129) + "}}"} {
		if r.RegisterNamedSecret(placeholder, "value") {
			t.Fatalf("invalid placeholder accepted: %q", placeholder)
		}
	}
	if r.RegisterNamedSecret("{{value}}", "value") || r.RegisterNamedSecret("{{valid}}", "") {
		t.Fatal("self-containing or empty mapping accepted")
	}
}

func TestNamedRedactionLifecycleAndWAL(t *testing.T) {
	const (
		afterValue = "after-prepare-credential"
		afterRef   = "{{agentd:secret:after}}"
		inputValue = "delivery-credential"
		inputRef   = "{{agentd:secret:delivery}}"
		invalid    = "q7"
	)
	var session *hybridSession
	driver := &hybridDriver{mode: "echo", open: func(req spi.OpenRequest, s *hybridSession) {
		session = s
		if req.Spec.GetPrompt() != "rewritten "+gitCredential || req.Spec.GetWorkspace().GetEnvVars()["GITHUB_TOKEN"] != gitCredential ||
			req.Spec.GetWorkspace().GetEnvVars()["AFTER_TOKEN"] != afterValue {
			t.Error("runtime did not receive the hook patch")
		}
	}}
	k, st := hybridFixture(t, driver, nil)
	w := secretTestWorkspace{visibilityWorkspace: visibilityWorkspace{hybridWorkspace: hybridWorkspace{mode: dir}, patch: gitCredential}, workdir: t.TempDir()}
	k.Workspaces().MustRegister(w)
	k.WithLifecycleHooks(lifecycleHook{
		name: "vault-fixture",
		points: []pb.HookPoint{pb.HookPoint_HOOK_POINT_BEFORE_START_RUN, pb.HookPoint_HOOK_POINT_AFTER_WORKSPACE_PREPARE,
			pb.HookPoint_HOOK_POINT_BEFORE_DELIVER_INPUT},
		start: func(context.Context, *pb.BeforeStartRunRequest) (*pb.BeforeStartRunResponse, error) {
			return &pb.BeforeStartRunResponse{Allow: true, Patch: &pb.RunSpecPatch{
				PromptOverride: "rewritten " + gitCredential, ExtraEnv: map[string]string{"GITHUB_TOKEN": gitCredential},
				NamedRedactions: map[string]string{gitPlaceholder: gitCredential, "{{invalid space}}": invalid},
			}}, nil
		},
		prepared: func(*pb.AfterWorkspacePrepareRequest) *pb.AfterWorkspacePrepareResponse {
			return &pb.AfterWorkspacePrepareResponse{Allow: true, ExtraEnv: map[string]string{"AFTER_TOKEN": afterValue}, NamedRedactions: map[string]string{afterRef: afterValue}}
		},
		deliver: func(*pb.BeforeDeliverInputRequest) *pb.BeforeDeliverInputResponse {
			return &pb.BeforeDeliverInputResponse{Allow: true, NamedRedactions: map[string]string{inputRef: inputValue}}
		},
	})
	ctx := t.Context()
	run, err := k.StartRun(ctx, &pb.RunSpec{RuntimeId: driver.ID(), Prompt: "original", Workspace: &pb.WorkspaceSpec{Mode: dir, PluginDriver: w.Name()}}, 0)
	if err != nil {
		t.Fatal(err)
	}
	diff, err := k.GetRunDiff(ctx, &pb.GetRunDiffRequest{RunId: run.GetRunId(), IncludePatch: true})
	if err != nil || diff.GetPatch() != gitPlaceholder || len(diff.GetFiles()) != 1 || diff.GetFiles()[0].GetPath() != gitPlaceholder {
		t.Fatalf("diff redaction failed: %v", err)
	}
	session.events <- semantic(text, gitCredential+" "+afterValue+" "+invalid+" "+unknownToken)
	waitForAssistantText(t, k, run.GetStreamId(), gitPlaceholder+" "+afterRef+" [REDACTED] [REDACTED]")
	receipt, err := k.DeliverInput(ctx, run.GetRunId(), "command", nil, &pb.DeliverInputCommand{InputId: "steer", Content: "continue"})
	if err != nil || !receipt.GetAccepted() {
		t.Fatalf("delivery: %v %v", receipt, err)
	}
	session.events <- semantic(text, inputValue)
	waitForAssistantText(t, k, run.GetStreamId(), inputRef)

	records, err := st.ListRecordsAfter(ctx, run.GetStreamId(), 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	for _, record := range records {
		if event := record.GetSemanticEvent(); event.GetKind() == input {
			if got := event.GetText(); got != "rewritten "+gitPlaceholder {
				t.Fatalf("initial WAL input = %q", got)
			}
			return
		}
	}
	t.Fatal("missing initial WAL input")
}
