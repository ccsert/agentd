package core_test

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

func TestOutputSchemaRejectsMalformedRequestsBeforeRuntimeStartup(t *testing.T) {
	k, _ := hybridFixture(t, &hybridDriver{open: func(spi.OpenRequest, *hybridSession) {
		t.Error("invalid schema reached runtime startup")
	}}, nil)
	for _, raw := range []string{
		"invalid", "null", "[]", "true", "{} {}", `{"type":"unrecognized"}`, `{"required":[null]}`,
		`{"additionalProperties":null}`, `{"minItems":1.5}`, `{"maxLength":-1}`, `{"items":[]}`,
		`{"properties":{"a":5}}`, `{"minimum":"1"}`, `{"enum":[]}`, `{"oneOf":[]}`,
		`{"description":"` + strings.Repeat("x", 128<<10) + `"}`,
	} {
		if _, err := k.StartRun(t.Context(), &pb.RunSpec{RuntimeId: "fake", OutputSchemaJson: raw}, 0); !errors.Is(err, core.ErrInvalidSessionRequest) {
			t.Fatalf("malformed schema accepted (length %d): %v", len(raw), err)
		}
	}
}

func TestStructuredOutputTerminalPersistence(t *testing.T) {
	const secret = "private-output-credential"
	const schema = `{
		"type":"object","required":["message","values","kind","exact"],
		"additionalProperties":false,
		"properties":{
			"message":{"type":"string","minLength":2,"maxLength":20},
			"values":{"type":"array","minItems":2,"maxItems":2,"items":{"type":"integer","minimum":-2,"maximum":3}},
			"kind":{"oneOf":[{"const":"other"},{"enum":["report","summary"]}]},
			"exact":{"anyOf":[{"const":{"n":9007199254740993}},{"type":"null"}]}
		}
	}`
	const good = `{"message":"` + secret + `","values":[-2,3.0],"kind":"report","exact":{"n":900719925474099300e-2}}`
	const goodRedacted = `{"message":"[REDACTED]","values":[-2,3.0],"kind":"report","exact":{"n":900719925474099300e-2}}`
	const wrong = `{"message":"OK","values":[1,9],"kind":"report","exact":null}`
	for _, test := range []struct {
		name, schema, output, wantJSON, failure string
		strict, valid                           bool
	}{
		{name: "raw JSON", schema: schema, output: good, wantJSON: goodRedacted, strict: true, valid: true},
		{name: "raw JSON with surrounding whitespace", schema: schema, output: "\n  " + good + "  \n", wantJSON: goodRedacted, strict: true, valid: true},
		{name: "last fenced block", schema: schema, output: "before\n```json\n{}\n```\n\n```\n" + good + "\n```\nend", wantJSON: goodRedacted, valid: true},
		{name: "prose with inline json fence", schema: schema, output: "Now let me verify.```json\n" + good + "\n```", wantJSON: goodRedacted, strict: true, valid: true},
		{name: "pre-tool prose with raw JSON", schema: schema, output: "我先检查文件 " + good, wantJSON: goodRedacted, strict: true, valid: true},
		{name: "prose with stray brace and escaped quotes", schema: `{"type":"object","required":["msg"],"properties":{"msg":{"type":"string"}}}`, output: "checking {draft}...\n{\"msg\":\"hi \\\"there\\\" {ok}\"}", wantJSON: `{"msg":"hi \"there\" {ok}"}`, strict: true, valid: true},
		{name: "trailing note after raw JSON", schema: schema, output: "Done: " + good + "\nVerification finished.", wantJSON: goodRedacted, strict: true, valid: true},
		{name: "schema-valid JSON followed by trailing snippet", schema: schema, output: good + "\nExample: {\"ok\":true}", wantJSON: goodRedacted, strict: true, valid: true},
		{name: "earlier schema-valid fenced block wins over trailing non-matching block", schema: schema, output: "```json\n" + good + "\n```\n```json\n{\"other\":1}\n```", wantJSON: goodRedacted, strict: true, valid: true},
		{name: "non strict readback", schema: schema, output: wrong, wantJSON: wrong, failure: "maximum"},
		{name: "strict failure", schema: schema, output: wrong, wantJSON: wrong, failure: "maximum", strict: true},
		{name: "invalid final summary", schema: schema, output: "plain text", failure: "valid JSON", strict: true},
		{name: "unknown property", schema: `{"additionalProperties":false}`, output: `{"` + secret + `":1}`, wantJSON: `{"[REDACTED]":1}`, failure: "[REDACTED]", strict: true},
		{name: "escaped credential", schema: `{"type":"string"}`, output: `"private\u002doutput-credential"`, wantJSON: `"[REDACTED]"`, valid: true},
		{name: "missing property", schema: schema, output: `{}`, wantJSON: `{}`, failure: "required"},
		{name: "invalid array length", schema: schema, output: `{"message":"OK","values":[1],"kind":"report","exact":null}`, wantJSON: `{"message":"OK","values":[1],"kind":"report","exact":null}`, failure: "minItems"},
		{name: "Unicode length and alternative types", schema: `{"type":["string","null"],"minLength":2,"maxLength":2}`, output: `"测试"`, wantJSON: `"测试"`, valid: true},
		{name: "non-unique oneOf", schema: `{"oneOf":[{"type":"number"},{"type":"integer"}]}`, output: `1e5`, wantJSON: `1e5`, failure: "multiple"},
		{name: "adjacent integers compare exactly", schema: `{"enum":[9007199254740993]}`, output: `9007199254740992`, wantJSON: `9007199254740992`, failure: "enum"},
		{name: "large exponents compare without expansion", schema: `{"type":"integer","maximum":1e9999999999999999}`, output: `99e9999999999999998`, wantJSON: `99e9999999999999998`, failure: "maximum"},
		{name: "full validation of payload above receipt limit", schema: `{"type":"string","minLength":65536}`, output: `"` + strings.Repeat("x", 66000) + `"`, valid: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			k, st := hybridFixture(t, &hybridDriver{open: func(_ spi.OpenRequest, session *hybridSession) {
				session.events <- semantic(text, test.output)
				session.events <- testSuccessRecord()
			}}, nil)
			started, err := k.StartRun(t.Context(), &pb.RunSpec{
				RuntimeId: "fake", OutputSchemaJson: test.schema, StrictOutputSchema: test.strict,
				RunCredentials: map[string]string{"fixture": secret},
			}, 5)
			if err != nil {
				t.Fatal(err)
			}
			got := waitWaveTerminal(t, k, started)
			state := pb.RunState_RUN_STATE_SUCCEEDED
			if test.strict && !test.valid {
				state = failed
				if got.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_OUTPUT_SCHEMA_INVALID || !strings.Contains(got.GetFailure().GetMessage(), test.failure) {
					t.Fatalf("strict validation failure: %v", got)
				}
			}
			structured := got.GetStructuredOutput()
			if got.GetState() != state || !structured.GetValidated() || structured.GetValid() != test.valid ||
				structured.GetJsonPayload() != test.wantJSON || !strings.Contains(structured.GetValidationError(), test.failure) ||
				strings.Contains(structured.GetValidationError(), secret) {
				t.Fatalf("structured terminal outcome: state %v, valid %v, validation error %q, payload length %d",
					got.GetState(), structured.GetValid(), structured.GetValidationError(), len(structured.GetJsonPayload()))
			}
			if payload := structured.GetJsonPayload(); payload != "" && (!json.Valid([]byte(payload)) || len(payload) > 65536) {
				t.Fatalf("bad receipt JSON (length %d)", len(payload))
			}
			summary, err := k.GetRunSummary(t.Context(), started.GetRunId())
			if err != nil || !proto.Equal(summary.GetStructuredOutput(), structured) {
				t.Fatalf("structured run summary: %v", err)
			}
			listed, err := k.ListRuns(t.Context(), &pb.ListRunsRequest{})
			if err != nil || len(listed.GetRuns()) != 1 || !proto.Equal(listed.GetRuns()[0].GetStructuredOutput(), structured) {
				t.Fatalf("structured output absent from listed run: %v", err)
			}
			outbox, err := st.ListPendingTerminals(t.Context(), 10)
			if err != nil || len(outbox) != 1 || !proto.Equal(outbox[0].GetStructuredOutput(), structured) {
				t.Fatalf("structured output absent from terminal outbox: %v", err)
			}
		})
	}
}

func TestOutputSchemaSkipsFailedRuntime(t *testing.T) {
	k, _ := hybridFixture(t, &hybridDriver{open: func(_ spi.OpenRequest, session *hybridSession) {
		session.events <- &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
			Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, RunState: failed,
			Failure: &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_RATE_LIMITED},
		}}}
	}}, nil)
	started, err := k.StartRun(t.Context(), &pb.RunSpec{RuntimeId: "fake", StrictOutputSchema: true, OutputSchemaJson: `{}`}, 0)
	if err != nil {
		t.Fatal(err)
	}
	got := waitWaveTerminal(t, k, started)
	if got.GetStructuredOutput() != nil || got.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_RATE_LIMITED {
		t.Fatalf("schema validation ran against a failed runtime: %v", got)
	}
}

func TestStreamLimitsAfterRedactionAndPreservesStructuredResult(t *testing.T) {
	const limit = 112
	const secretPrefix = "private-credential-prefix"
	secret := secretPrefix + strings.Repeat("s", 200)
	largeJSON := `{"data":"` + secret + strings.Repeat("界", 150) + `"}`
	result := `{"answer":"` + strings.Repeat("界", 150) + `"}`
	native := &pb.NativeFrame{RawJson: largeJSON}
	tool := &pb.SemanticEvent{ToolCallId: "test-tool", ArgumentsJson: largeJSON, ResultJson: largeJSON, Text: secret + strings.Repeat("y", 200)}
	k, st := hybridFixture(t, &hybridDriver{open: func(_ spi.OpenRequest, session *hybridSession) {
		session.events <- &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_NativeFrame{NativeFrame: native}}
		session.events <- &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_SemanticEvent{SemanticEvent: tool}}
		session.events <- semantic(text, result)
		session.events <- testSuccessRecord()
	}}, nil)
	k.WithMaxRecordPayloadBytes(limit)
	run, err := k.StartRun(t.Context(), &pb.RunSpec{
		RuntimeId: "fake", OutputSchemaJson: `{"type":"object","required":["answer"]}`, StrictOutputSchema: true,
		RunCredentials: map[string]string{"fixture": secret},
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	terminal := waitWaveTerminal(t, k, run)
	if structured := terminal.GetStructuredOutput(); !structured.GetValid() || structured.GetJsonPayload() != result {
		t.Fatalf("terminal output changed by WAL truncation: %v", structured)
	}
	if native.GetTruncated() || native.RawJson != largeJSON || tool.Text == "" || !strings.HasPrefix(tool.Text, secretPrefix) {
		t.Fatal("record pump mutated upstream records")
	}
	records, err := st.ListRecordsAfter(t.Context(), run.GetStreamId(), 0, 20)
	if err != nil {
		t.Fatal(err)
	}
	var checked int
	check := func(value string, jsonField bool) {
		t.Helper()
		checked++
		if len(value) > limit || strings.Contains(value, secretPrefix) || !strings.Contains(value, "[REDACTED]") ||
			(jsonField && !json.Valid([]byte(value))) {
			t.Fatalf("invalid WAL preview: %q", value)
		}
	}
	for _, rec := range records {
		if frame := rec.GetNativeFrame(); frame != nil {
			if !frame.GetTruncated() || !rec.GetRedacted() {
				t.Fatalf("missing truncation or redaction marker: %v", rec)
			}
			check(frame.GetRawJson(), true)
		}
		if event := rec.GetSemanticEvent(); event.GetToolCallId() == "test-tool" {
			check(event.GetArgumentsJson(), true)
			check(event.GetResultJson(), true)
			check(event.GetText(), false)
		}
	}
	if checked != 4 {
		t.Fatalf("verified %d truncated WAL fields, want 4", checked)
	}
}
