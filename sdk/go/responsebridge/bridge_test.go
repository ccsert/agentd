package responsebridge_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"

	rb "agentd.dev/agentd/sdk/go/responsebridge"
)

const request = `{
 "model":"fixture",
 "tools":[
  {"type":"namespace","name":"lab","description":"local","tools":[
    {"type":"function","name":"get","strict":true,"parameters":{"maximum":9007199254740997}},
    {"type":"function","name":"untouched"}]},
  {"type":"namespace","name":"other","tools":[{"type":"function","name":"get"}]}],
 "tool_choice":{"type":"allowed_tools","mode":"required","tools":[{"type":"function","namespace":"lab","name":"get"}]},
 "input":[
  {"type":"function_call","namespace":"lab","name":"get","call_id":"a","arguments":"{}"},
  {"type":"function_call_output","call_id":"a","output":"lab-get"},
  {"type":"function_call","namespace":"other","name":"get"},
  {"type":"function_call","namespace":"lab","name":"absent"}]
}`

func mapping() map[rb.Tool]string {
	return map[rb.Tool]string{{Namespace: "lab", Name: "get"}: "lab-get", {Namespace: "lab", Name: "absent"}: "absent"}
}

func sameJSON(t *testing.T, raw []byte, want string) {
	t.Helper()
	parse := func(data []byte) any {
		d := json.NewDecoder(bytes.NewReader(data))
		d.UseNumber()
		var v any
		if !json.Valid(data) || d.Decode(&v) != nil {
			t.Fatalf("invalid JSON: %s", data)
		}
		return v
	}
	if !reflect.DeepEqual(parse(raw), parse([]byte(want))) {
		t.Fatalf("got %s; want %s", raw, want)
	}
}

func TestFlattenRequest(t *testing.T) {
	aliases := mapping()
	req, b, err := rb.FlattenRequest([]byte(request), aliases)
	if err != nil {
		t.Fatal(err)
	}
	sameJSON(t, req, `{
 "model":"fixture",
 "tools":[
  {"type":"function","name":"lab-get","strict":true,"parameters":{"maximum":9007199254740997}},
  {"type":"namespace","name":"lab","description":"local","tools":[{"type":"function","name":"untouched"}]},
  {"type":"namespace","name":"other","tools":[{"type":"function","name":"get"}]}],
 "tool_choice":{"type":"allowed_tools","mode":"required","tools":[{"type":"function","name":"lab-get"}]},
 "input":[
  {"type":"function_call","name":"lab-get","call_id":"a","arguments":"{}"},
  {"type":"function_call_output","call_id":"a","output":"lab-get"},
  {"type":"function_call","namespace":"other","name":"get"},
  {"type":"function_call","namespace":"lab","name":"absent"}]
 }`)
	clear(aliases)
	restored, err := b.RestoreResponse([]byte(`{"output":[{"type":"function_call","name":"lab-get","call_id":"a","arguments":"{}"},{"type":"function_call","name":"absent"},{"type":"function_call","name":"lab-get","namespace":"other"},{"type":"message","name":"lab-get"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	sameJSON(t, restored, `{"output":[{"type":"function_call","namespace":"lab","name":"get","call_id":"a","arguments":"{}"},{"type":"function_call","name":"absent"},{"type":"function_call","name":"lab-get","namespace":"other"},{"type":"message","name":"lab-get"}]}`)
}

func TestSSE(t *testing.T) {
	_, b, err := rb.FlattenRequest([]byte(request), mapping())
	if err != nil {
		t.Fatal(err)
	}
	const call = `{"type":"function_call","name":"lab-get","arguments":"{}","call_id":"b"}`
	for _, event := range []string{"response.output_item.added", "response.output_item.done", "response.completed", "response.incomplete", "response.failed"} {
		part := `"item":` + call
		if event != "response.output_item.done" && event != "response.output_item.added" {
			part = `"response":{"output":[` + call + `]}`
		}
		line := fmt.Sprintf("data: {\"type\":%q,\"index\":9007199254740997,%s}\r\n", event, part)
		got, err := b.RestoreSSELine([]byte(line))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.HasPrefix(got, []byte("data: ")) || !bytes.HasSuffix(got, []byte("\r\n")) {
			t.Fatal(string(got))
		}
		sameJSON(t, got[6:], string(bytes.ReplaceAll([]byte(line[6:]), []byte(`"name":"lab-get"`), []byte(`"namespace":"lab","name":"get"`))))
	}
	for _, line := range []string{"", "data: [DONE]", "event: test", ":ping", "data: {\"type\":\"ignored\",\"item\":" + call + "}"} {
		out, err := b.RestoreSSELine([]byte(line))
		if err != nil || string(out) != line {
			t.Fatalf("%q %v", out, err)
		}
	}
	if _, err := b.RestoreSSELine([]byte("data: {")); err == nil {
		t.Fatal("accepted malformed frame")
	}
}

func TestConflicts(t *testing.T) {
	aliases := mapping()
	aliases[rb.Tool{Namespace: "other", Name: "get"}] = "lab-get"
	for _, body := range []string{request, `{"tools":[{"type":"namespace","name":"lab","tools":[{"type":"function","name":"get"}]},{"type":"function","name":"lab-get"}]}`, `{"tools":[]} {}`} {
		if data, b, err := rb.FlattenRequest([]byte(body), aliases); err == nil || data != nil || b != nil {
			t.Fatalf("accepted %s", body)
		}
	}
}

func TestNoDeclarations(t *testing.T) {
	src := []byte(`{ "input":[{"type":"function_call","namespace":"lab","name":"get"}] }`)
	req, b, err := rb.FlattenRequest(src, mapping())
	if err != nil || !bytes.Equal(src, req) {
		t.Fatal(err, string(req))
	}
	line := []byte(`data: {"type":"response.output_item.done","item":{"type":"function_call","name":"lab-get"}}`)
	got, err := b.RestoreSSELine(line)
	if err != nil || !bytes.Equal(got, line) {
		t.Fatalf("invented a declaration: %s %v", got, err)
	}
}

func TestExplicitSelection(t *testing.T) {
	const body = `{"tools":[{"type":"namespace","name":"lab","tools":[{"type":"function","name":"get"}]}],"tool_choice":`
	flat, _, err := rb.FlattenRequest([]byte(body+`{"type":"function","namespace":"lab","name":"get"}}`), mapping())
	if err != nil {
		t.Fatal(err)
	}
	sameJSON(t, flat, `{"tools":[{"type":"function","name":"lab-get"}],"tool_choice":{"type":"function","name":"lab-get"}}`)
	if _, _, err := rb.FlattenRequest([]byte(body+`{"type":"function","name":"lab-get"}}`), mapping()); err == nil {
		t.Fatal("unqualified selector should not gain access to a new alias")
	}
}
