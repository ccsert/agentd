// Package responsebridge translates explicitly selected Responses function
// declarations for gateways that cannot round-trip a native namespace.
// It performs no I/O. Tool authorization remains the runtime's responsibility.
package responsebridge

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
)

// Tool is the exact, case-sensitive identity supplied by the native runtime.
type Tool struct {
	Namespace string
	Name      string
}

// Bridge stores only the aliases used by one request. Never reuse it for
// another request, even on the same conversation.
type Bridge struct{ reverse map[string]Tool }

type object = map[string]any

func decode(data []byte) (object, error) {
	if !json.Valid(data) {
		return nil, errors.New("responsebridge: invalid JSON")
	}
	var v object
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if dec.Decode(&v) != nil || v == nil {
		return nil, errors.New("responsebridge: expected JSON object")
	}
	return v, nil
}

func text(o object, key string) string { x, _ := o[key].(string); return x }

// FlattenRequest moves only declared namespace functions present in aliases to
// the top level. Unselected members stay in their original namespace. The
// returned bridge is safe for concurrent use after construction.
func FlattenRequest(body []byte, aliases map[Tool]string) ([]byte, *Bridge, error) {
	req, err := decode(body)
	if err != nil {
		return nil, nil, err
	}
	b := &Bridge{reverse: make(map[string]Tool)}
	decls, _ := req["tools"].([]any)
	used := make(map[string]bool)
	for _, raw := range decls {
		d, _ := raw.(object)
		if name := text(d, "name"); name != "" {
			used[name] = true
		}
	}
	active := make(map[Tool]string)
	var out []any
	for _, raw := range decls {
		ns, _ := raw.(object)
		namespace := text(ns, "name")
		members, _ := ns["tools"].([]any)
		if namespace == "" || ns["type"] != "namespace" || len(members) == 0 {
			out = append(out, raw)
			continue
		}
		var keep []any
		for _, member := range members {
			fn, _ := member.(object)
			source := Tool{Namespace: namespace, Name: text(fn, "name")}
			alias, selected := aliases[source]
			if !selected || fn["type"] != "function" {
				keep = append(keep, member)
				continue
			}
			if source.Name == "" || strings.TrimSpace(alias) == "" || alias != strings.TrimSpace(alias) || fn["namespace"] != nil {
				return nil, nil, errors.New("responsebridge: invalid function declaration or alias")
			}
			if used[alias] {
				return nil, nil, errors.New("responsebridge: conflicting tool names")
			}
			used[alias] = true
			active[source] = alias
			b.reverse[alias] = source
			fn["name"] = alias
			out = append(out, fn)
		}
		if len(keep) > 0 {
			ns["tools"] = keep
			out = append(out, ns)
		}
	}
	if len(active) == 0 {
		return body, b, nil
	}
	req["tools"] = out
	rename := func(item object) {
		source := Tool{Namespace: text(item, "namespace"), Name: text(item, "name")}
		if alias, ok := active[source]; ok {
			item["name"] = alias
			delete(item, "namespace")
		}
	}
	history, _ := req["input"].([]any)
	for _, raw := range history {
		item, _ := raw.(object)
		if item["type"] == "function_call" {
			rename(item)
		}
	}
	// Keep explicit function selections scoped to the same identity.
	choice, _ := req["tool_choice"].(object)
	selections := []any{choice}
	if choice["type"] == "allowed_tools" {
		selections, _ = choice["tools"].([]any)
	}
	for _, raw := range selections {
		item, _ := raw.(object)
		if item["type"] != "function" {
			continue
		}
		// An unqualified selector that previously matched nothing must
		// never start selecting a tool as a result of aliasing.
		if _, exists := b.reverse[text(item, "name")]; exists && text(item, "namespace") == "" {
			return nil, nil, errors.New("responsebridge: ambiguous function selector")
		}
		rename(item)
	}
	body, err = json.Marshal(req)
	if err != nil {
		return nil, nil, err
	}
	return body, b, nil
}

func (b *Bridge) restore(item object) bool {
	if item["type"] != "function_call" || item["namespace"] != nil && item["namespace"] != "" {
		return false
	}
	source, ok := b.reverse[text(item, "name")]
	if !ok {
		return false
	}
	item["name"], item["namespace"] = source.Name, source.Namespace
	return true
}

func (b *Bridge) output(response object) bool {
	changed := false
	items, _ := response["output"].([]any)
	for _, raw := range items {
		item, _ := raw.(object)
		if b.restore(item) {
			changed = true
		}
	}
	return changed
}

// RestoreResponse rewrites the top-level output of a non-streaming response.
// It never searches arbitrary message content or function arguments.
func (b *Bridge) RestoreResponse(body []byte) ([]byte, error) {
	if len(b.reverse) == 0 {
		return body, nil
	}
	response, err := decode(body)
	if err != nil {
		return nil, err
	}
	if !b.output(response) {
		return body, nil
	}
	return json.Marshal(response)
}

// RestoreSSELine accepts one complete Responses event per data line, with or
// without a trailing newline. Metadata, [DONE] and unknown events pass through.
// Callers must stop forwarding on a decode error.
func (b *Bridge) RestoreSSELine(line []byte) ([]byte, error) {
	if len(b.reverse) == 0 || !bytes.HasPrefix(line, []byte("data:")) {
		return line, nil
	}
	data := bytes.TrimSpace(line[5:])
	if len(data) == 0 || bytes.Equal(data, []byte("[DONE]")) {
		return line, nil
	}
	frame, err := decode(data)
	if err != nil {
		return nil, err
	}
	var changed bool
	switch frame["type"] {
	case "response.output_item.added", "response.output_item.done":
		item, _ := frame["item"].(object)
		changed = b.restore(item)
	case "response.completed", "response.failed", "response.incomplete":
		response, _ := frame["response"].(object)
		changed = b.output(response)
	}
	if !changed {
		return line, nil
	}
	encoded, err := json.Marshal(frame)
	if err != nil {
		return nil, err
	}
	start := bytes.Index(line, data)
	result := make([]byte, 0, len(line)+len(encoded)-len(data))
	result = append(result, line[:start]...)
	result = append(result, encoded...)
	return append(result, line[start+len(data):]...), nil
}
