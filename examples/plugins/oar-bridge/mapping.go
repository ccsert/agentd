// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"encoding/json"
	"unicode/utf8"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

// Only the fields used by this bridge are decoded. The complete NDJSON line
// (including unknown fields and the original OAR cursor) is retained separately.
type oarRecord struct {
	Kind      string   `json:"kind"`
	SessionID string   `json:"sessionId"`
	SpanID    string   `json:"spanId"`
	AgentPath []string `json:"agentPath"`
	Body      struct {
		Type   string            `json:"type"`
		Events []json.RawMessage `json:"events"`
	} `json:"body"`
}

type oarEvent struct {
	Kind    string `json:"kind"`
	Text    string `json:"text"`
	Content struct {
		Kind string `json:"kind"`
		Text string `json:"text"`
	} `json:"content"`
	InputID string `json:"inputId"`
	Outcome struct {
		Kind string `json:"kind"`
	} `json:"outcome"`
}

// splitLine preserves carriage returns and trailing spaces in NativeFrame.
func splitLine(data []byte, atEOF bool) (int, []byte, error) {
	if index := bytes.IndexByte(data, '\n'); index >= 0 {
		return index + 1, data[:index], nil
	}
	if atEOF && len(data) > 0 {
		return len(data), data, nil
	}
	return 0, nil, nil
}

func scanRecords(scanner *bufio.Scanner, emit func(*agentdv1.RecordEnvelope)) error {
	const maxLine = 1 << 20
	scanner.Buffer(make([]byte, 64<<10), maxLine)
	scanner.Split(splitLine)
	for scanner.Scan() {
		for _, record := range projectLine(scanner.Bytes()) {
			emit(record)
		}
	}
	return scanner.Err()
}

func projectLine(line []byte) []*agentdv1.RecordEnvelope {
	var source oarRecord
	raw, frameType := string(line), "unparsed"
	if !utf8.Valid(line) {
		raw, frameType = base64.StdEncoding.EncodeToString(line), "invalid_utf8_base64"
	} else if json.Unmarshal(line, &source) == nil && source.Kind != "" {
		frameType = source.Kind
		if source.Body.Type != "" {
			frameType += "/" + source.Body.Type
		}
	} else {
		source = oarRecord{}
	}

	envelope := func() *agentdv1.RecordEnvelope {
		return &agentdv1.RecordEnvelope{
			NativeSessionId: source.SessionID, SpanId: source.SpanID, TurnId: source.SpanID, AgentPath: source.AgentPath,
		}
	}
	native := envelope()
	native.Payload = &agentdv1.RecordEnvelope_NativeFrame{NativeFrame: &agentdv1.NativeFrame{
		ProtocolFamily: agentdv1.ProtocolFamily_PROTOCOL_FAMILY_PLUGIN,
		Direction:      agentdv1.FrameDirection_FRAME_DIRECTION_INBOUND,
		FrameType:      frameType,
		RawJson:        raw,
	}}
	projected := []*agentdv1.RecordEnvelope{native}
	if source.Kind != "frame" {
		return projected
	}
	for _, body := range source.Body.Events {
		var event oarEvent
		if json.Unmarshal(body, &event) != nil {
			continue
		}
		rec := envelope()
		switch event.Kind {
		case "text_delta":
			rec.Payload = &agentdv1.RecordEnvelope_SemanticEvent{SemanticEvent: &agentdv1.SemanticEvent{
				Kind: agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA, Text: event.Text,
			}}
		case "reasoning":
			if event.Content.Kind != "text" {
				continue
			}
			rec.Payload = &agentdv1.RecordEnvelope_SemanticEvent{SemanticEvent: &agentdv1.SemanticEvent{
				Kind: agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_REASONING_DELTA, Text: event.Content.Text,
			}}
		case "turn_active":
			rec.Payload = &agentdv1.RecordEnvelope_ControlEvent{ControlEvent: &agentdv1.ControlEvent{
				Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, InputId: event.InputID,
			}}
		case "turn_ended":
			rec.Payload = &agentdv1.RecordEnvelope_ControlEvent{ControlEvent: &agentdv1.ControlEvent{
				Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, InputId: event.InputID,
				RunState: turnState(event.Outcome.Kind),
			}}
		default:
			continue
		}
		projected = append(projected, rec)
	}
	return projected
}

func turnState(outcome string) agentdv1.RunState {
	switch outcome {
	case "completed":
		return agentdv1.RunState_RUN_STATE_SUCCEEDED
	case "aborted":
		return agentdv1.RunState_RUN_STATE_CANCELLED
	case "failed":
		return agentdv1.RunState_RUN_STATE_FAILED
	default:
		return agentdv1.RunState_RUN_STATE_UNSPECIFIED
	}
}
