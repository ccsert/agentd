package chaos_test

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"slices"
)

// hostClaudePeer speaks one stream-json turn. The Write request describes a
// fixture only. No file operation is performed, even on approval.
func hostClaudePeer(reuse bool) int {
	args := os.Args[1:]
	if slices.Equal(args, []string{"--version"}) {
		fmt.Println("2.1.0 (host fixture)")
		return 0
	}
	option := func(flag string) string {
		if i := slices.Index(args, flag); i >= 0 && i+1 < len(args) {
			return args[i+1]
		}
		return ""
	}
	if !slices.Contains(args, "-p") || option("--input-format") != "stream-json" || option("--output-format") != "stream-json" {
		return 2
	}
	in := json.NewDecoder(os.Stdin)
	var init struct {
		Type      string
		RequestID string `json:"request_id"`
		Request   struct{ Subtype string }
	}
	if in.Decode(&init) != nil || init.Type != "control_request" || init.Request.Subtype != "initialize" || init.RequestID == "" {
		return 3
	}
	fmt.Printf(`{"type":"control_response","response":{"subtype":"success","request_id":%q,"response":{}}}`+"\n", init.RequestID)
	var turn struct {
		Type    string
		Message struct {
			Role    string
			Content json.RawMessage
		}
	}
	if in.Decode(&turn) != nil || turn.Type != "user" || turn.Message.Role != "user" || len(turn.Message.Content) == 0 {
		return 4
	}
	fmt.Println(`{"type":"system","subtype":"init","session_id":"host-claude-session"}`)
	mode, prompts := option("--permission-mode"), option("--permission-prompts")
	host := prompts == "host" && option("--permission-prompt-tool") == "stdio"
	var text string
	switch {
	case mode == "bypassPermissions" && (prompts == "none" || host):
		// The CLI's native mode skips ordinary permission callbacks, including
		// when stdio remains enabled for questions.
		text = "host-allowed"
	case host && (mode == "default" || mode == ""):
		text = hostClaudeDecision(in, "host-fixture.txt")
		if reuse {
			if text != "host-denied" {
				return 8
			}
			text = hostClaudeDecision(in, "second-fixture.txt")
		}
	default:
		return 5
	}
	if text == "" {
		return 6
	}
	fmt.Printf(`{"type":"assistant","session_id":"host-claude-session","message":{"id":"host-reply","role":"assistant","content":[{"type":"text","text":%q}]}}`+"\n", text)
	fmt.Println(`{"type":"result","subtype":"success","is_error":false,"session_id":"host-claude-session"}`)
	// The daemon closes stdin after the turn. A second decision is an error.
	var extra json.RawMessage
	if err := in.Decode(&extra); err != io.EOF {
		return 7
	}
	return 0
}

func hostClaudeDecision(in *json.Decoder, path string) string {
	fmt.Printf(`{"type":"control_request","request_id":"host-claude-approval","request":{"subtype":"can_use_tool","tool_name":"Write","title":"Write %s?","input":{"file_path":%q}}}`+"\n", path, path)
	var reply struct {
		Type     string
		Response struct {
			Subtype   string
			RequestID string `json:"request_id"`
			Response  struct {
				Behavior     string
				Message      string
				UpdatedInput struct {
					FilePath string `json:"file_path"`
				} `json:"updatedInput"`
			}
		}
	}
	if in.Decode(&reply) != nil || reply.Type != "control_response" ||
		reply.Response.Subtype != "success" || reply.Response.RequestID != "host-claude-approval" {
		return ""
	}
	decision := reply.Response.Response
	switch {
	case decision.Behavior == "allow" && decision.UpdatedInput.FilePath == path:
		return "host-allowed"
	case decision.Behavior == "deny" && decision.Message != "":
		return "host-denied"
	}
	return ""
}
