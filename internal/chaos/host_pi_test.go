package chaos_test

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// hostPiPeer implements a managed RPC session. Only the synthetic policy
// written for this session is read. The described tool never runs.
func hostPiPeer(reuse bool) int {
	args := os.Args[1:]
	if slices.Equal(args, []string{"--version"}) {
		fmt.Println("0.84.1")
		return 0
	}
	i := slices.Index(args, "--agent-dir")
	if len(args) < 2 || args[0] != "--mode" || args[1] != "rpc" || i < 0 || i+1 >= len(args) {
		return 2
	}
	dir := args[i+1]
	ext := slices.Index(args, "-e")
	if !strings.HasPrefix(filepath.Base(dir), "agentd-pi-cfg-") || ext < 0 || ext+1 >= len(args) ||
		args[ext+1] != filepath.Join(dir, "managed.ts") || !slices.Contains(args, "--no-extensions") || !slices.Contains(args, "--no-approve") {
		return 3
	}
	var policy struct{ Approval, Questions, Token string }
	data, err := os.ReadFile(filepath.Join(dir, "policy.json"))
	if err != nil || json.Unmarshal(data, &policy) != nil || policy.Token == "" {
		return 4
	}
	in := json.NewDecoder(os.Stdin)
	var state, prompt struct{ Type, ID string }
	if in.Decode(&state) != nil || state.Type != "get_state" || state.ID == "" {
		return 5
	}
	fmt.Printf(`{"type":"extension_ui_request","method":"setStatus","statusKey":"agentd-pi-managed-v1","statusText":%q}`+"\n", policy.Token)
	fmt.Printf(`{"type":"response","command":"get_state","id":%q,"success":true,"data":{"sessionId":"host-pi-session"}}`+"\n", state.ID)
	if in.Decode(&prompt) != nil || prompt.Type != "prompt" || prompt.ID == "" {
		return 6
	}
	fmt.Printf(`{"type":"response","command":"prompt","id":%q,"success":true,"data":{"disposition":"started"}}`+"\n", prompt.ID)
	fmt.Println(`{"type":"agent_start"}`)

	// Match managed.ts for an ordinary tool outside any locked MCP server.
	var text, reason string
	switch policy.Approval {
	case "auto":
		text = "host-allowed"
	case "unattended":
		reason = "Pi tool call denied in unattended mode"
	case "ask", "auto_safe":
		if policy.Questions != "host" {
			reason = "Pi tool call requires host approval"
			break
		}
		titles := []string{"Allow read?"}
		if reuse {
			titles = append(titles, "Allow second read?")
		}
		for i, title := range titles {
			fmt.Printf(`{"type":"extension_ui_request","id":"host-pi-approval","method":"confirm","title":%q,"message":"Call host-pi-tool\n{\"path\":\"sample.txt\"}"}`+"\n", title)
			if reuse && i == 0 {
				var next struct{ Type, ID, Message string }
				if in.Decode(&next) != nil || next.Type != "follow_up" || next.ID == "" || next.Message != "Second read" {
					return 12
				}
				fmt.Printf(`{"type":"response","command":"follow_up","id":%q,"success":true,"data":{"disposition":"queued"}}`+"\n", next.ID)
			}
			var reply struct {
				Type, ID  string
				Confirmed *bool
				Cancelled bool
			}
			if in.Decode(&reply) != nil || reply.Type != "extension_ui_response" || reply.ID != "host-pi-approval" {
				return 7
			}
			switch {
			case reply.Cancelled && reply.Confirmed == nil:
				text = "host-cancelled"
			case reply.Cancelled || reply.Confirmed == nil:
				return 8
			case *reply.Confirmed:
				text = "host-allowed"
			default:
				text = "host-denied"
			}
			if reuse && i == 0 {
				if text != "host-denied" {
					return 11
				}
				fmt.Println(`{"type":"message_end","message":{"role":"assistant","stopReason":"stop"}}`)
				fmt.Println(`{"type":"agent_end","willRetry":false}`)
				fmt.Println(`{"type":"agent_settled"}`)
				fmt.Println(`{"type":"agent_start"}`)
			}
		}
	default:
		return 9
	}
	if reason != "" {
		notice, _ := json.Marshal(map[string]string{"policy": policy.Token, "toolCallId": "host-pi-tool", "reason": reason})
		fmt.Printf(`{"type":"extension_ui_request","method":"notify","message":%q,"notifyType":"warning"}`+"\n", notice)
		text = "host-denied"
	}

	fmt.Printf(`{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":%q}}`+"\n", text)
	fmt.Println(`{"type":"message_end","message":{"role":"assistant","stopReason":"stop"}}`)
	fmt.Println(`{"type":"agent_end","willRetry":false}`)
	fmt.Println(`{"type":"agent_settled"}`)
	// Pi expects no extra RPC acknowledgment for extension_ui_response.
	var extra json.RawMessage
	if err := in.Decode(&extra); err != io.EOF {
		return 10
	}
	return 0
}
