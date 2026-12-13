package chaos_test

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"slices"
)

// hostCodexPeer speaks the app-server protocol over stdio. The command is
// only the approval prompt. The peer never runs it or inspects local accounts.
func hostCodexPeer(reuse bool) int {
	args := os.Args[1:]
	if slices.Equal(args, []string{"--version"}) {
		fmt.Println("codex-cli host-fixture")
		return 0
	}
	if len(args) < 3 || !slices.Equal(args[:3], []string{"app-server", "--listen", "stdio://"}) {
		return 2
	}

	const threadID = "host-codex-thread"
	const turnID = "host-codex-turn"
	const approvalID = "host-codex-approval"
	type message struct {
		ID     json.RawMessage
		Method string
		Params struct {
			ApprovalPolicy, ApprovalsReviewer, ThreadID string
			Input                                       []json.RawMessage
		}
		Result struct{ Decision string }
		Error  json.RawMessage
	}
	in, out := json.NewDecoder(os.Stdin), json.NewEncoder(os.Stdout)
	read := func(method string) (message, bool) {
		var m message
		if in.Decode(&m) != nil || m.Method != method || len(m.Error) != 0 {
			return m, false
		}
		if method == "initialized" {
			return m, m.ID == nil
		}
		return m, len(m.ID) != 0 && string(m.ID) != "null"
	}
	send := func(id any, method string, params, result any) bool {
		return out.Encode(struct {
			JSONRPC string `json:"jsonrpc"`
			ID      any    `json:"id,omitempty"`
			Method  string `json:"method,omitempty"`
			Params  any    `json:"params,omitempty"`
			Result  any    `json:"result,omitempty"`
		}{"2.0", id, method, params, result}) == nil
	}

	init, ok := read("initialize")
	if !ok || !send(init.ID, "", nil, map[string]string{"userAgent": "host-fixture"}) {
		return 3
	}
	if _, ok := read("initialized"); !ok {
		return 4
	}
	open, ok := read("thread/start")
	policy := open.Params.ApprovalPolicy
	if !ok || !(policy == "never" || (policy == "on-request" && open.Params.ApprovalsReviewer == "user")) {
		return 5
	}
	thread := map[string]string{"id": threadID}
	if !send(open.ID, "", nil, map[string]any{"thread": thread, "approvalsReviewer": open.Params.ApprovalsReviewer}) ||
		!send(nil, "thread/started", map[string]any{"thread": thread}, nil) {
		return 6
	}
	start, ok := read("turn/start")
	if !ok || start.Params.ThreadID != threadID || len(start.Params.Input) == 0 {
		return 7
	}
	turn := map[string]string{"id": turnID, "status": "inProgress"}
	if !send(nil, "turn/started", map[string]any{"threadId": threadID, "turn": turn}, nil) ||
		!send(start.ID, "", nil, map[string]any{"turn": turn}) {
		return 8
	}

	delta := "host-allowed"
	if policy == "on-request" {
		commands := []string{"git status"}
		if reuse {
			commands = append(commands, "git diff --stat")
		}
		for i, command := range commands {
			if !send(approvalID, "item/commandExecution/requestApproval", map[string]string{
				"threadId": threadID, "turnId": turnID, "itemId": fmt.Sprintf("command-%d", i), "command": command, "reason": "Check workspace status",
			}, nil) {
				return 9
			}
			answer, ok := read("")
			var id string
			if !ok || json.Unmarshal(answer.ID, &id) != nil || id != approvalID {
				return 10
			}
			if reuse && i == 0 && answer.Result.Decision != "decline" {
				return 15
			}
			switch answer.Result.Decision {
			case "accept":
				delta = "host-allowed"
			case "decline":
				delta = "host-denied"
			default:
				return 11
			}
			if !send(nil, "serverRequest/resolved", map[string]string{"threadId": threadID, "requestId": approvalID}, nil) {
				return 12
			}
		}
	}
	turn["status"] = "completed"
	if !send(nil, "item/agentMessage/delta", map[string]string{
		"threadId": threadID, "turnId": turnID, "itemId": "reply", "delta": delta,
	}, nil) || !send(nil, "turn/completed", map[string]any{"threadId": threadID, "turn": turn}, nil) {
		return 13
	}
	// Leave the session open for the daemon to close after the turn. Any
	// extra approval reply or additional input is a protocol violation.
	var extra message
	if err := in.Decode(&extra); err != io.EOF {
		return 14
	}
	return 0
}
