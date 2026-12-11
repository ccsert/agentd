package acp

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var (
	geminiSessionLine  = regexp.MustCompile(`^\s*[0-9]+\.\s+(.+)\s+\(([^()]*)\)\s+\[([a-fA-F0-9]{8}-[a-fA-F0-9]{4}-[a-fA-F0-9]{4}-[a-fA-F0-9]{4}-[a-fA-F0-9]{12})\]\s*$`)
	geminiRelativeTime = regexp.MustCompile(`^([0-9]+) (minute|hour|day)s? ago$`)
)

func (d *Driver) isGeminiPreset() bool {
	return d.spec.ID == "gemini" && d.spec.Source == "builtin"
}

func (d *Driver) hasNativeSessionList(init handshake) bool {
	return d.isGeminiPreset() && init.AgentCapabilities.LoadSession
}

func (d *Driver) listGeminiSessions(ctx context.Context, executable string, workdir *string, limit int, page sessionListCursor) ([]*pb.RuntimeSessionInfo, string, error) {
	cwd := ""
	if workdir != nil {
		cwd = *workdir
	} else {
		var err error
		cwd, err = d.sessionWorkdir("")
		if err != nil {
			return nil, "", err
		}
	}
	// Gemini 0.71.1 can summarize an older chat during --list-sessions.
	// Use an empty strict replay file so no summary reaches a model provider.
	dir, err := os.MkdirTemp("", "agentd-gemini-list-")
	if err != nil {
		return nil, "", err
	}
	defer os.RemoveAll(dir)
	replay := filepath.Join(dir, "responses.jsonl")
	if err := os.WriteFile(replay, nil, 0600); err != nil {
		return nil, "", err
	}
	out := d.nativeOutputWithEnv(ctx, executable, cwd, []string{
		"GEMINI_CLI_AUTH_OVERRIDE=gemini-api-key", "GEMINI_API_KEY=agentd-session-list",
	}, "--list-sessions", "--fake-responses", replay)
	if ctx.Err() != nil {
		return nil, "", ctx.Err()
	}
	if out == nil {
		return nil, "", errors.New("Gemini --list-sessions failed within the ACP driver")
	}
	return parseGeminiSessions(out, d.ID(), cwd, time.Now(), limit, page.GeminiAfter)
}

func parseGeminiSessions(out []byte, runtimeID, cwd string, now time.Time, limit int, after string) ([]*pb.RuntimeSessionInfo, string, error) {
	var sessions []*pb.RuntimeSessionInfo
	seen := make(map[string]bool)
	recognized := false
	nonEmpty := false
	cursorFound := after == ""
	for line := range strings.SplitSeq(string(terminalColor.ReplaceAll(out, nil)), "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "Available sessions for this project (") {
			recognized = true
			nonEmpty = true
			continue
		}
		if line == "No previous sessions found for this project." {
			recognized = true
			continue
		}
		match := geminiSessionLine.FindStringSubmatch(line)
		if !recognized || match == nil || seen[match[3]] {
			continue
		}
		seen[match[3]] = true
		if !cursorFound {
			cursorFound = match[3] == after
			continue
		}
		if limit > 0 && len(sessions) == limit {
			next := sessionListCursor{GeminiAfter: sessions[len(sessions)-1].GetNativeSessionHandle()}
			return sessions, next.encode(), nil
		}
		sessions = append(sessions, &pb.RuntimeSessionInfo{
			RuntimeId: runtimeID, Workdir: cwd,
			NativeSessionHandle: match[3], Title: strings.TrimSpace(match[1]),
			UpdatedAt: geminiSessionTime(strings.TrimSuffix(match[2], ", current"), now),
		})
	}
	if !recognized || nonEmpty && len(seen) == 0 {
		return nil, "", errors.New("unrecognized Gemini --list-sessions output")
	}
	if !cursorFound {
		return nil, "", errors.New("Gemini session list cursor no longer matches the project history")
	}
	return sessions, "", nil
}

func geminiSessionTime(value string, now time.Time) *timestamppb.Timestamp {
	if exact, err := time.Parse(time.RFC3339Nano, value); err == nil {
		return timestamppb.New(exact)
	}
	// Gemini rounds elapsed time. Keep the approximation at its displayed precision.
	if strings.EqualFold(value, "just now") {
		return timestamppb.New(now.Truncate(time.Minute))
	}
	match := geminiRelativeTime.FindStringSubmatch(value)
	if match == nil {
		return nil
	}
	count, err := strconv.ParseUint(match[1], 10, 31)
	if err != nil || count > 36500 {
		return nil
	}
	unit := time.Minute
	switch match[2] {
	case "hour":
		unit = time.Hour
	case "day":
		unit = 24 * time.Hour
	}
	return timestamppb.New(now.Add(-time.Duration(count) * unit).Truncate(unit))
}
