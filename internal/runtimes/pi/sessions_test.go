package pi

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func writeSessionFixture(t *testing.T, path, workdir, lines string) {
	t.Helper()
	header, err := json.Marshal(sessionEntry{Type: "session", ID: strings.TrimSuffix(filepath.Base(path), ".jsonl"), Cwd: workdir, Timestamp: "2026-01-01T00:00:00Z"})
	if err != nil {
		t.Fatal(err)
	}
	writeFixture(t, path, string(header)+"\n"+lines)
}

func TestPiSessionFiles(t *testing.T) {
	workdir, otherDir, store := t.TempDir(), t.TempDir(), t.TempDir()
	d := NewWithSessionStore("unused", store)
	dir := filepath.Join(store, "pi")
	old := filepath.Join(dir, "old.jsonl")
	a, b := filepath.Join(dir, "a.jsonl"), filepath.Join(dir, "b.jsonl")
	named := `{"type":"session_info","name":"first","timestamp":"2026-02-01T00:00:00Z"}` +
		"\nbroken\n" + strings.Repeat("x", 66*1024) +
		"\n" + `{"type":"session_info","name":"latest","timestamp":"2026-02-01T01:00:00Z"}`
	writeSessionFixture(t, old, workdir, "")
	writeSessionFixture(t, a, workdir, named)
	writeSessionFixture(t, b, workdir, named)
	writeSessionFixture(t, filepath.Join(dir, "other.jsonl"), otherDir, named)
	writeFixture(t, filepath.Join(dir, "broken.jsonl"), "broken\n")
	outside := filepath.Join(otherDir, "outside.jsonl")
	writeSessionFixture(t, outside, workdir, named)
	link := filepath.Join(dir, "link.jsonl")
	_ = os.Symlink(outside, link) // Windows hosts need symlink privileges.
	next := ""
	for i, want := range []string{a, b, old} {
		page, cursor, err := d.ListSessions(t.Context(), filepath.Join(workdir, "."), 1, next)
		if err != nil || len(page) != 1 || page[0].GetNativeSessionHandle() != want {
			t.Fatalf("page %d: %v, %q, %v", i, page, cursor, err)
		}
		if i < 2 {
			if page[0].GetTitle() != "latest" || cursor == "" ||
				!page[0].GetUpdatedAt().AsTime().Equal(time.Date(2026, 2, 1, 1, 0, 0, 0, time.UTC)) {
				t.Fatalf("parsed metadata or page is wrong: %v, %q", page[0], cursor)
			}
		} else if cursor != "" {
			t.Fatalf("unexpected fourth page: %q", cursor)
		}
		next = cursor
	}
	if _, _, err := d.ListSessions(t.Context(), "", 1, "!bad-cursor!"); err == nil {
		t.Fatal("invalid cursor was accepted")
	}
	for _, handle := range []string{outside, "../outside.jsonl", "other.jsonl", "broken.jsonl", "link.jsonl"} {
		if source, err := sourceSession(dir, workdir, handle); err == nil {
			t.Fatalf("accepted %q as %q", handle, source)
		}
	}
	for _, handle := range []string{a, filepath.Base(a), "a"} {
		if source, err := sourceSession(dir, workdir, handle); err != nil || source != a {
			t.Fatalf("source %q: %q, %v", handle, source, err)
		}
	}
}

func TestPiForkProjection(t *testing.T) {
	for _, scenario := range []string{"fork-valid", "fork-wrong-parent"} {
		t.Run(scenario, func(t *testing.T) {
			d := fakeDriver(t, scenario)
			store, workdir := t.TempDir(), t.TempDir()
			source := filepath.Join(store, "pi", "source.jsonl")
			writeSessionFixture(t, source, workdir, "")
			t.Setenv("AGENTD_TEST_PI_SESSION", source)
			t.Setenv("AGENTD_TEST_PI_WORKDIR", workdir)
			s, err := d.OpenSession(t.Context(), spi.OpenRequest{Spec: &pb.RunSpec{
				ForkSession: true, NativeSessionHandle: "source", Prompt: "fork prompt",
			}, SessionStoreDir: store, ResolvedWorkdir: workdir})
			if scenario == "fork-wrong-parent" {
				if s != nil || err == nil || !strings.Contains(err.Error(), "different source") {
					t.Fatalf("accepted incorrectly forked session: %v, %v", s, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close(context.Background(), true)
			if s.NativeSessionHandle() != filepath.Join(store, "pi", "fork.jsonl") {
				t.Fatalf("unexpected fork handle %s", s.NativeSessionHandle())
			}
			consumeTestTurn(t, t.Context(), s, nil)
		})
	}
}

func fakeForkProcess(t *testing.T, scenario string, args []string) {
	t.Helper()
	source := os.Getenv("AGENTD_TEST_PI_SESSION")
	dir, cwd := filepath.Dir(source), os.Getenv("AGENTD_TEST_PI_WORKDIR")
	if !slices.Equal(args, []string{"--mode", "rpc", "--session-dir", dir, "--fork", source}) {
		t.Fatalf("bad fork arguments: %v", args)
	}
	fork := filepath.Join(dir, "fork.jsonl")
	parent := source
	if scenario == "fork-wrong-parent" {
		parent = filepath.Join(dir, "unrelated.jsonl")
	}
	writeFixture(t, fork, fmt.Sprintf(`{"type":"session","id":"forked","cwd":%q,"parentSession":%q}`+"\n", cwd, parent))
	lines := bufio.NewScanner(os.Stdin)
	for lines.Scan() {
		var req request
		if json.Unmarshal(lines.Bytes(), &req) != nil || req.ID == "" {
			os.Exit(20)
		}
		switch req.Type {
		case "get_state":
			fakeReply(req, fmt.Sprintf(`{"sessionId":"forked","sessionFile":%q}`, fork), "")
		case "prompt":
			if scenario == "fork-wrong-parent" {
				os.Exit(21)
			}
			fakeReply(req, `{"disposition":"started"}`, "")
			fmt.Println(`{"type":"agent_start"}`)
			fmt.Println(`{"type":"agent_settled"}`)
		default:
			os.Exit(22)
		}
	}
	os.Exit(0)
}
