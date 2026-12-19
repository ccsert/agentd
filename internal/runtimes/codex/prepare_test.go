package codex

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestCodexPreparedProcessBindsRealRequest(t *testing.T) {
	home := t.TempDir()
	t.Setenv("CODEX_HOME", home)
	d := fakeDriver(t, "delivery")
	req := spi.OpenRequest{Spec: &pb.RunSpec{RunId: "new", SessionId: "fresh", InputId: "input", Prompt: "initial", Model: "chosen", ReasoningEffort: "low", ApprovalMode: "auto_safe", UserQuestionsMode: "host"}, ResolvedWorkdir: t.TempDir()}
	for _, stale := range []bool{false, true} {
		p, err := d.PrepareProcess(t.Context(), t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		defer p.Discard()
		s := p.(*preparedProcess).session
		if s.NativeSessionHandle() != "" {
			t.Fatal("created a thread before admission")
		}
		if stale {
			if err := os.WriteFile(filepath.Join(home, "config.toml"), nil, 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := p.OpenSession(t.Context(), req); !errors.Is(err, spi.ErrWarmUnavailable) {
				t.Fatalf("ignored config change: %v", err)
			}
			continue
		}
		sess, err := p.OpenSession(t.Context(), req)
		if err != nil || sess != s {
			t.Fatalf("handoff: %v", err)
		}
		r := &eventReader{t: t, ch: s.Events()}
		rec := r.semantic(pb.SemanticEventKind_SEMANTIC_EVENT_KIND_USER_INPUT, "initial")
		if rec.RunId != "new" || rec.SessionId != "fresh" || rec.GetSemanticEvent().GetAttributes()["input_id"] != "input" {
			t.Fatal(rec)
		}
		s.mu.Lock()
		match := s.modelID == "chosen" && s.effort == "low" && s.approvalMode == "auto_safe"
		s.mu.Unlock()
		if !match {
			t.Fatal("launch settings changed")
		}
		closeSession(t, s)
	}
}
