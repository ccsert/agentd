package muse

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestNativeMuse(t *testing.T) {
	path := os.Getenv("AGENTD_TEST_MUSE")
	if path == "" {
		t.Skip("AGENTD_TEST_MUSE must point to Muse Code")
	}
	home := t.TempDir()
	for _, key := range []string{"HOME", "USERPROFILE", "XDG_CONFIG_HOME", "XDG_CACHE_HOME", "XDG_DATA_HOME", "XDG_STATE_HOME", "MUSE_HOME"} {
		t.Setenv(key, filepath.Join(home, key))
		os.MkdirAll(os.Getenv(key), 0700)
	}
	t.Setenv("META_API_KEY", "")
	d := New(path)
	d.echo = true
	dir := t.TempDir()
	spec := &pb.RunSpec{Prompt: "HELLO", ApprovalMode: "unattended"}
	var first string
	for i := 0; i < 3; i++ {
		t.Log("round", i)
		if i == 2 {

			spec.ForkSession = true
			spec.ForkAnchor = first
		}
		handle, anchor := round(t, d, dir, spec)
		switch i {
		case 0:
			spec.NativeSessionHandle = handle
			first = anchor
		case 1:
			if spec.NativeSessionHandle != handle {
				t.Fatal("different handle")
			}
		case 2:
			if spec.NativeSessionHandle == handle {
				t.Fatal("fork retained handle")
			}
		}
	}
}

func round(t *testing.T, d *Driver, dir string, spec *pb.RunSpec) (string, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	s, err := d.OpenSession(ctx, spi.OpenRequest{Spec: spec, ResolvedWorkdir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if state := s.Close(context.Background(), false); state != pb.CleanupState_CLEANUP_STATE_CONFIRMED {
			t.Error(state)
		}
	}()
	var text string
	for {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case rec, ok := <-s.Events():
			if !ok {
				t.Fatal("early close")
			}
			if e := rec.GetSemanticEvent(); e.GetKind() == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA {
				text += e.Text
			}
			if e := rec.GetControlEvent(); e.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED {
				if text != "echo: HELLO" || e.GetRunState() != pb.RunState_RUN_STATE_SUCCEEDED || e.GetForkAnchor() == "" {
					t.Fatal(text, e)
				}
				return s.NativeSessionHandle(), e.GetForkAnchor()
			}
		}
	}
}
