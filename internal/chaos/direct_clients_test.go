package chaos_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/transport"
	"agentd.dev/agentd/internal/workspaces/ephemeral"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

const (
	directBearer     = "direct-fixture-local-bearer"
	directEnrollment = "direct-fixture-single-use"
	directIssued     = "direct-fixture-issued-credential"
)

type directClient struct {
	name    string
	command []string
}

func (c directClient) invoke(t *testing.T, endpoint string, extra []string, success bool, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, c.command[0], append(slices.Clone(c.command[1:]), args...)...)
	// Only the loopback fixture should be visible to these subprocesses.
	cmd.Dir = t.TempDir()
	cmd.Env = append([]string{
		"HOME=" + cmd.Dir, "PATH=" + os.Getenv("PATH"), "AGENTD_ADDR=" + endpoint,
		"AGENTD_LOCAL_TOKEN=" + directBearer, "AGENTD_WORKDIR=" + cmd.Dir,
		"NO_PROXY=localhost,127.0.0.1", "no_proxy=localhost,127.0.0.1",
	}, extra...)
	var out, diagnostics bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &diagnostics
	err := cmd.Run()
	for _, sentinel := range []string{directEnrollment, directIssued, directBearer} {
		if strings.Contains(out.String(), sentinel) || strings.Contains(diagnostics.String(), sentinel) {
			t.Fatal("fixture credential appeared in client output")
		}
	}
	var exit *exec.ExitError
	if ctx.Err() != nil || success && err != nil || !success && (!errors.As(err, &exit) || exit.ExitCode() != 1) {
		t.Fatalf("%s %s: exit %v, context %v, stderr %.600s", c.name, args[0], err, ctx.Err(), diagnostics.String())
	}
	return out.String()
}

// A client prints Java protobuf text or TypeScript NDJSON. Compare every sequence
// number with the persisted stream, including the terminal event.
func checkDirectSeq(t *testing.T, output string, want []uint64) {
	t.Helper()
	matches := regexp.MustCompile(`(?m)^(?:seq: +|.*"seq":")([0-9]+)`).FindAllStringSubmatch(output, -1)
	var got []uint64
	for _, m := range matches {
		n, err := strconv.ParseUint(m[1], 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, n)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("event sequences %v, want %v. Output %.640s", got, want, output)
	}
}

type directDriver struct{ isolationDriver }

// A driver may report its own exit while closing. The clients must keep
// reading through SESSION_CLOSED to the kernel's durable result.
type directSession struct {
	isolationSession
	queue chan<- *pb.RecordEnvelope
}

func (s directSession) Close(context.Context, bool) pb.CleanupState {
	for _, kind := range []pb.ControlEventKind{
		pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL,
		pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_CLOSED,
	} {
		s.queue <- &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
			Kind: kind, RunState: pb.RunState_RUN_STATE_SUCCEEDED,
		}}}
	}
	return pb.CleanupState_CLEANUP_STATE_CONFIRMED
}

func (d directDriver) Probe(_ context.Context, level pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	r := &pb.RuntimeDescriptor{RuntimeId: d.id, Installed: true}
	if level == pb.ProbeLevel_PROBE_LEVEL_MODELS {
		r.Models = []*pb.ModelDescriptor{{Id: "first-choice"}, {Id: "default-choice"}}
		if d.id == "fixture" {
			r.DefaultModel = "default-choice"
		}
	}
	return r, nil
}

func TestDirectClients(t *testing.T) {
	if os.Getenv("AGENTD_TEST_DIRECT_CLIENTS") != "1" {
		t.Skip("run make test-direct-clients with Node and Java 17")
	}
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	javaDir := filepath.Join(root, "examples", "java-direct-client", "target")
	paths, err := os.ReadFile(filepath.Join(javaDir, "classpath"))
	if err != nil {
		t.Fatal(err)
	}
	cp := filepath.SplitList(strings.TrimSpace(string(paths)))
	if !slices.Contains(cp, filepath.Join(root, "sdk", "java", "target", "classes")) {
		t.Fatal("example does not use the Java SDK compiled from this checkout")
	}
	clients := []directClient{
		{"typescript", []string{"node", "--experimental-strip-types", filepath.Join(root, "examples", "ts-direct-client", "index.ts")}},
		{"java", []string{"java", "-cp", strings.Join(append(cp, filepath.Join(javaDir, "classes")), string(os.PathListSeparator)), "dev.agentd.example.DirectClientExample"}},
	}

	type openedRun struct{ id, dir string }
	opened := make(chan openedRun, 2)
	// Let the provider create its private root. TempDir's mode depends on
	// the runner's umask and may include group and other permissions.
	scratch := filepath.Join(t.TempDir(), "scratch")
	driver := directDriver{isolationDriver{id: "fixture", open: func(_ context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
		spec := req.Spec
		if spec.GetWorkspace().GetMode() != pb.WorkspaceMode_WORKSPACE_MODE_EPHEMERAL ||
			!spec.GetCloseAfterTurn() || spec.GetModel() != "selected-choice" || spec.GetPrompt() != "check stream" ||
			req.ResolvedWorkdir != filepath.Join(scratch, "ephemeral", spec.GetRunId()) {
			return nil, errors.New("unexpected single-turn options")
		}
		if err := os.WriteFile(filepath.Join(req.ResolvedWorkdir, "output"), []byte("sample"), 0600); err != nil {
			return nil, err
		}
		opened <- openedRun{spec.GetRunId(), req.ResolvedWorkdir}
		events := make(chan *pb.RecordEnvelope, 5)
		events <- isolationText("client-before-cursor")
		events <- isolationText("client-after-cursor")
		events <- &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
			Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, RunState: pb.RunState_RUN_STATE_SUCCEEDED,
		}}}
		// Leave the runtime stream open. Only close_after_turn can end the Run.
		return directSession{isolationSession{events: events}, events}, nil
	}}}
	k, st := newIsolationKernel(t, t.Context(), driver)
	k.Runtimes().MustRegister(directDriver{isolationDriver{id: "unknown-default"}})
	k.Workspaces().MustRegister(ephemeral.New(scratch))
	service := transport.NewDaemonServer(config.Config{LocalAuth: true}, "example-node", k).WithLocalAuthToken(directBearer)
	server := httptest.NewServer(service.Handler())
	t.Cleanup(server.Close)
	for i, c := range clients {
		peer := clients[1-i]
		t.Run(c.name, func(t *testing.T) {
			t.Run("enroll", func(t *testing.T) { testDirectEnrollment(t, c) })
			t.Run("models", func(t *testing.T) {
				output := c.invoke(t, server.URL, nil, true, "models")
				for _, runtime := range []string{"fixture", "unknown-default"} {
					model := "default-choice"
					if runtime != "fixture" {
						model = ""
					}
					row := fmt.Sprintf(`"runtimeId":"%s","defaultModel":"%s"`, runtime, model)
					if c.name == "java" {
						row = fmt.Sprintf(`(?m)^runtime_id: "%s".*default_model: "%s"`, runtime, model)
					}
					if !regexp.MustCompile(row).MatchString(output) || !strings.Contains(output, "first-choice") {
						t.Fatalf("expected explicit default and separate catalog in %.600s", output)
					}
				}
			})
			t.Run("once-to-"+peer.name, func(t *testing.T) {
				out := c.invoke(t, server.URL, []string{"AGENTD_MODEL=selected-choice"}, true, "once", "fixture", "check stream")
				var run openedRun
				select {
				case run = <-opened:
				default:
					t.Fatal("runtime not opened")
				}
				row, err := st.GetRun(t.Context(), run.id)
				if err != nil || row.State != pb.RunState_RUN_STATE_SUCCEEDED || row.StreamID == "" ||
					!strings.Contains(out, run.id) || !strings.Contains(out, row.StreamID) {
					t.Fatalf("single-turn Run %s: %v, %v", run.id, row.State, err)
				}
				recs, err := st.ListRecordsAfter(t.Context(), row.StreamID, 0, 100)
				if err != nil || len(recs) < 6 ||
					recs[len(recs)-3].GetControlEvent().GetKind() != pb.ControlEventKind_CONTROL_EVENT_KIND_RUNTIME_ENDED ||
					recs[len(recs)-2].GetControlEvent().GetKind() != pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_CLOSED ||
					recs[len(recs)-1].GetControlEvent().GetKind() != pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL {
					t.Fatalf("incomplete WAL, %d records, %v", len(recs), err)
				}
				var seq []uint64
				var start int
				for _, record := range recs {
					seq = append(seq, record.GetSeq())
					if record.GetSemanticEvent().GetText() == "client-before-cursor" {
						start = len(seq)
					}
				}
				if start == 0 || start >= len(seq) {
					t.Fatal("missing checkpoint")
				}
				checkDirectSeq(t, out, seq)
				cursor := strconv.FormatUint(seq[start-1], 10)
				out = peer.invoke(t, server.URL, nil, true, "events", run.id, row.StreamID, cursor)
				checkDirectSeq(t, out, seq[start:])
				if strings.Contains(out, "client-before-cursor") || strings.Count(out, "client-after-cursor") != 1 {
					t.Fatal("wrong replay boundary")
				}
				out = peer.invoke(t, server.URL, nil, true, "events", run.id, row.StreamID, strconv.FormatUint(seq[len(seq)-1], 10))
				if strings.TrimSpace(out) != "" {
					t.Fatal("duplicate output at terminal cursor")
				}
				out = peer.invoke(t, server.URL, nil, false, "events", "unrelated-run", row.StreamID, "0")
				if strings.TrimSpace(out) != "" {
					t.Fatal("client printed unrelated records")
				}
				ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
				defer cancel()
				awaitIsolationCondition(t, ctx, "ephemeral workspace removal", func() bool { _, err := os.Stat(run.dir); return errors.Is(err, os.ErrNotExist) })
				t.Logf("%s -> %s: %d WAL records, %d replayed, workspace removed", c.name, peer.name, len(seq), len(seq)-start)
			})
			t.Run("resume", func(t *testing.T) { testDirectResume(t, c) })
		})
	}
}
