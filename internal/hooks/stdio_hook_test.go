package hooks

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

func TestStdioHelper(t *testing.T) {
	if os.Getenv("HOOK_STDIO_HELPER") != "1" {
		return
	}
	args := os.Args[len(os.Args)-2:]
	mode, marker := args[0], args[1]
	switch mode {
	case "exit":
		os.Exit(3)
	case "invalid":
		fmt.Print("{")
	case "unknown":
		fmt.Print(`{"unknown":true}`)
	case "oversize":
		fmt.Print(strings.Repeat("x", maxHookOutput+1))
	case "empty":
	case "child":
		time.Sleep(10 * time.Second)
	case "timeout", "leader-exits":
		child := exec.Command(os.Args[0], "-test.run=^TestStdioHelper$", "--", "child", "")
		if mode == "leader-exits" {
			child.Stdout = os.Stdout
		}
		if err := child.Start(); err != nil {
			os.Exit(11)
		}
		if err := os.WriteFile(marker, []byte(fmt.Sprint(child.Process.Pid)), 0600); err != nil {
			os.Exit(12)
		}
		if mode == "leader-exits" {
			fmt.Print("{}")
			break
		}
		_ = child.Wait()
	case "roundtrip":
		if err := roundTripStdio(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(13)
		}
	}
	os.Exit(0)
}

func roundTripStdio() error {
	data, err := io.ReadAll(os.Stdin)
	if err != nil {
		return err
	}
	point := os.Getenv("AGENTD_HOOK_POINT")
	for _, method := range hookTestMethods() {
		if point != method.point.String() {
			continue
		}
		req := method.req.ProtoReflect().New().Interface()
		if err := protojson.Unmarshal(data, req); err != nil {
			return err
		}
		if !proto.Equal(req, method.req) {
			return fmt.Errorf("unexpected request for %s", point)
		}
		output, err := protojson.Marshal(method.want)
		if err != nil {
			return err
		}
		_, err = os.Stdout.Write(output)
		return err
	}
	return fmt.Errorf("unexpected hook point %q", point)
}

func stdioManifest(t *testing.T, mode, marker string) config.HookManifest {
	t.Helper()
	t.Setenv("HOOK_STDIO_HELPER", "1")
	t.Setenv("GORACE", "atexit_sleep_ms=0")
	t.Setenv("AGENTD_HOOK_POINT", "wrong inherited value")
	path, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	m := config.HookManifest{Spec: config.HookManifestSpec{
		Executable: path, Args: []string{"-test.run=^TestStdioHelper$", "--", mode, marker},
		HookPoints:    []string{"before_start_run", "HOOK_POINT_AFTER_WORKSPACE_PREPARE", "before_deliver_input", "evaluate_interaction", "after_run_completed"},
		FailurePolicy: "fail_open", TimeoutMs: 5000, Priority: 7,
	}}
	m.Metadata.ID = "stdio"
	return m
}

func TestStdioRoundTrip(t *testing.T) {
	m := stdioManifest(t, "roundtrip", "")
	m.Spec.SHA256 = mustHash(t, m.Spec.Executable)
	hooks, err := LoadFromManifests([]config.HookManifest{m})
	if err != nil {
		t.Fatal(err)
	}
	assertHookInfo(t, hooks[0], "stdio", 5*time.Second)
	assertHookCalls(t, hooks[0])
	m.Spec.SHA256 = strings.Repeat("0", 64)
	h, err := FromManifest(m)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.BeforeStartRun(context.Background(), &pb.BeforeStartRunRequest{}); err == nil || !strings.Contains(err.Error(), "sha256 mismatch") {
		t.Fatalf("incorrect hash error: %v", err)
	}
}

func TestStdioErrors(t *testing.T) {
	for mode, message := range map[string]string{
		"exit": "exit status 3", "invalid": "invalid ProtoJSON", "unknown": "invalid ProtoJSON",
		"empty": "invalid ProtoJSON", "oversize": "stdout exceeds 1048576 bytes",
	} {
		t.Run(mode, func(t *testing.T) {
			h, err := FromManifest(stdioManifest(t, mode, ""))
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			if _, err := h.BeforeStartRun(ctx, &pb.BeforeStartRunRequest{}); err == nil || !strings.Contains(err.Error(), message) {
				t.Fatalf("unexpected error: %v", err)
			}
			if mode == "empty" {
				got, err := h.AfterRunCompleted(ctx, &pb.AfterRunCompletedRequest{})
				assertResponse(t, got, &pb.AfterRunCompletedResponse{}, err)
			}
		})
	}
}

func TestStdioTimeout(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "pid")
	m := stdioManifest(t, "timeout", marker)
	m.Spec.TimeoutMs = 1500
	h, err := FromManifest(m)
	if err != nil {
		t.Fatal(err)
	}
	_, err = h.BeforeStartRun(context.Background(), &pb.BeforeStartRunRequest{})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unexpected timeout error: %v", err)
	}
	assertProcessExited(t, marker)
}

func assertProcessExited(t *testing.T, marker string) {
	t.Helper()
	data, err := os.ReadFile(marker)
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS == "windows" {
		return
	} // Unix process-state inspection, including zombie children.
	deadline := time.Now().Add(3 * time.Second)
	for {
		status, err := exec.Command("ps", "-o", "stat=", "-p", string(data)).Output()
		if err != nil {
			var exitErr *exec.ExitError
			if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 {
				return
			}
			t.Fatal(err)
		}
		if strings.HasPrefix(strings.TrimSpace(string(status)), "Z") {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("process %s is still active: %s", data, status)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func TestStdioReapsDescendantAfterLeaderExit(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "pid")
	hook, err := FromManifest(stdioManifest(t, "leader-exits", marker))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := hook.BeforeStartRun(t.Context(), &pb.BeforeStartRunRequest{}); err != nil {
		t.Fatal(err)
	}
	assertProcessExited(t, marker)
}
