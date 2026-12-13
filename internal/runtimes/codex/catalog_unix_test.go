//go:build !windows

package codex

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestCodexCatalogCancelReapsProcess(t *testing.T) {
	// Cancel only after the real subprocess confirms its second request.
	// A canceled registry batch must not return even the first complete page.
	marker := filepath.Join(t.TempDir(), "probe.pid")
	t.Setenv("AGENTD_CODEX_PROBE_PID", marker)
	registry := spi.NewRuntimeRegistry()
	registry.MustRegister(fakeDriver(t, "catalog-timeout"))
	var wg sync.WaitGroup
	defer wg.Wait()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	type result struct {
		items []*pb.RuntimeDescriptor
		err   error
	}
	done := make(chan result, 1)
	wg.Go(func() {
		items, err := registry.ProbeAll(ctx, pb.ProbeLevel_PROBE_LEVEL_MODELS, nil)
		done <- result{items, err}
	})
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	var pid int
	for pid == 0 {
		select {
		case <-ticker.C:
			raw, err := os.ReadFile(marker)
			if err == nil && len(raw) > 0 {
				pid, err = strconv.Atoi(string(raw))
				if err != nil || pid <= 0 {
					t.Fatalf("invalid test process id: %v", err)
				}
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-done:
			t.Fatal("probe exited before the stalled page")
		}
	}
	cancel()
	select {
	case got := <-done:
		if !errors.Is(got.err, context.Canceled) || len(got.items) != 0 {
			t.Fatalf("cancellation returned %d descriptors, err=%v", len(got.items), got.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("canceled probe did not exit")
	}
	if err := syscall.Kill(-pid, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("probe process group survived cancellation: %v", err)
	}
}
