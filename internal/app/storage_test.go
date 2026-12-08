package app

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestComposeSweepsProfileScratchAndWiresArtifactStore(t *testing.T) {
	data := t.TempDir()
	cfg := config.Config{
		Profile: "scratch-test", DataDir: data,
		ScratchDir: filepath.Join(data, "private"), ArtifactsDir: filepath.Join(data, "artifacts"),
	}
	for _, group := range []string{"runtime-cfg", "skills", "staging", "keep"} {
		dir := filepath.Join(cfg.ScratchDir, group, "crash-leftover")
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "private-config"), []byte("sample-credential"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	application, err := Compose(t.Context(), cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer application.Close()
	for _, group := range []string{"runtime-cfg", "skills", "staging", "keep"} {
		entries, err := os.ReadDir(filepath.Join(cfg.ScratchDir, group))
		if err != nil || (len(entries) == 1) != (group == "keep") {
			t.Fatalf("scratch group %s: %v, %v", group, entries, err)
		}
	}
	uploaded, err := application.Kernel.ImportWorkspaceSnapshot(t.Context(), &pb.ImportWorkspaceSnapshotRequest{
		Data: []byte("snapshot data"), Final: true,
	})
	if err != nil || !uploaded.GetCompleted() {
		t.Fatalf("artifact store wiring: %v, %v", uploaded, err)
	}
	path := filepath.Join(cfg.ArtifactsDir, "snapshots", uploaded.GetSnapshot().GetSnapshotId()+".tar.gz")
	if got, err := os.ReadFile(path); err != nil || string(got) != "snapshot data" {
		t.Fatalf("stored snapshot: %q, %v", got, err)
	}
	driver := &sessionDirectoryDriver{}
	application.Runtimes.MustRegister(driver)
	_, err = application.Kernel.StartRun(t.Context(), &pb.RunSpec{RuntimeId: driver.ID()}, 0)
	if !errors.Is(err, errSessionDirectoryProbe) || driver.opened.SessionStoreDir != cfg.RuntimeSessionsDir() || driver.opened.ScratchDir != cfg.ScratchDir {
		t.Fatalf("runtime directories: session=%q scratch=%q, %v", driver.opened.SessionStoreDir, driver.opened.ScratchDir, err)
	}
}

var errSessionDirectoryProbe = errors.New("captured runtime request")

type sessionDirectoryDriver struct {
	spi.RuntimeDriver
	opened spi.OpenRequest
}

func (*sessionDirectoryDriver) ID() string { return "session-directory-fixture" }

func (d *sessionDirectoryDriver) OpenSession(_ context.Context, request spi.OpenRequest) (spi.RuntimeSession, error) {
	d.opened = request
	return nil, errSessionDirectoryProbe
}
