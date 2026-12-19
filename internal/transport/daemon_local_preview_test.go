package transport_test

import (
	"context"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/events"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	"agentd.dev/agentd/internal/transport"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
)

type previewProbeDriver struct {
	id       string
	mu       sync.Mutex
	observed []previewProbeCall
}

type previewProbeCall struct {
	level       pb.ProbeLevel
	catalogOnly bool
}

func (d *previewProbeDriver) ID() string                { return d.id }
func (d *previewProbeDriver) Family() pb.ProtocolFamily { return pb.ProtocolFamily_PROTOCOL_FAMILY_CODEX }
func (d *previewProbeDriver) Source() string            { return "builtin" }
func (d *previewProbeDriver) OpenSession(context.Context, spi.OpenRequest) (spi.RuntimeSession, error) {
	return nil, nil
}

func (d *previewProbeDriver) Probe(ctx context.Context, level pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	catalogOnly := spi.CatalogOnly(ctx)
	d.mu.Lock()
	d.observed = append(d.observed, previewProbeCall{level: level, catalogOnly: catalogOnly})
	d.mu.Unlock()

	desc := &pb.RuntimeDescriptor{
		RuntimeId:         d.id,
		Installed:         true,
		Version:           "0.179.0",
		ExecutablePath:    "/usr/local/bin/preview-driver",
		ProtocolFamily:    d.Family(),
		Source:            d.Source(),
		AuthState:         pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED,
		ModelCatalogState: pb.ModelCatalogState_MODEL_CATALOG_STATE_NOT_PROBED,
	}
	switch {
	case level == pb.ProbeLevel_PROBE_LEVEL_LOCAL && catalogOnly:
		desc.Models = []*pb.ModelDescriptor{{Id: "local-preview"}}
		desc.ModelCatalogState = pb.ModelCatalogState_MODEL_CATALOG_STATE_PARTIAL
	case level == pb.ProbeLevel_PROBE_LEVEL_MODELS && catalogOnly:
		desc.Models = []*pb.ModelDescriptor{{Id: "models-catalog"}}
		desc.ModelCatalogState = pb.ModelCatalogState_MODEL_CATALOG_STATE_AVAILABLE
	case level == pb.ProbeLevel_PROBE_LEVEL_MODELS:
		desc.AuthState = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED
		desc.Authenticated = true
		desc.Models = []*pb.ModelDescriptor{{Id: "models-full"}}
		desc.ModelCatalogState = pb.ModelCatalogState_MODEL_CATALOG_STATE_AVAILABLE
	case level == pb.ProbeLevel_PROBE_LEVEL_ACCOUNT:
		desc.AuthState = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED
		desc.Authenticated = true
	}
	return desc, nil
}

func (d *previewProbeDriver) lastCall() previewProbeCall {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.observed[len(d.observed)-1]
}

func newPreviewDaemon(t *testing.T, cfg config.Config, token string) (*previewProbeDriver, *core.Kernel, agentdv1connect.DaemonServiceClient) {
	t.Helper()
	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	driver := &previewProbeDriver{id: "preview"}
	rtReg := spi.NewRuntimeRegistry()
	rtReg.MustRegister(driver)
	kernel := core.NewKernel(rtReg, spi.NewWorkspaceRegistry(pb.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR), st, events.NewBus())
	srv := transport.NewDaemonServer(cfg, "machine", kernel)
	if token != "" {
		srv.WithLocalAuthToken(token)
	}
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return driver, kernel, agentdv1connect.NewDaemonServiceClient(ts.Client(), ts.URL)
}

func TestDaemonLocalCatalogOnlyPreviewRPCs(t *testing.T) {
	driver, kernel, client := newPreviewDaemon(t, config.Config{}, "")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	// ProbeRuntimes LOCAL + catalog_only returns PARTIAL preview.
	resp, err := client.ProbeRuntimes(ctx, connect.NewRequest(&pb.ProbeRuntimesRequest{
		Level:         pb.ProbeLevel_PROBE_LEVEL_LOCAL,
		RuntimeIds:    []string{"preview"},
		MaxAgeSeconds: 30,
		CatalogOnly:   true,
	}))
	if err != nil || len(resp.Msg.GetRuntimes()) != 1 {
		t.Fatalf("ProbeRuntimes local preview failed: resp=%v err=%v", resp, err)
	}
	got := resp.Msg.GetRuntimes()[0]
	if got.GetModelCatalogState() != pb.ModelCatalogState_MODEL_CATALOG_STATE_PARTIAL ||
		len(got.GetModels()) != 1 || got.GetModels()[0].GetId() != "local-preview" ||
		got.GetAuthState() != pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED {
		t.Fatalf("unexpected local preview descriptor: %+v", got)
	}

	// StreamRuntimeProbes hits preview cache and does not leak to plain LOCAL.
	streamPreview, err := client.StreamRuntimeProbes(ctx, connect.NewRequest(&pb.StreamRuntimeProbesRequest{
		Level:         pb.ProbeLevel_PROBE_LEVEL_LOCAL,
		RuntimeIds:    []string{"preview"},
		MaxAgeSeconds: 30,
		CatalogOnly:   true,
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer streamPreview.Close()
	if !streamPreview.Receive() || !streamPreview.Msg().GetCached() ||
		streamPreview.Msg().GetRuntime().GetModelCatalogState() != pb.ModelCatalogState_MODEL_CATALOG_STATE_PARTIAL {
		t.Fatalf("expected cached local preview, got msg=%v err=%v", streamPreview.Msg(), streamPreview.Err())
	}

	streamPlain, err := client.StreamRuntimeProbes(ctx, connect.NewRequest(&pb.StreamRuntimeProbesRequest{
		Level:         pb.ProbeLevel_PROBE_LEVEL_LOCAL,
		RuntimeIds:    []string{"preview"},
		MaxAgeSeconds: 30,
		CatalogOnly:   false,
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer streamPlain.Close()
	if !streamPlain.Receive() || streamPlain.Msg().GetCached() ||
		streamPlain.Msg().GetRuntime().GetModelCatalogState() != pb.ModelCatalogState_MODEL_CATALOG_STATE_NOT_PROBED ||
		len(streamPlain.Msg().GetRuntime().GetModels()) != 0 {
		t.Fatalf("plain LOCAL stream leaked preview or hit cache: msg=%v err=%v", streamPlain.Msg(), streamPlain.Err())
	}

	// GetStatus and ProbeHeartbeat never include local preview.
	status, err := client.GetStatus(ctx, connect.NewRequest(&pb.GetStatusRequest{}))
	if err != nil || len(status.Msg.GetMachine().GetRuntimes()) != 1 {
		t.Fatalf("GetStatus failed: status=%v err=%v", status, err)
	}
	if status.Msg.GetMachine().GetRuntimes()[0].GetModelCatalogState() != pb.ModelCatalogState_MODEL_CATALOG_STATE_NOT_PROBED ||
		len(status.Msg.GetMachine().GetRuntimes()[0].GetModels()) != 0 {
		t.Fatalf("GetStatus leaked preview: %+v", status.Msg.GetMachine().GetRuntimes()[0])
	}
	hb, err := kernel.Runtimes().ProbeHeartbeat(ctx, pb.ProbeLevel_PROBE_LEVEL_LOCAL, "preview")
	if err != nil || hb.GetModelCatalogState() != pb.ModelCatalogState_MODEL_CATALOG_STATE_NOT_PROBED || len(hb.GetModels()) != 0 {
		t.Fatalf("ProbeHeartbeat leaked preview: desc=%+v err=%v", hb, err)
	}

	// ACCOUNT and UNSPECIFIED never enable catalog_only even when requested.
	for _, tc := range []struct {
		level     pb.ProbeLevel
		wantLevel pb.ProbeLevel
		wantAuth  pb.RuntimeAuthState
	}{
		{pb.ProbeLevel_PROBE_LEVEL_ACCOUNT, pb.ProbeLevel_PROBE_LEVEL_ACCOUNT, pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED},
		{pb.ProbeLevel_PROBE_LEVEL_UNSPECIFIED, pb.ProbeLevel_PROBE_LEVEL_LOCAL, pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED},
	} {
		out, err := client.ProbeRuntimes(ctx, connect.NewRequest(&pb.ProbeRuntimesRequest{
			Level:       tc.level,
			RuntimeIds:  []string{"preview"},
			CatalogOnly: true,
		}))
		if err != nil || len(out.Msg.GetRuntimes()) != 1 {
			t.Fatalf("ProbeRuntimes(%s) failed: out=%v err=%v", tc.level, out, err)
		}
		if call := driver.lastCall(); call.level != tc.wantLevel || call.catalogOnly {
			t.Fatalf("ProbeRuntimes(%s) passed %+v to driver", tc.level, call)
		}
		desc := out.Msg.GetRuntimes()[0]
		if desc.GetModelCatalogState() != pb.ModelCatalogState_MODEL_CATALOG_STATE_NOT_PROBED || len(desc.GetModels()) != 0 || desc.GetAuthState() != tc.wantAuth {
			t.Fatalf("ProbeRuntimes(%s) unexpected desc: %+v", tc.level, desc)
		}
	}

	// Original MODELS semantics remain intact and isolated from LOCAL preview.
	modelsCat, err := client.ProbeRuntimes(ctx, connect.NewRequest(&pb.ProbeRuntimesRequest{
		Level:         pb.ProbeLevel_PROBE_LEVEL_MODELS,
		RuntimeIds:    []string{"preview"},
		MaxAgeSeconds: 30,
		CatalogOnly:   true,
	}))
	if err != nil || modelsCat.Msg.GetRuntimes()[0].GetModels()[0].GetId() != "models-catalog" {
		t.Fatalf("MODELS+catalogOnly failed: resp=%v err=%v", modelsCat, err)
	}
	modelsFull, err := client.ProbeRuntimes(ctx, connect.NewRequest(&pb.ProbeRuntimesRequest{
		Level:         pb.ProbeLevel_PROBE_LEVEL_MODELS,
		RuntimeIds:    []string{"preview"},
		MaxAgeSeconds: 30,
		CatalogOnly:   false,
	}))
	if err != nil || modelsFull.Msg.GetRuntimes()[0].GetModels()[0].GetId() != "models-full" {
		t.Fatalf("MODELS full failed: resp=%v err=%v", modelsFull, err)
	}
}

func TestDaemonLocalCatalogOnlyPreservesAuthBoundaries(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	// Configured local bearer token blocks unauthenticated catalog_only probes.
	_, _, authClient := newPreviewDaemon(t, config.Config{LocalAuth: true}, "secret-token")
	if _, err := authClient.ProbeRuntimes(ctx, connect.NewRequest(&pb.ProbeRuntimesRequest{
		Level: pb.ProbeLevel_PROBE_LEVEL_LOCAL, CatalogOnly: true,
	})); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("unauthenticated ProbeRuntimes: %v", err)
	}
	stream, err := authClient.StreamRuntimeProbes(ctx, connect.NewRequest(&pb.StreamRuntimeProbesRequest{
		Level: pb.ProbeLevel_PROBE_LEVEL_LOCAL, CatalogOnly: true,
	}))
	if err == nil {
		_ = stream.Receive()
		err = stream.Err()
		_ = stream.Close()
	}
	if connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("unauthenticated StreamRuntimeProbes: %v", err)
	}

	// Non-loopback listener without bearer token fails closed.
	_, _, pubClient := newPreviewDaemon(t, config.Config{ListenAddr: "0.0.0.0:17420"}, "")
	if _, err := pubClient.ProbeRuntimes(ctx, connect.NewRequest(&pb.ProbeRuntimesRequest{
		Level: pb.ProbeLevel_PROBE_LEVEL_LOCAL, CatalogOnly: true,
	})); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("non-loopback unauthenticated ProbeRuntimes: %v", err)
	}
}
