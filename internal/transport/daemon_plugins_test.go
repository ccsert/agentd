package transport_test

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/events"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/transport"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
)

type testPluginManager struct {
	status *pb.PluginRuntimeStatus
}

func (m testPluginManager) ListPlugins(context.Context) (*pb.ListPluginsResponse, error) {
	return &pb.ListPluginsResponse{Plugins: []*pb.PluginRuntimeStatus{m.status}}, nil
}

func (m testPluginManager) ReloadPlugins(_ context.Context, req *pb.ReloadPluginsRequest) (*pb.ReloadPluginsResponse, error) {
	return &pb.ReloadPluginsResponse{Plugins: []*pb.PluginRuntimeStatus{m.status}, Reloaded: req.GetPluginNames()}, nil
}

func TestPluginRPCsRequireMasterBearerAndRedact(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, kernel, _, _ := tunnelFixture(t, "")
	driver := &scopedTestDriver{tunnelDriver: tunnelDriver{sessions: make(chan *tunnelSession, 1)}}
	kernel.Runtimes().MustRegister(driver)
	bus := events.NewBus()
	status := &pb.PluginRuntimeStatus{
		Name: "agentd-driver-fixture",
		Options: []*pb.PluginOptionState{
			{Key: "token", Secret: true, IsSet: true, Value: "private-fixture-token", Source: "secret-store"},
			{Key: "mode", IsSet: true, Value: "fixture", Source: "profile"},
		},
		OptionSchemas: []*pb.PluginOptionSchema{{Key: "token", Secret: true, DefaultValue: "private-default"}},
	}
	const master = "operator"
	server := transport.NewDaemonServer(config.Config{}, "machine", kernel).
		WithLocalAuthToken(master).WithEventBus(bus).WithPluginManager(testPluginManager{status})
	ts := httptest.NewServer(server.Handler())
	defer ts.Close()
	client := agentdv1connect.NewDaemonServiceClient(ts.Client(), ts.URL)
	if _, err := kernel.StartRun(ctx, &pb.RunSpec{
		RuntimeId: driver.ID(), RunId: "caller", WorkspaceGroup: "group",
		AgentVisibility: pb.AgentVisibility_AGENT_VISIBILITY_SIBLINGS_READONLY,
	}, 0); err != nil {
		t.Fatal(err)
	}
	if _, ok := kernel.ValidateScopedToken(driver.token); !ok {
		t.Fatal("fixture did not mint a valid scoped token")
	}
	list := &pb.ListPluginsRequest{}
	reload := &pb.ReloadPluginsRequest{PluginNames: []string{status.Name}, DrainTimeoutSeconds: 10}
	if _, err := client.ListPlugins(ctx, bearerRequest(list, driver.token)); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("scoped list: %v", err)
	}
	if _, err := client.ReloadPlugins(ctx, bearerRequest(reload, driver.token)); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("scoped reload: %v", err)
	}
	if _, err := client.ReloadPlugins(ctx, connect.NewRequest(reload)); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("anonymous reload: %v", err)
	}

	// Establish a cursor before the reload, then resume the stream from it.
	bus.Publish(ctx, spi.Event{Kind: spi.EventCapabilityBundleUpdated})
	watch, err := client.WatchDaemonEvents(ctx, bearerRequest(&pb.WatchDaemonEventsRequest{}, master))
	if err != nil {
		t.Fatal(err)
	}
	defer watch.Close()
	assertMasked := func(statuses []*pb.PluginRuntimeStatus) {
		t.Helper()
		if len(statuses) != 1 || len(statuses[0].GetOptions()) != 2 {
			t.Fatal("missing plugin option status")
		}
		got := statuses[0]
		if secret := got.Options[0]; !secret.GetIsSet() || !secret.GetSecret() || secret.GetValue() != "" ||
			got.Options[1].GetValue() != "fixture" || got.GetOptionSchemas()[0].GetDefaultValue() != "" {
			t.Fatal("unexpected public plugin status")
		}
	}
	listed, err := client.ListPlugins(ctx, bearerRequest(list, master))
	if err != nil {
		t.Fatal(err)
	}
	assertMasked(listed.Msg.GetPlugins())
	result, err := client.ReloadPlugins(ctx, bearerRequest(reload, master))
	if err != nil || len(result.Msg.GetReloaded()) != 1 {
		t.Fatalf("master reload failed: %v", err)
	}
	assertMasked(result.Msg.GetPlugins())
	if status.Options[0].GetValue() != "private-fixture-token" {
		t.Fatal("transport mutated the manager's status")
	}
	if !watch.Receive() {
		t.Fatalf("missing reload event: %v", watch.Err())
	}
	event := watch.Msg().GetEvent()
	if event.GetKind() != pb.DaemonEventKind_DAEMON_EVENT_KIND_PLUGIN_RELOADED || !event.GetOccurredAt().IsValid() {
		t.Fatalf("unexpected daemon event: %v", event)
	}
}

func TestPluginRPCsWithoutManager(t *testing.T) {
	_, kernel, _, _ := tunnelFixture(t, "")
	server := transport.NewDaemonServer(config.Config{}, "machine", kernel).WithLocalAuthToken("operator")
	ts := httptest.NewServer(server.Handler())
	defer ts.Close()
	client := agentdv1connect.NewDaemonServiceClient(ts.Client(), ts.URL)
	if _, err := client.ListPlugins(t.Context(), bearerRequest(&pb.ListPluginsRequest{}, "operator")); connect.CodeOf(err) != connect.CodeUnimplemented {
		t.Fatalf("list: %v", err)
	}
	if _, err := client.ReloadPlugins(t.Context(), bearerRequest(&pb.ReloadPluginsRequest{}, "operator")); connect.CodeOf(err) != connect.CodeUnimplemented {
		t.Fatalf("reload: %v", err)
	}
}
