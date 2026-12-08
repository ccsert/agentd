package spi

import (
	"context"
	"strings"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type registryWorkspace struct {
	name string
	mode pb.WorkspaceMode
}

func (w registryWorkspace) Name() string           { return w.name }
func (w registryWorkspace) Mode() pb.WorkspaceMode { return w.mode }
func (registryWorkspace) Prepare(context.Context, string, *pb.WorkspaceSpec) (PreparedWorkspace, error) {
	return PreparedWorkspace{}, nil
}

func TestWorkspaceRegistryNamedProviders(t *testing.T) {
	const pluginMode = pb.WorkspaceMode_WORKSPACE_MODE_PLUGIN
	const dirMode = pb.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR
	r := NewWorkspaceRegistry(dirMode)
	r.MustRegister(registryWorkspace{"local", dirMode})
	r.MustRegister(registryWorkspace{"alpha", pluginMode})
	r.MustRegister(registryWorkspace{"beta", pluginMode})
	for _, tt := range []struct {
		mode              pb.WorkspaceMode
		driver, want, err string
	}{
		{mode: pluginMode, driver: "alpha", want: "alpha"},
		{driver: "beta", want: "beta"},
		{want: "local"},
		{mode: pluginMode, err: "plugin_driver is required"},
		{mode: dirMode, driver: "alpha", err: "does not support mode"},
		{driver: "unknown", err: "no workspace provider"},
	} {
		got, err := r.Resolve(&pb.WorkspaceSpec{Mode: tt.mode, PluginDriver: tt.driver})
		if tt.err != "" {
			if err == nil || !strings.Contains(err.Error(), tt.err) {
				t.Errorf("%+v: %v", tt, err)
			}
		} else if err != nil || got.Name() != tt.want {
			t.Errorf("%+v: %v %v", tt, got, err)
		}
	}
}
