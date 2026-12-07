package claude

import (
	"context"
	"fmt"
	"os/exec"
	"strings"
	"time"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

var _ spi.RuntimeDriver = (*Driver)(nil)

// Driver implements the self-contained Clean-Room Claude Code bidirectional
// stream-json protocol family via spi.RuntimeDriver.
type Driver struct {
	executable string
}

func New(executable string) *Driver {
	if strings.TrimSpace(executable) == "" {
		executable = "claude"
	}
	return &Driver{executable: executable}
}

func (d *Driver) ID() string                     { return "claude" }
func (d *Driver) Family() agentdv1.ProtocolFamily { return agentdv1.ProtocolFamily_PROTOCOL_FAMILY_CLAUDE }
func (d *Driver) Source() string                 { return "builtin" }

func (d *Driver) Probe(ctx context.Context, _ agentdv1.ProbeLevel) (*agentdv1.RuntimeDescriptor, error) {
	path, err := exec.LookPath(d.executable)
	installed := err == nil
	ver := ""
	if installed {
		ver = probeVersion(ctx, path, "--version")
	}
	return &agentdv1.RuntimeDescriptor{
		RuntimeId:      d.ID(),
		DisplayName:    "Claude Code (stream-json)",
		ProtocolFamily: d.Family(),
		Installed:      installed,
		Version:        ver,
		ExecutablePath: path,
		Capabilities:   defaultCapabilities(),
		Source:         d.Source(),
	}, nil
}

func (d *Driver) OpenSession(_ context.Context, _ spi.OpenRequest) (spi.RuntimeSession, error) {
	return nil, fmt.Errorf("claude stream-json live session executor scheduled for Phase 2 wire milestone (binary=%s)", d.executable)
}

func defaultCapabilities() *agentdv1.RuntimeCapabilities {
	return &agentdv1.RuntimeCapabilities{
		SupportsResume:        true,
		SupportsSteer:         true,
		SupportsWithdraw:      true,
		DurableNativeQueue:    false,
		SupportsCompact:       true,
		SupportsUserQuestions: true,
		SupportsMcpHttp:       true,
		SupportsMcpStdio:      true,
		AttributionTier:       agentdv1.AttributionTier_ATTRIBUTION_TIER_ATTRIBUTED,
		RefusedOptions:        map[string]string{},
	}
}

func probeVersion(ctx context.Context, path string, args ...string) string {
	pctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	out, err := exec.CommandContext(pctx, path, args...).CombinedOutput()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(strings.Split(strings.TrimSpace(string(out)), "\n")[0])
}
