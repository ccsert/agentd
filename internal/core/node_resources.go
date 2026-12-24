package core

import (
	"context"
	"runtime"
	"slices"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

// NodeResources reports pure-Go host capacity and sandbox runtime availability
// for heartbeat telemetry and local status inspection.
func (k *Kernel) NodeResources(ctx context.Context) *pb.NodeResources {
	totalMem, availMem := hostMemoryBytes()
	res := &pb.NodeResources{
		MemoryTotalBytes:     totalMem,
		MemoryAvailableBytes: availMem,
		CpuCount:             int32(runtime.NumCPU()),
	}
	for _, prov := range k.sandboxProvisioners() {
		active, limit, runtimes := prov.SandboxMetrics(ctx)
		res.ActiveSandboxContainers += int32(active)
		res.MaxSandboxContainers += int32(limit)
		for _, rt := range runtimes {
			if !slices.Contains(res.SupportedContainerRuntimes, rt) {
				res.SupportedContainerRuntimes = append(res.SupportedContainerRuntimes, rt)
			}
		}
	}
	return res
}
