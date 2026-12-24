package cpkit

import (
	"testing"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestSelectSandboxMachineAt(t *testing.T) {
	now := time.Now()
	machines := []Machine{
		{
			Descriptor: &pb.MachineDescriptor{
				MachineId: "m-offline",
				Runtimes:  []*pb.RuntimeDescriptor{{RuntimeId: "codex", Installed: true, ExecutionTargets: []string{"host", "container"}}},
			},
			LastSeen:      now.Add(-2 * time.Minute),
			NodeResources: &pb.NodeResources{MaxSandboxContainers: 16, ActiveSandboxContainers: 0, MemoryAvailableBytes: 32 << 30},
		},
		{
			Descriptor: &pb.MachineDescriptor{
				MachineId: "m-full",
				Runtimes:  []*pb.RuntimeDescriptor{{RuntimeId: "codex", Installed: true, ExecutionTargets: []string{"container"}}},
			},
			LastSeen:      now,
			NodeResources: &pb.NodeResources{MaxSandboxContainers: 4, ActiveSandboxContainers: 4, MemoryAvailableBytes: 64 << 30},
		},
		{
			Descriptor: &pb.MachineDescriptor{
				MachineId: "m-host-only",
				Runtimes:  []*pb.RuntimeDescriptor{{RuntimeId: "codex", Installed: true, ExecutionTargets: []string{"host"}}},
			},
			LastSeen:      now,
			NodeResources: &pb.NodeResources{MaxSandboxContainers: 16, ActiveSandboxContainers: 0, MemoryAvailableBytes: 64 << 30},
		},
		{
			Descriptor: &pb.MachineDescriptor{
				MachineId: "m-busy",
				Runtimes:  []*pb.RuntimeDescriptor{{RuntimeId: "codex", Installed: true, ExecutionTargets: []string{"host", "container"}}},
			},
			LastSeen:      now,
			NodeResources: &pb.NodeResources{MaxSandboxContainers: 8, ActiveSandboxContainers: 5, MemoryAvailableBytes: 16 << 30},
		},
		{
			Descriptor: &pb.MachineDescriptor{
				MachineId: "m-best",
				Runtimes:  []*pb.RuntimeDescriptor{{RuntimeId: "codex", Installed: true, ExecutionTargets: []string{"host", "container"}}},
			},
			LastSeen:      now,
			NodeResources: &pb.NodeResources{MaxSandboxContainers: 8, ActiveSandboxContainers: 1, MemoryAvailableBytes: 24 << 30},
		},
	}

	picked, ok := SelectSandboxMachineAt(machines, "codex", now, 30*time.Second)
	if !ok || picked.Descriptor.GetMachineId() != "m-best" {
		t.Fatalf("SelectSandboxMachineAt = (%q, %v), want m-best", picked.Descriptor.GetMachineId(), ok)
	}
	if _, ok := SelectSandboxMachineAt(machines, "cursor", now, 30*time.Second); ok {
		t.Fatal("expected no machine for unadvertised runtime cursor")
	}
}
