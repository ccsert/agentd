package cpkit

import (
	"slices"
	"strings"
	"time"
)

// SelectSandboxMachine chooses the healthiest online machine that advertises
// container execution for runtimeID and has available sandbox container capacity.
// Selection prefers higher free sandbox slots, then higher available memory,
// breaking ties deterministically by machine ID.
func (k *Kit) SelectSandboxMachine(runtimeID string, staleAfter time.Duration) (Machine, bool) {
	return SelectSandboxMachineAt(k.Machines(), runtimeID, time.Now(), staleAfter)
}

// SelectSandboxMachineAt evaluates a machine snapshot at a specific timestamp.
func SelectSandboxMachineAt(machines []Machine, runtimeID string, now time.Time, staleAfter time.Duration) (Machine, bool) {
	runtimeID = strings.TrimSpace(runtimeID)
	var best Machine
	bestFree := int32(-1)
	bestMem := int64(0)
	found := false

	for _, m := range machines {
		if !m.Online(now, staleAfter) || m.Descriptor == nil || m.Descriptor.GetHeartbeatOnly() {
			continue
		}
		if runtimeID != "" && !machineSupportsContainerRuntime(m, runtimeID) {
			continue
		}
		free := sandboxHeadroom(m)
		if free <= 0 {
			continue
		}
		mem := m.NodeResources.GetMemoryAvailableBytes()
		if !found || free > bestFree || (free == bestFree && mem > bestMem) {
			best = m
			bestFree = free
			bestMem = mem
			found = true
		}
	}
	return best, found
}

func machineSupportsContainerRuntime(m Machine, runtimeID string) bool {
	for _, rt := range m.Descriptor.GetRuntimes() {
		if rt.GetRuntimeId() == runtimeID && rt.GetInstalled() && slices.Contains(rt.GetExecutionTargets(), "container") {
			return true
		}
	}
	return false
}

func sandboxHeadroom(m Machine) int32 {
	if nr := m.NodeResources; nr != nil && nr.GetMaxSandboxContainers() > 0 {
		return nr.GetMaxSandboxContainers() - nr.GetActiveSandboxContainers()
	}
	if maxRuns := m.Descriptor.GetMaxConcurrentRuns(); maxRuns > 0 {
		return maxRuns - m.ActiveRunCount
	}
	return 1
}
