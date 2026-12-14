package runtimes

import (
	"cmp"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

// Inventory identifiers are for display, never for authorization. Reject
// paths, control characters and oversized values rather than truncating IDs.
func InventoryID(s string) bool {
	return len(s) > 0 && len(s) <= 256 && utf8.ValidString(s) && strings.TrimSpace(s) == s &&
		!strings.ContainsAny(s, "/\\\uFFFD") && strings.IndexFunc(s, unicode.IsControl) < 0
}

// InventoryRows only retains the public identifier fields. A missing
// response, malformed row or bounded truncation cannot imply an empty list.
type InventoryRows struct {
	Partial bool
	entries map[[2]string]*pb.InventoryEntry
}

func (r *InventoryRows) Add(name, server, version string) {
	if !InventoryID(name) || (server != "" && !InventoryID(server)) {
		r.Partial = true
		return
	}
	if version != "" && !InventoryID(version) {
		r.Partial = true
		version = ""
	}
	key := [2]string{server, name}
	if prev := r.entries[key]; prev != nil {
		if version != prev.Version {
			r.Partial = true
		}
		return
	}
	if len(r.entries) >= 512 {
		r.Partial = true
		return
	}
	if r.entries == nil {
		r.entries = make(map[[2]string]*pb.InventoryEntry)
	}
	r.entries[key] = &pb.InventoryEntry{Name: name, Server: server, Version: version}
}

func (r *InventoryRows) Section() *pb.InventorySection {
	section := &pb.InventorySection{State: pb.InventoryState_INVENTORY_STATE_AVAILABLE}
	if r.Partial {
		section.State = pb.InventoryState_INVENTORY_STATE_PARTIAL
	}
	for _, entry := range r.entries {
		section.Entries = append(section.Entries, entry)
	}
	slices.SortFunc(section.Entries, func(a, b *pb.InventoryEntry) int {
		return cmp.Or(cmp.Compare(a.Server, b.Server), cmp.Compare(a.Name, b.Name))
	})
	return section
}

func UnsupportedInventory(id string) *pb.RuntimeInventory {
	unsupported := func() *pb.InventorySection {
		return &pb.InventorySection{State: pb.InventoryState_INVENTORY_STATE_UNSUPPORTED}
	}
	return &pb.RuntimeInventory{RuntimeId: id, Skills: unsupported(), Commands: unsupported(), McpServers: unsupported(), Tools: unsupported()}
}
