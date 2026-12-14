package runtimes

import (
	"fmt"
	"strings"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestInventoryRows(t *testing.T) {
	var rows InventoryRows
	if section := rows.Section(); section.State != pb.InventoryState_INVENTORY_STATE_AVAILABLE || len(section.Entries) != 0 {
		t.Fatal(section)
	}
	for _, name := range []string{"", "\nsecret", "a/b", "c:\\test", strings.Repeat("a", 257)} {
		rows.Add(name, "ignored", "")
	}
	rows.Add("sample", "a", "https://invalid")
	rows.Add("sample", "a", "")
	rows.Add("sample", "b", "1.0")
	got := rows.Section()
	if got.State != pb.InventoryState_INVENTORY_STATE_PARTIAL || len(got.Entries) != 2 || got.Entries[0].Version != "" || got.Entries[1].Server != "b" {
		t.Fatal(got)
	}
	var overflow InventoryRows
	for i := range 513 {
		overflow.Add(fmt.Sprintf("item-%03d", i), "", "")
	}
	if section := overflow.Section(); section.State != pb.InventoryState_INVENTORY_STATE_PARTIAL || len(section.Entries) != 512 {
		t.Fatal("missing overflow state")
	}
}
