package runtimes

import (
	"strconv"
	"testing"
)

func TestInteractionIDsNeverRecycle(t *testing.T) {
	var ids InteractionIDs
	issued := make(map[string]bool)
	allocate := func(preferred string) string {
		t.Helper()
		id := ids.Allocate(preferred)
		if id == "" || issued[id] {
			t.Fatalf("allocated empty or reused ID %q for %q", id, preferred)
		}
		issued[id] = true
		return id
	}
	if allocate("first") != "first" {
		t.Fatal("first-use native ID was not preserved")
	}
	allocate("")
	allocate(allocate("first")) // a native ID equal to a generated host ID
	for i := range maxPreferredInteractionIDs + 1 {
		allocate(strconv.Itoa(i))
	}
	allocate("first")
	if len(ids.used) != maxPreferredInteractionIDs {
		t.Fatalf("unexpected digest count %d", len(ids.used))
	}
}
