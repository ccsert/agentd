package pi

import (
	"os"
	"path/filepath"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestPiInventoryCommands(t *testing.T) {
	skills, commands := piCommands([]piInventoryEntry{{"skill:sample", "skill"}, {"skill:unknown", "prompt"}, {"other", "extension"}})
	if len(skills.Entries) != 1 || skills.Entries[0].Name != "sample" || len(commands.Entries) != 3 || commands.State != pb.InventoryState_INVENTORY_STATE_PARTIAL {
		t.Fatal(skills, commands)
	}
}

func TestNativePiInventory(t *testing.T) {
	path := os.Getenv("AGENTD_TEST_PI_EXECUTABLE")
	if path == "" {
		t.Skip("set AGENTD_TEST_PI_EXECUTABLE to test Pi inventories")
	}
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	dir := filepath.Join(home, ".pi", "agent")
	t.Setenv("PI_CODING_AGENT_DIR", dir)
	writeFixture(t, filepath.Join(dir, "skills", "inventory-sample", "SKILL.md"), "---\nname: inventory-sample\ndescription: fixture\n---\nnotes")
	writeFixture(t, filepath.Join(dir, "prompts", "example.md"), "sample")
	inv, err := New(path).Inventory(t.Context(), t.TempDir())
	if err != nil || len(inv.GetSkills().GetEntries()) != 1 || inv.Skills.Entries[0].Name != "inventory-sample" || len(inv.Commands.Entries) < 2 {
		t.Fatal(inv, err)
	}
}
