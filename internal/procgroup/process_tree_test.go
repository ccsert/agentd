package procgroup

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"testing"
	"time"
)

type processTree struct {
	leader        *exec.Cmd
	grandchildPID int
	exited        chan struct{}
	waitErr       error
}

func startProcessTree(t *testing.T, leaderExits bool) *processTree {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	mode := "stay"
	if leaderExits {
		mode = "exit"
	}
	cmd := treeHelper(ctx, mode)
	Configure(cmd)
	gate, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer gate.Close()
	stdout, childOut, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer stdout.Close()
	defer childOut.Close()
	cmd.Stdout, cmd.Stderr = childOut, os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start leader: %v", err)
	}
	childOut.Close()

	assignErr := Assign(cmd)
	tree := &processTree{leader: cmd, exited: make(chan struct{})}
	t.Cleanup(func() {
		Terminate(cmd, 0)
		<-tree.exited
	})
	go func() {
		tree.waitErr = cmd.Wait()
		close(tree.exited)
	}()
	if assignErr != nil {
		t.Fatalf("assign leader: %v", assignErr)
	}

	// Start the grandchild only after the leader is assigned to the group.
	if _, err := gate.Write([]byte{1}); err != nil {
		t.Fatalf("start grandchild: %v", err)
	}
	if _, err := fmt.Fscan(stdout, &tree.grandchildPID); err != nil || tree.grandchildPID <= 0 {
		t.Fatalf("read grandchild PID: pid=%d err=%v", tree.grandchildPID, err)
	}
	return tree
}

func (tree *processTree) wait(t *testing.T) error {
	t.Helper()
	select {
	case <-tree.exited:
		return tree.waitErr
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for process-group leader")
		return nil
	}
}

func treeHelper(ctx context.Context, mode string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestProcgroupTreeHelper$")
	cmd.Env = append(os.Environ(), "AGENTD_PROCGROUP_TREE_HELPER="+mode)
	return cmd
}

func TestProcgroupTreeHelper(t *testing.T) {
	mode := os.Getenv("AGENTD_PROCGROUP_TREE_HELPER")
	if mode == "" {
		return
	}
	if mode == "grandchild" {
		// Bound the fixture lifetime in case its supervising test aborts.
		time.Sleep(30 * time.Second)
		os.Exit(0)
	}
	if _, err := io.ReadFull(os.Stdin, make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	grandchild := treeHelper(t.Context(), "grandchild")
	if err := grandchild.Start(); err != nil {
		t.Fatal(err)
	}
	fmt.Println(grandchild.Process.Pid)
	if mode == "exit" {
		os.Exit(0)
	}
	_ = grandchild.Wait()
	os.Exit(0)
}
