package execution

import (
	"os/exec"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestProcessTreeClosesWithUnreapedChild(t *testing.T) {
	command := exec.Command("/usr/bin/true")
	tree, err := startProcessTree(command)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := command.Wait(); err != nil {
			t.Errorf("reap test child: %v", err)
		}
	})

	deadline := time.Now().Add(5 * time.Second)
	for {
		proc, err := unix.SysctlKinfoProc("kern.proc.pid", command.Process.Pid)
		if err != nil {
			t.Fatalf("inspect test child: %v", err)
		}
		if proc.Proc.P_stat == darwinZombieState {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("test child did not exit")
		}
		time.Sleep(10 * time.Millisecond)
	}

	if err := tree.Close(); err != nil {
		t.Fatalf("close process group with only an exited child: %v", err)
	}
}
