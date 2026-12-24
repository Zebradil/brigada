package agent

import (
	"os"
	"os/exec"
	"syscall"
	"testing"
)

// As a child subreaper, a process inherits orphans like PID 1. It runs on its own: reaping would take away the children
// of other tests.
func TestReapsOrphans(t *testing.T) {
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if os.Getenv("TEST_REAPER") == "" {
		cmd := exec.Command(self, "-test.run=^TestReapsOrphans$", "-test.v")
		cmd.Env = append(os.Environ(), "TEST_REAPER=1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		return
	}
	const setChildSubreaper = 36
	if _, _, errno := syscall.RawSyscall(syscall.SYS_PRCTL, setChildSubreaper, 1, 0); errno != 0 {
		t.Fatal(errno)
	}
	w, err := startWorker(self, append(os.Environ(), "TEST_WORKER=orphan"), true)
	if err != nil {
		t.Fatal(err)
	}
	defer w.in.Close()
	if code := <-w.exited; code != 100 {
		t.Errorf("Worker exit %d, want 100; 101 means that a killed orphan stayed a zombie", code)
	}
}
