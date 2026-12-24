package agent

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// CI runs this in GitHub's runner image. The Worker waits for its job, so it is alive while the test looks.
func TestA3_StockWorkerDiagnosticSocket(t *testing.T) {
	worker := os.Getenv("TEST_STOCK_WORKER")
	if worker == "" {
		t.Skip("TEST_STOCK_WORKER is not the path of GitHub's Runner.Worker")
	}
	root := filepath.Dir(filepath.Dir(worker))
	// start returns when done says so, with the number of sockets.
	start := func(t *testing.T, done func(sockets int) bool, env ...string) int {
		tmp := t.TempDir()
		p, err := startWorker(worker, workerEnv(append(os.Environ(), append(env, "TMPDIR="+tmp)...), root), false)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { p.kill(); <-p.exited }()
		for range 300 {
			sockets, _ := filepath.Glob(filepath.Join(tmp, "dotnet-diagnostic-*"))
			if done(len(sockets)) {
				return len(sockets)
			}
			select {
			case code := <-p.exited:
				t.Fatalf("the Worker ended with %d", code)
			case <-time.After(100 * time.Millisecond):
			}
		}
		t.Fatal("the Worker did not get there within 30 seconds")
		return 0
	}

	diag := filepath.Join(root, "_diag")
	if workerVersion(diag) != "" {
		t.Fatal("needs a runner that has not run yet: its log tells when the Worker is up")
	}
	// .NET opens the socket before it runs the program, so the first log line comes later.
	if n := start(t, func(int) bool { return workerVersion(diag) != "" }); n != 0 {
		t.Errorf("job steps can reach %d diagnostic sockets of the Worker", n)
	}
	// The control: without the setting, the same check finds the socket.
	start(t, func(sockets int) bool { return sockets > 0 }, "DOTNET_EnableDiagnostics=1")
}
