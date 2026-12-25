package agent

import (
	"context"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

func cgroup(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for name, text := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func idleCgroup() map[string]string {
	return map[string]string{
		"memory.current":  "1000\n",
		"memory.stat":     "anon 500\ninactive_file 400\nactive_file 100\n",
		"memory.peak":     "5000\n",
		"cpu.stat":        "usage_usec 1000000\nuser_usec 900000\n",
		"memory.pressure": "some avg10=0.00 avg60=0.00 avg300=0.00 total=7\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=500000\n",
		"cpu.pressure":    "some avg10=0.00 avg60=0.00 avg300=0.00 total=250000\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=9\n",
	}
}

func TestS5_Usage(t *testing.T) {
	burst := map[string]string{"memory.current": "4000\n"}
	calm := map[string]string{
		"memory.current":  "1000\n",
		"cpu.stat":        "usage_usec 3500000\n",
		"memory.pressure": "some total=8\nfull avg10=0.00 total=600000\n",
		"cpu.pressure":    "some avg10=0.00 total=1000000\nfull total=9\n",
	}
	for name, tc := range map[string]struct {
		lacks string
		want  Usage
	}{
		"all": {"", Usage{Duration: 60, WorkingSetMax: 3600, MemoryPeak: 5000, CPU: 2.5, MemoryPressureFull: 0.1,
			CPUPressureSome: 0.75}},
		"old kernel": {"memory.peak", Usage{Duration: 60, WorkingSetMax: 3600, MemoryPeak: 3600, CPU: 2.5,
			MemoryPressureFull: 0.1, CPUPressureSome: 0.75}},
		"no pressure":   {"cpu.pressure", Usage{Duration: 60, WorkingSetMax: 3600, MemoryPeak: 5000, CPU: 2.5, MemoryPressureFull: 0.1}},
		"no memory":     {"memory.current", Usage{}},
		"no statistics": {"memory.stat", Usage{}},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			put := func(t *testing.T, files map[string]string) {
				delete(files, tc.lacks)
				cgroup(t, dir, files)
			}
			put(t, idleCgroup())
			synctest.Test(t, func(t *testing.T) {
				stop := (&agent{log: slog.New(slog.DiscardHandler), cgroup: dir}).measure()
				time.Sleep(30 * time.Second)
				synctest.Wait()
				put(t, maps.Clone(burst))
				time.Sleep(sampleEvery)
				synctest.Wait()
				put(t, maps.Clone(calm))
				time.Sleep(30*time.Second - sampleEvery)
				if tc.want != (Usage{}) {
					tc.want.EndedAt = time.Now().UTC()
				}
				if got := stop(); got != tc.want {
					t.Errorf("got  %+v\nwant %+v", got, tc.want)
				}
			})
		})
	}
}

// The page cache must not count as working set, also when only its size cannot be read.
func TestS5_FailedSample(t *testing.T) {
	dir := t.TempDir()
	cgroup(t, dir, idleCgroup())
	synctest.Test(t, func(t *testing.T) {
		stop := (&agent{log: slog.New(slog.DiscardHandler), cgroup: dir}).measure()
		cgroup(t, dir, map[string]string{"memory.current": "9000\n", "memory.stat": "anon 500\n"})
		time.Sleep(sampleEvery)
		synctest.Wait()
		cgroup(t, dir, idleCgroup())
		if u := stop(); u.WorkingSetMax != 600 {
			t.Errorf("working set %d, want 600", u.WorkingSetMax)
		}
	})
}

// The usage covers the Worker's start, but not the completion that the agent waits for after the Worker's end.
func TestS5_UsageWindow(t *testing.T) {
	dir := t.TempDir()
	cgroup(t, dir, idleCgroup())
	simulate(t, nil, func(s *sim) {
		s.complete = func(context.Context) error { time.Sleep(completeTimeout); return nil }
		s.frame(newJobRequest, "the job")
		time.Sleep(time.Minute)
		s.signals <- syscall.SIGTERM
		synctest.Wait()
		s.exited <- 1
		synctest.Wait()
		cgroup(t, dir, map[string]string{"cpu.stat": "usage_usec 9000000\n"})
		r := <-s.report
		if r.Reason != shutdownText || r.Usage.CPU != 2 || r.Usage.Duration != 60 ||
			!r.Usage.EndedAt.Equal(s.begin.Add(time.Minute)) {
			t.Errorf("report %+v, want 2 s of CPU time in the first minute", r)
		}
	}, func(a *agent) {
		a.cgroup = dir
		start := a.start
		a.start = func() (*process, error) {
			cgroup(t, dir, map[string]string{"cpu.stat": "usage_usec 3000000\n"})
			return start()
		}
	})
}

// CI runs this in GitHub's runner image, where the cgroup is a real container's.
func TestS5_ContainerUsage(t *testing.T) {
	if os.Getenv("TEST_STOCK_WORKER") == "" {
		t.Skip("not in a container")
	}
	const size = 64 << 20
	stop := (&agent{log: slog.New(slog.NewTextHandler(os.Stderr, nil)), cgroup: "/sys/fs/cgroup"}).measure()
	memory := make([]byte, size)
	for i := range memory {
		memory[i] = byte(i)
	}
	time.Sleep(3 * sampleEvery)
	runtime.KeepAlive(memory)
	u := stop()
	t.Logf("%+v", u)
	if u.WorkingSetMax < size || u.WorkingSetMax > 100*size || u.MemoryPeak < u.WorkingSetMax || u.CPU <= 0 ||
		u.Duration < 0.3 || u.Duration > 60 {
		t.Errorf("implausible usage %+v", u)
	}
}
