package agent

import (
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"testing/synctest"
	"time"
)

// cgroup writes the files of a cgroup, by name.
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
