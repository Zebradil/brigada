package agent

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// A sample per second was seen to miss a burst worth 28 % of a job's peak.
const sampleEvery = 100 * time.Millisecond

// Usage is what the agent's container used while the Worker ran. It has the JSON form of core.Measurement.
type Usage struct {
	EndedAt            time.Time `json:"ended_at"`
	Duration           float64   `json:"duration_s"`
	WorkingSetMax      uint64    `json:"working_set_max_bytes"`
	MemoryPeak         uint64    `json:"memory_peak_bytes"` // with the page cache
	CPU                float64   `json:"cpu_s"`
	MemoryPressureFull float64   `json:"memory_pressure_full_s"`
	CPUPressureSome    float64   `json:"cpu_pressure_some_s"`
}

// measure samples the container's cgroup until the returned function is called, which returns the usage. It is zero
// when the cgroup cannot be read, as without cgroup v2: the job matters more than its usage.
func (a *agent) measure() (stop func() Usage) {
	unmeasured := func(err error) Usage {
		a.log.Warn("could not measure the job's usage", "error", cause(err))
		return Usage{}
	}
	var u Usage
	sample := func() error {
		ws, err := workingSet(a.cgroup)
		if err == nil {
			u.WorkingSetMax = max(u.WorkingSetMax, ws)
		}
		return err
	}
	read := func() (counters, error) {
		if err := sample(); err != nil {
			return counters{}, err
		}
		return readCounters(a.cgroup)
	}
	start := time.Now()
	before, err := read()
	if err != nil {
		u := unmeasured(err)
		return func() Usage { return u }
	}
	quit, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(sampleEvery)
		defer tick.Stop()
		for {
			select {
			case <-quit:
				return
			case <-tick.C:
				_ = sample() // a lasting problem shows at the end
			}
		}
	}()
	return func() Usage {
		close(quit)
		<-done
		after, err := read()
		if err != nil {
			return unmeasured(err)
		}
		u.EndedAt = time.Now().UTC()
		u.Duration = time.Since(start).Seconds()
		peak, _ := cgroupValue(a.cgroup, "memory.peak", "") // since Linux 5.19
		u.MemoryPeak = max(peak, u.WorkingSetMax)
		u.CPU = seconds(before.cpu, after.cpu)
		u.MemoryPressureFull = seconds(before.memoryFull, after.memoryFull)
		u.CPUPressureSome = seconds(before.cpuSome, after.cpuSome)
		return u
	}
}

// counters only grow, in microseconds.
type counters struct{ cpu, memoryFull, cpuSome uint64 }

func readCounters(dir string) (c counters, err error) {
	// Kernels can lack pressure information, which then stays 0.
	c.memoryFull, _ = cgroupValue(dir, "memory.pressure", "full")
	c.cpuSome, _ = cgroupValue(dir, "cpu.pressure", "some")
	c.cpu, err = cgroupValue(dir, "cpu.stat", "usage_usec")
	return c, err
}

func seconds(before, after uint64) float64 { return float64(after-min(before, after)) / 1e6 }

// workingSet is memory without the page cache that the kernel can drop first, as the kubelet counts it.
func workingSet(dir string) (uint64, error) {
	current, err := cgroupValue(dir, "memory.current", "")
	if err != nil {
		return 0, err
	}
	inactive, err := cgroupValue(dir, "memory.stat", "inactive_file")
	return current - min(inactive, current), err
}

// cgroupValue returns the last number of the line that starts with key, or of the first line without a key.
func cgroupValue(dir, file, key string) (uint64, error) {
	b, err := os.ReadFile(filepath.Join(dir, file))
	if err != nil {
		return 0, err
	}
	for line := range strings.Lines(string(b)) {
		if f := strings.Fields(line); len(f) > 0 && (key == "" || f[0] == key) {
			return strconv.ParseUint(strings.TrimPrefix(f[len(f)-1], "total="), 10, 64)
		}
	}
	return 0, fmt.Errorf("%s lacks %q", file, key)
}
