package sizing

import (
	"math"
	"regexp"
	"testing"
	"time"

	"github.com/zebradil/brigada/internal/core"
)

func TestS1_JobKey(t *testing.T) {
	got := jobKey(core.Key{Repository: "Octo/App",
		Workflow: "Octo/ci/.github/workflows/ci.yaml@refs/heads/main", Job: "ci / Check"})
	want := key{"octo/app", "octo/ci/.github/workflows/ci.yaml", "ci / check"}
	if got != want {
		t.Errorf("jobKey = %+v", got)
	}
}

func TestLegsPattern(t *testing.T) {
	for _, tc := range []struct {
		job   string
		match []string
		miss  []string
	}{
		{"test (1.24, linux)", []string{"test", "test (1.25, darwin)", "test (1.24, linux)"},
			[]string{"test-docs", "tests (1)", "ci / test (1)"}},
		{"build", []string{"build", "build (x)"}, []string{"build2"}},
		{"ci (a) / check", []string{"ci (a) / check", "ci (a) / check (x)"}, []string{"ci (b) / check"}},
		{"a.b (x)", []string{"a.b"}, []string{"axb"}},
	} {
		re := regexp.MustCompile("^(?:" + (key{job: tc.job}).legsPattern() + ")$")
		for _, s := range tc.match {
			if !re.MatchString(s) {
				t.Errorf("%q: pattern %s misses %q", tc.job, re, s)
			}
		}
		for _, s := range tc.miss {
			if re.MatchString(s) {
				t.Errorf("%q: pattern %s matches %q", tc.job, re, s)
			}
		}
	}
}

func TestFit(t *testing.T) {
	for in, want := range map[float64]int64{0: 0, gib: 2 * gib, 100*mib + 1: 201 * mib, 5 * gib: memCap,
		30 * gib: memCap} {
		if got := fit(in, 2, memCap); got != want {
			t.Errorf("fit(%v MiB) = %v MiB, want %v MiB", in/mib, got/mib, want/mib)
		}
	}
}

var t0 = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

// runs builds complete runs of job, newest last, from working-set maxima in GiB.
func runs(job string, wsGiB ...float64) []run {
	var out []run
	for i, ws := range wsGiB {
		out = append(out, run{job: job, at: t0.Add(time.Duration(i) * time.Hour), ws: ws * gib, limit: 6 * gib,
			cpu: 60, dur: 60, complete: true})
	}
	return out
}

var defaultRule = rule{DefaultMemoryFactor, DefaultOOMFactor, memCap}

func TestRecommend(t *testing.T) {
	def := core.Size{MemoryLimit: 6 * gib, MemoryRequest: 3 * gib, CPU: 1}
	oomLast := runs("test (a)", 1, 1, 1)
	oomLast = append(oomLast, run{job: "test (a)", at: t0.Add(10 * time.Hour), ws: 3 * gib, limit: 3 * gib,
		complete: true, oom: true})
	oomOld := append(runs("test (a)", 1), oomLast[3])
	oomOld = append(oomOld, runs("test (a)", 1, 1, 1, 1, 1, 1)...)
	for i := range oomOld[2:] {
		oomOld[2+i].at = t0.Add(time.Duration(11+i) * time.Hour)
	}
	incomplete := runs("test (a)", 9, 9, 9)
	for i := range incomplete {
		incomplete[i].complete = false
	}
	for _, tc := range []struct {
		name        string
		exact, legs []run
		reason      string
		limitGiB    float64
		cpu         float64
		runs        int
	}{
		{"no history", nil, nil, "default", 6, 1, 0},
		{"exact history", runs("test (a)", 0.4, 0.5, 0.42), nil, "history", 0.625, 1, 3},
		{"margin on the max", runs("test (a)", 0.4, 0.9, 0.5), nil, "history", 1.125, 1, 3},
		{"close to the cap", runs("test (a)", 5.66, 6.1, 6.52, 5.9, 6.0), nil, "history", 8.15, 1, 5},
		{"capped", runs("test (a)", 11, 11, 11), nil, "history", 9, 1, 3},
		{"matrix legs", runs("test (a)", 0.5), append(runs("test (a)", 0.5), runs("test (b)", 1.5, 0.4)...),
			"matrix", 1.875, 1, 3},
		{"two runs above default", runs("test (a)", 7, 7), nil, "default", 8.75, 1, 2},
		{"two runs below default", runs("test (a)", 1, 1), nil, "default", 6, 1, 2},
		{"incomplete runs ignored", incomplete, nil, "default", 6, 1, 0},
		{"oom last run bumps", oomLast, nil, "oom", 6, 1, 3},
		{"oom more than 5 runs ago expires", oomOld, nil, "history", 1.25, 1, 7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := recommend(tc.exact, tc.legs, def, defaultRule)
			// fit rounds up to whole MiB, so the expected GiB figures need not be exact.
			if got.Reason != tc.reason || math.Abs(float64(got.MemoryLimit)-tc.limitGiB*gib) >= mib ||
				got.MemoryRequest != got.MemoryLimit || got.CPU != tc.cpu || got.runs != tc.runs {
				t.Errorf("got %s %v GiB cpu %v runs %d, want %s %v GiB cpu %v runs %d",
					got.Reason, float64(got.MemoryLimit)/gib, got.CPU, got.runs, tc.reason, tc.limitGiB, tc.cpu, tc.runs)
			}
		})
	}
}

func TestCPURequest(t *testing.T) {
	r := runs("j", 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1)
	for i := range r {
		r[i].cpu = float64(i+1) * 6 // 0.1 to 2.0 cores over 60 s
	}
	// Nearest-rank p95 of 20 values is the 19th: 1.9 cores, rounded up to 2.
	if got := cpuRequest(r); got != 2 {
		t.Errorf("cpuRequest = %v", got)
	}
	r[19].cpu, r[18].cpu = 6000, 6000
	if got := cpuRequest(r); got != cpuMax {
		t.Errorf("cpuRequest = %v, want the cap", got)
	}
	one := runs("j", 1)
	one[0].cpu = 6
	if got := cpuRequest(one); got != cpuMin {
		t.Errorf("cpuRequest of 0.1 cores = %v, want the floor", got)
	}
}

func TestOOMBumpWithoutMeasurement(t *testing.T) {
	now := time.Now()
	exact := []run{
		{job: "j", at: now.Add(-3 * time.Hour), ws: 1 * gib, limit: 6 * gib, complete: true},
		{job: "j", at: now.Add(-2 * time.Hour), ws: 1 * gib, limit: 6 * gib, complete: true},
		{job: "j", at: now.Add(-1 * time.Hour), ws: 1 * gib, limit: 6 * gib, complete: true},
		{job: "j", at: now, limit: 6 * gib, oom: true}, // not measured
	}
	rec := recommend(exact, exact, core.Size{MemoryLimit: 6 * gib, MemoryRequest: 3 * gib, CPU: 1}, defaultRule)
	if rec.Reason != "oom" || rec.MemoryLimit != 9*gib {
		t.Errorf("recommend = %+v, want a 9 GiB oom bump", rec)
	}
}
