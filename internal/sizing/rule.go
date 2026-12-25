package sizing

import (
	"math"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/zebradil/brigada/internal/core"
)

const (
	gib       = 1 << 30
	mib       = 1 << 20
	memCap    = 9 * gib
	maxRuns   = 20
	minRuns   = 3
	oomKeep   = 5 // runs after an OOM kill that keep the bump
	cpuMin    = 0.5
	cpuMax    = 4.0
	cpuNoHist = 1.0
)

// The defaults of Config's factors.
const (
	DefaultMemoryFactor = 1.25 // a smaller one lets ordinary variation between runs kill jobs
	DefaultOOMFactor    = 2.0  // the real need of a killed job is unknown
)

// The reasons of a size.
const (
	byHistory = "history"
	byMatrix  = "matrix"
	byOOM     = "oom"
	byDefault = "default"
)

// rule holds what the configuration sets of the size rule.
type rule struct {
	factor, oomFactor float64
	limitCap          int64
}

// fit is factor times b bytes, in whole MiB unless the cap is not.
func fit(b, factor float64, limitCap int64) int64 {
	return int64(min(math.Ceil(b*factor/mib)*mib, float64(limitCap)))
}

// key holds the labels of the ci_job_* series, in lower case.
type key struct{ repo, workflow, job string }

func jobKey(k core.Key) key {
	wf, _, _ := strings.Cut(k.Workflow, "@")
	return key{strings.ToLower(k.Repository), strings.ToLower(wf), strings.ToLower(k.Job)}
}

var matrixSuffix = regexp.MustCompile(` \([^()]*\)$`)

// legsPattern matches the display names of all matrix legs of k's job: the name without its trailing " (...)", alone or
// with any such suffix.
func (k key) legsPattern() string {
	base := matrixSuffix.ReplaceAllString(k.job, "")
	return regexp.QuoteMeta(base) + `( \(.*\))?`
}

// run is one finished job of a key, from the ci_job_* series.
type run struct {
	job      string
	at       time.Time
	ws       float64 // ci_job_memory_working_set_max_bytes
	limit    float64
	cpu, dur float64
	oom      bool
	complete bool
}

type recommendation struct {
	core.Size
	runs    int // runs the memory figure rests on
	histMax float64
	oomBump int64
}

func newestFirst(runs []run) []run {
	runs = slices.Clone(runs)
	slices.SortFunc(runs, func(a, b run) int { return b.at.Compare(a.at) })
	return runs
}

// usable returns the newest maxRuns complete runs without an OOM kill.
func usable(runs []run) []run {
	var out []run
	for _, r := range newestFirst(runs) {
		if r.complete && !r.oom && len(out) < maxRuns {
			out = append(out, r)
		}
	}
	return out
}

func maxWS(runs []run) float64 {
	var m float64
	for _, r := range runs {
		m = max(m, r.ws)
	}
	return m
}

func cpuRequest(runs []run) float64 {
	var rates []float64
	for _, r := range runs {
		if r.dur > 0 {
			rates = append(rates, r.cpu/r.dur)
		}
	}
	if len(rates) == 0 {
		return cpuNoHist
	}
	slices.Sort(rates)
	p95 := rates[int(math.Ceil(0.95*float64(len(rates))))-1]
	return min(max(math.Ceil(p95*2)/2, cpuMin), cpuMax)
}

// recommend sizes a job from the history of its exact key, then of all its matrix legs, then from the default, with an
// OOM bump on top. exact and legs hold the key's runs and its legs' runs (exact included).
func recommend(exact, legs []run, def core.Size, r rule) recommendation {
	var rec recommendation
	ex, lg := usable(exact), usable(legs)
	fromRuns := func(runs []run, reason string) {
		rec = recommendation{runs: len(runs), histMax: maxWS(runs)}
		rec.MemoryLimit, rec.CPU, rec.Reason = fit(rec.histMax, r.factor, r.limitCap), cpuRequest(runs), reason
	}
	switch {
	case len(ex) >= minRuns:
		fromRuns(ex, byHistory)
	case len(lg) >= minRuns:
		fromRuns(lg, byMatrix)
	default:
		rec = recommendation{Size: def, runs: len(ex), histMax: maxWS(ex)}
		rec.MemoryLimit, rec.Reason = max(def.MemoryLimit, fit(rec.histMax, r.factor, r.limitCap)), byDefault
	}
	// OOM bump: the newest OOM kill among the key's last oomKeep+1 finished runs. A kill counts without a
	// measurement, because verdict and limit come from the pod.
	var done []run
	for _, e := range newestFirst(exact) {
		if e.complete || e.oom {
			done = append(done, e)
		}
	}
	for i, last := range done {
		if i > oomKeep {
			break
		}
		if last.oom {
			rec.oomBump = fit(last.limit, r.oomFactor, r.limitCap)
			if rec.oomBump > rec.MemoryLimit {
				rec.MemoryLimit, rec.Reason = rec.oomBump, byOOM
			}
			break
		}
	}
	// Request = limit: a burst then waits for room instead of overcommitting a node and killing the job that uses the
	// most.
	rec.MemoryRequest = rec.MemoryLimit
	return rec
}
