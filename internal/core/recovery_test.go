package core

import (
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

// TestR3_KilledAtEveryCall kills the controller before and after every port call of a job's life, and the one that
// takes over at each of its calls. The last controller has to bring the job to the end that an undisturbed one
// reaches, for the same reason, without leaving anything. Only a controller that dies between marking the job as
// started and creating its pod loses the pod, which fails the job (J4). The job's end may fall into a time without a
// controller (R1, R4).
func TestR3_KilledAtEveryCall(t *testing.T) {
	const deleted = "the job's pod was deleted"
	type outcome struct {
		ran    int
		result string
		report string // of the controller, "-" if it reported nothing
	}
	type death struct {
		at       string // the call
		after    bool   // its effect
		downtime time.Duration
	}
	for name, test := range map[string]struct {
		job  fakeJob
		want outcome
	}{
		"succeeds": {fakeJob{startAfter: 5 * time.Second, runFor: 3 * time.Minute, meterAfter: 5 * time.Second},
			outcome{1, "succeeded", "-"}},
		"dies": {fakeJob{runFor: time.Minute, exit: 137, oom: true, reason: "out of memory"},
			outcome{1, "failed", "out of memory"}},
		"vanishes":  {fakeJob{runFor: time.Minute, exit: 137, vanishes: true}, outcome{1, "failed", deleted}},
		"unseen":    {fakeJob{runFor: time.Minute, vanishes: true}, outcome{1, "succeeded", "-"}},
		"swept":     {fakeJob{runFor: time.Minute, swept: true}, outcome{1, "succeeded", "-"}},
		"withdrawn": {fakeJob{withdrawn: true}, outcome{0, "withdrawn", "-"}},
		"never": {fakeJob{startAfter: -1},
			outcome{0, "failed", "The job's pod did not start within 10m0s: 0/3 nodes are available"}},
		"canceled while running": {fakeJob{runFor: time.Hour, cancelRunning: time.Minute},
			outcome{1, "canceled", "-"}},
		"canceled while running, agent stuck": {fakeJob{runFor: time.Hour, cancelRunning: time.Minute, ignoresCancel: true},
			outcome{1, "canceled", ""}},
		"canceled while waiting": {fakeJob{startAfter: 8 * time.Minute, runFor: time.Minute, cancelWaiting: 90 * time.Second},
			outcome{0, "canceled", ""}},
	} {
		// live lets controllers die one after the other and returns the calls of the last one that had a chance to live.
		live := func(t *testing.T, deaths ...death) (calls []string) {
			synctest.Test(t, func(t *testing.T) {
				job, want := test.job, test.want
				w := newWorld(t, &job)
				var all []*controller
				lost := false
				for _, d := range append(deaths, death{}) {
					c := w.start(t, testConfig(), func(call string, after bool) bool { return call == d.at && after == d.after })
					all = append(all, c)
					select {
					case <-c.done:
						w.pass(d.downtime)
					case <-time.After(3 * time.Hour):
						c.shutdown()
					}
					calls = c.calls
					for _, r := range w.records {
						lost = lost || r.Started && w.count("Start") == 0 && !job.canceled
					}
				}
				w.check(t)
				if lost {
					want = outcome{0, "failed", unseen.Reason}
				}
				got := outcome{job.ran, job.result, "-"}
				if len(job.reports) > 0 {
					got.report = strings.Join(job.reports, " AND ")
				}
				if job.vanishes && got.report == unseen.Reason {
					got.report = want.report // No controller saw the pod before it went.
				}
				if got != want {
					t.Errorf("got %+v, want %+v\n%s", got, want, strings.Join(w.effects, "\n"))
				}
				for _, name := range []string{"brigada_jobs_completed_total", "brigada_job_duration_seconds",
					"brigada_job_start_duration_seconds"} {
					if n := total(t, name, all...); n > 1 {
						t.Errorf("%s: counted %v times", name, n)
					}
				}
			})
			if t.Failed() {
				t.Fatalf("killed at %+v", deaths)
			}
			return calls
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			for _, first := range live(t) {
				live(t, death{first, false, 0})
				live(t, death{first, false, 4 * time.Minute})
				live(t, death{first, true, 4 * time.Minute})
				// The state before a call is the one after the call before it, so two deaths need only one kind.
				for _, second := range live(t, death{first, true, 0}) {
					live(t, death{first, true, 0}, death{second, true, 0})
				}
			}
		})
	}
}

// TestR3_KilledOften lets no controller live for more than a few calls.
func TestR3_KilledOften(t *testing.T) {
	for _, calls := range []int{20, 23, 37, 60} {
		synctest.Test(t, func(t *testing.T) {
			jobs := make([]*fakeJob, 20)
			for i := range jobs {
				jobs[i] = &fakeJob{startAfter: time.Duration(i) * time.Second, runFor: time.Duration(i%7) * time.Minute}
			}
			w := newWorld(t, jobs...)
			unfinished := func() (n int) {
				w.do(func() { n = w.demand("o/r") })
				return n
			}
			controllers := 0
			for unfinished() > 0 && controllers < 500 {
				n, last := 0, calls+controllers%2 // Before the effect of a call and after it, in turn.
				controllers++
				c := w.start(t, testConfig(), func(string, bool) bool { n++; return n == last })
				select {
				case <-c.done:
				case <-time.After(time.Hour):
					c.shutdown()
				}
			}
			w.run(t, testConfig(), time.Hour)
			lost := 0
			for _, j := range jobs {
				switch {
				case j.ran == 1 && j.result == "succeeded" && len(j.reports) == 0:
				case j.ran == 0 && j.result == "failed" && len(j.reports) == 1:
					lost++
				default:
					t.Errorf("%s ran %d times, result %s, reports %q", j.id, j.ran, j.result, j.reports)
				}
			}
			if w.most > 5 || controllers < 5 || lost > controllers {
				t.Errorf("%d takers at a time, %d controllers, %d jobs lost their pod", w.most, controllers, lost)
			}
		})
	}
}
