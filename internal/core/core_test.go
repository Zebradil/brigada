package core

import (
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

// soon is enough for everything that is due at once.
const soon = 100 * time.Millisecond

// failFirst lets the first n calls of that name fail.
func (w *world) failFirst(call string, n int, err error) {
	w.fail = func(c, _ string) error {
		if c != call || n == 0 {
			return nil
		}
		n--
		return err
	}
}

// samples returns what the controller's registry holds, histograms as their number of observations and their sum.
func (c *controller) samples(t *testing.T) map[string]float64 {
	t.Helper()
	families, err := c.reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]float64{}
	for _, f := range families {
		for _, m := range f.GetMetric() {
			var labels []string
			for _, l := range m.GetLabel() {
				labels = append(labels, l.GetName()+"="+l.GetValue())
			}
			name := f.GetName() + "{" + strings.Join(labels, ",") + "}"
			if h := m.GetHistogram(); h != nil {
				out[name+" count"], out[name+" sum"] = float64(h.GetSampleCount()), h.GetSampleSum()
				continue
			}
			out[name] = m.GetGauge().GetValue() + m.GetCounter().GetValue()
		}
	}
	return out
}

func (c *controller) expect(t *testing.T, want map[string]float64) {
	t.Helper()
	got := c.samples(t)
	for name, v := range want {
		if g, ok := got[name]; !ok || g != v {
			t.Errorf("%s = %v (present: %t), want %v", name, g, ok, v)
		}
	}
	if t.Failed() {
		t.Log(strings.Join(slices.Sorted(maps.Keys(got)), "\n"))
	}
}

func TestJ2_Names(t *testing.T) {
	label := regexp.MustCompile(`^[a-z0-9]([a-z0-9-]*[a-z0-9])?-[a-z0-9]{10}$`)
	for repository, prefix := range map[string]string{
		"Owner/Repo":                      "repo-",
		"o/my_repo.go":                    "my-repo-go-",
		"o/.github":                       "github-",
		"o/_":                             "job-",
		"o/" + strings.Repeat("abc_", 30): strings.Repeat("abc-", 10),
	} {
		name := newName(repository)
		if !label.MatchString(name) || !strings.HasPrefix(name, prefix) || len(name) > 50 {
			t.Errorf("%s: %s", repository, name)
		}
		if name == newName(repository) {
			t.Error("the same name twice")
		}
	}
}

func TestD3_D4_TakersFollowDemand(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t)
		cfg := testConfig()
		cfg.Warm = 1
		c := w.start(t, cfg, immortal)
		w.pass(soon)
		if !c.Ready() || len(w.takers) != 1 {
			t.Errorf("ready %t, %d takers without demand, want 1", c.Ready(), len(w.takers))
		}
		w.add(&fakeJob{runFor: time.Hour}, &fakeJob{runFor: time.Hour})
		w.pass(soon)
		if len(w.takers) != 3 {
			t.Errorf("%d takers for 2 jobs, want 3", len(w.takers))
		}
		for range 10 {
			w.add(&fakeJob{runFor: time.Hour})
		}
		w.pass(soon)
		if len(w.takers) != 5 {
			t.Errorf("%d takers for 12 jobs, want 5", len(w.takers))
		}
		c.expect(t, map[string]float64{
			"brigada_demand{repository=o/r}": 12, "brigada_max_jobs{repository=o/r}": 5,
			"brigada_takers{repository=o/r,state=idle}": 0, "brigada_takers{repository=o/r,state=busy}": 5,
			"brigada_jobs{phase=waiting,repository=o/r}": 0, "brigada_jobs{phase=running,repository=o/r}": 5,
		})
		c.shutdown()
	})
}

func TestD3_TwentyJobsOverFiveTakers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		jobs := make([]*fakeJob, 20)
		for i := range jobs {
			jobs[i] = &fakeJob{runFor: time.Minute}
		}
		w := newWorld(t, jobs...)
		begin := time.Now()
		w.run(t, testConfig(), time.Hour)
		for _, j := range jobs {
			if j.ran != 1 || j.result != "succeeded" {
				t.Errorf("%s ran %d times, result %s", j.id, j.ran, j.result)
			}
			if took := j.overAt.Sub(begin); took > 4*time.Minute+10*time.Second {
				t.Errorf("%s was over only after %s", j.id, took)
			}
		}
		if w.most != 5 {
			t.Errorf("%d takers at a time, want 5", w.most)
		}
	})
}

func TestD5_SurplusTakersCloseAfterFiveMinutes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, &fakeJob{withdrawn: true}, &fakeJob{withdrawn: true}) // over after a minute
		c := w.start(t, testConfig(), immortal)
		w.pass(4 * time.Minute)
		w.add(&fakeJob{withdrawn: true}) // From here on only one taker was surplus all the time.
		w.pass(119 * time.Second)
		if len(w.takers) != 2 {
			t.Errorf("%d takers just before the limit, want 2", len(w.takers))
		}
		w.pass(2 * time.Second)
		if len(w.takers) != 1 {
			t.Errorf("%d takers after the limit, want 1", len(w.takers))
		}
		w.pass(3*time.Minute + 57*time.Second)
		if len(w.takers) != 1 {
			t.Error("the other taker was closed too early")
		}
		w.pass(5 * time.Second)
		c.shutdown()
		w.check(t)
	})
}

func TestD5_TakerWithAJobIsKept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		job := &fakeJob{runFor: time.Minute}
		w := newWorld(t, &fakeJob{withdrawn: true})
		w.fail = func(call, name string) error {
			if call == "Close" && w.count("Close") == 0 && len(w.jobs) == 1 {
				// The forge gives the taker a job at the very moment.
				job.id, job.repository, job.exit, job.owner, job.lockedUntil = "late", "o/r", 100, name, time.Now().Add(lockTime)
				w.jobs = append(w.jobs, job)
			}
			return nil
		}
		w.run(t, testConfig(), time.Hour)
		if job.ran != 1 || job.result != "succeeded" {
			t.Errorf("the job ran %d times, result %s", job.ran, job.result)
		}
	})
}

func TestD8_FailingRepositoryBacksOffAlone(t *testing.T) {
	for _, failure := range []error{errFake, ErrTakerGone} {
		synctest.Test(t, func(t *testing.T) {
			good := &fakeJob{repository: "o/good", runFor: time.Minute}
			w := newWorld(t, good)
			for range 3 {
				w.add(&fakeJob{repository: "o/bad"})
			}
			var tries []time.Time
			w.fail = func(call, name string) error {
				if call == "Register" && strings.HasPrefix(name, "bad-") {
					tries = append(tries, time.Now())
					return failure
				}
				return nil
			}
			cfg := testConfig()
			cfg.Repositories = []string{"o/bad", "o/good"}
			begin := time.Now()
			c := w.start(t, cfg, immortal)
			w.pass(10 * time.Minute)
			if good.result != "succeeded" || good.overAt.Sub(begin) > 61*time.Second {
				t.Errorf("the good repository's job: result %q after %s", good.result, good.overAt.Sub(begin))
			}
			// Three takers in parallel, with pauses of 1, 2, 4, 8, 16, 32 and then 60 seconds, less the jitter.
			if len(tries) < 3*12 || len(tries) > 3*24 || tries[3].Sub(begin) < time.Second {
				t.Errorf("%d tries in 10 minutes, the second round after %s", len(tries), tries[3].Sub(begin))
			}
			if last := tries[len(tries)-1].Sub(tries[len(tries)-4]); last > time.Minute+time.Second {
				t.Errorf("the last pause was %s", last)
			}
			c.shutdown()
		})
	}
}

func TestD4_GoneTakerIsClosedAndReplaced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		job := &fakeJob{runFor: time.Minute}
		w := newWorld(t, job)
		gone := ""
		w.fail = func(call, name string) error {
			if call == "Acquire" && (gone == "" || gone == name) {
				gone = name // Its registration is still there.
				return ErrTakerGone
			}
			return nil
		}
		w.run(t, testConfig(), time.Hour)
		if job.ran != 1 || job.owner == gone || !slices.Contains(w.effects, "Close "+gone) {
			t.Errorf("the job ran %d times, calls %v", job.ran, w.effects)
		}
	})
}

func TestJ1_J4_FailedCallsAreRetried(t *testing.T) {
	for _, call := range []string{"List", "Taker", "SaveTaker", "Register", "Acquire", "SaveJob", "Start", "WaitCancel",
		"Cancel", "Delete", "DeleteJob", "Close", "DeleteTaker"} {
		for _, failure := range []error{ErrRefused, errLost} {
			t.Run(call+" "+failure.Error(), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					job := &fakeJob{runFor: time.Hour, cancelRunning: time.Minute}
					w := newWorld(t, job)
					w.failFirst(call, 4, failure)
					w.run(t, testConfig(), 3*time.Hour)
					if job.ran != 1 || job.result != "canceled" || len(job.reports) != 0 {
						t.Errorf("ran %d times, result %s, reports %q", job.ran, job.result, job.reports)
					}
				})
			})
		}
	}
}

func TestJ5_Renewal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		job := &fakeJob{startAfter: 210 * time.Second, runFor: time.Hour}
		w := newWorld(t, job)
		var tries []time.Duration
		w.fail = func(call, _ string) error {
			if call == "Renew" {
				if tries = append(tries, time.Since(job.acquired)); len(tries) == 2 {
					return errFake
				}
			}
			return nil
		}
		w.run(t, testConfig(), 2*time.Hour)
		want := []time.Duration{60 * time.Second, 120 * time.Second, 130 * time.Second, 190 * time.Second}
		if !slices.Equal(tries, want) {
			t.Errorf("renewed at %v, want %v", tries, want)
		}
	})
}

func TestJ5_JobIsOverBeforeItsPodStarted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		job := &fakeJob{startAfter: time.Hour}
		w := newWorld(t, job)
		time.AfterFunc(90*time.Second, func() { w.do(func() { w.end(job, "canceled") }) })
		var deleted time.Duration
		w.fail = func(call, _ string) error {
			switch call {
			case "Complete":
				t.Error("a job that was over was reported")
			case "Delete":
				deleted = time.Since(job.acquired)
			}
			return nil
		}
		c := w.run(t, testConfig(), 2*time.Hour)
		if job.ran != 0 || deleted != 2*time.Minute {
			t.Errorf("ran %d times, pod deleted after %s", job.ran, deleted)
		}
		c.expect(t, map[string]float64{
			"brigada_jobs_completed_total{job=job-1,repository=o/r,result=unknown,workflow=ci.yml}": 1})
	})
}

func TestJ6_PodDoesNotStart(t *testing.T) {
	for _, test := range []struct {
		job  fakeJob
		fail string
		at   time.Duration
		text string
	}{
		{fakeJob{startAfter: -1}, "", 10 * time.Minute,
			"The job's pod did not start within 10m0s: 0/3 nodes are available"},
		{fakeJob{startAfter: -1, expires: 5 * time.Minute}, "", 3 * time.Minute,
			"The job's pod did not start within 3m0s: 0/3 nodes are available"},
		{fakeJob{}, "Start", 10 * time.Minute, "The job's pod did not start within 10m0s: it could not be created"},
		{fakeJob{}, "SaveJob", 10 * time.Minute, "The job's pod did not start within 10m0s: it could not be created"},
	} {
		synctest.Test(t, func(t *testing.T) {
			job := test.job
			w := newWorld(t, &job)
			w.failFirst(test.fail, -1, ErrRefused)
			c := w.run(t, testConfig(), time.Hour)
			at := job.overAt.Sub(job.acquired)
			if job.ran != 0 || at != test.at || !slices.Equal(job.reports, []string{test.text}) {
				t.Errorf("%s: ran %d times, reports %q after %s", test.fail, job.ran, job.reports, at)
			}
			c.expect(t, map[string]float64{
				"brigada_job_infrastructure_failures_total{reason=start_timeout,repository=o/r}": 1})
		})
	}
}

func TestE1_E2_E3_Ends(t *testing.T) {
	const cancel = 10 * time.Second
	for _, test := range []struct {
		job     fakeJob
		result  string // in the metrics
		failure string
		reports []string
	}{
		{fakeJob{exit: 100}, "succeeded", "", nil},
		{fakeJob{exit: 101}, "succeeded", "", nil},
		{fakeJob{exit: 102, oom: true, reason: "a step was killed"}, "failed", "", nil},
		{fakeJob{exit: 103}, "canceled", "", nil},
		{fakeJob{exit: 104}, "skipped", "", nil},
		{fakeJob{exit: 105}, "abandoned", "", nil},
		{fakeJob{exit: 1, reason: "Evicted: disk pressure"}, "failed", "ended", []string{"Evicted: disk pressure"}},
		{fakeJob{exit: 1, reason: "Error: no Worker", agentReason: "no Worker"}, "failed", "agent",
			[]string{"Error: no Worker"}},
		{fakeJob{exit: 1, agentReason: "no Worker"}, "failed", "agent", []string{"brigada's agent failed: no Worker"}},
		{fakeJob{exit: 137, oom: true}, "failed", "oom", []string{"The job ran out of memory. Its limit is 2048 MiB."}},
		{fakeJob{exit: 9}, "failed", "ended", []string{"The job's pod ended without a result, exit code 9."}},
		{fakeJob{exit: 137, vanishes: true}, "failed", "deleted", []string{"the job's pod was deleted"}},
		{fakeJob{exit: 100, vanishes: true}, "unknown", "", nil},
		{fakeJob{exit: 137, swept: true, oom: true, reason: "out of memory"}, "failed", "oom", []string{"out of memory"}},
		{fakeJob{exit: 100, swept: true}, "succeeded", "", nil},
		{fakeJob{exit: 137, runFor: cancel + time.Second, cancelRunning: cancel, ignoresCancel: true}, "canceled", "",
			[]string{""}},
	} {
		synctest.Test(t, func(t *testing.T) {
			job := test.job
			job.runFor = max(job.runFor, time.Second)
			w := newWorld(t, &job)
			c := w.run(t, testConfig(), time.Hour)
			if !slices.Equal(job.reports, test.reports) {
				t.Errorf("%+v: reports %q, want %q", test.job, job.reports, test.reports)
			}
			if late := job.overAt.Sub(job.podEnded); late > 30*time.Second {
				t.Errorf("E5: reported %s after the pod's end", late)
			}
			got := map[string]float64{}
			for name, v := range c.samples(t) {
				if strings.HasPrefix(name, "brigada_jobs_completed") || strings.HasPrefix(name, "brigada_job_infra") {
					got[name] = v
				}
			}
			want := map[string]float64{
				"brigada_jobs_completed_total{job=job-1,repository=o/r,result=" + test.result + ",workflow=ci.yml}": 1}
			if test.failure != "" {
				want["brigada_job_infrastructure_failures_total{reason="+test.failure+",repository=o/r}"] = 1
			}
			if !maps.Equal(got, want) {
				t.Errorf("metrics %v, want %v", got, want)
			}
		})
	}
}

func TestE2_LostNode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		job := &fakeJob{runFor: time.Minute, exit: 137, reason: "the node is lost", nodeLost: true}
		w := newWorld(t, job)
		c := w.start(t, testConfig(), immortal)
		w.pass(2 * time.Minute)
		if !slices.Equal(job.reports, []string{"the node is lost"}) || len(w.usages) != 0 {
			t.Errorf("reports %q, usages %v", job.reports, w.usages)
		}
		if _, left := w.takers[job.owner]; left || len(w.records) != 0 || w.count("Delete") != 1 {
			t.Errorf("clean-up did not end: %v", w.effects)
		}
		for name := range c.samples(t) {
			if strings.HasPrefix(name, "brigada_job_duration_seconds") {
				t.Error("a duration without an end")
			}
		}
		c.shutdown()
	})
}

// TestE4_CompleteFails also restarts the controller between every two steps of the clean-up: the forge would hand the
// job out again, so a second run would show.
func TestE4_CompleteFails(t *testing.T) {
	for _, dieAt := range []string{"", "Close 1", "DeleteTaker 1", "DeleteJob 1"} {
		synctest.Test(t, func(t *testing.T) {
			job := &fakeJob{runFor: time.Second, exit: 1}
			w := newWorld(t, job)
			var tries []time.Time
			w.fail = func(call, _ string) error {
				if call == "Complete" {
					tries = append(tries, time.Now())
					return errFake
				}
				return nil
			}
			first := w.start(t, testConfig(), func(call string, after bool) bool { return call == dieAt && after })
			w.pass(8 * time.Minute)
			if last := tries[len(tries)-1].Sub(job.podEnded); last < 4*time.Minute || last > 5*time.Minute {
				t.Errorf("the last try was after %s", last)
			}
			first.shutdown()
			w.run(t, testConfig(), time.Hour)
			if job.ran != 1 {
				t.Errorf("killed at %q, the job ran %d times", dieAt, job.ran)
			}
		})
	}
}

func TestS5_MeterDoesNotDelayTheReport(t *testing.T) {
	for meterAfter, want := range map[time.Duration]string{10 * time.Second: "usage", time.Minute: ""} {
		synctest.Test(t, func(t *testing.T) {
			job := &fakeJob{runFor: time.Minute, exit: 137, oom: true, meterAfter: meterAfter}
			w := newWorld(t, job)
			w.run(t, testConfig(), time.Hour)
			if late := job.overAt.Sub(job.podEnded); late > time.Second {
				t.Errorf("reported %s after the end", late)
			}
			size := Size{CPU: 1, MemoryRequest: 2 << 30, MemoryLimit: 2 << 30, Reason: "default"}
			u := Usage{EndedAt: job.podEnded, Size: size, MemoryLimit: 2 << 30, OOMKilled: true, Meter: want}
			if !slices.Equal(w.usages, []Usage{u}) {
				t.Errorf("usage %+v, want %+v", w.usages, u)
			}
		})
	}
}

func TestE6_CancelOfARunningJob(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		job := &fakeJob{runFor: time.Hour, cancelRunning: time.Minute, ignoresCancel: true}
		w := newWorld(t, job)
		w.run(t, testConfig(), 2*time.Hour)
		if !slices.Equal(job.cancelTimeouts, []time.Duration{5 * time.Minute}) {
			t.Errorf("the agent got the timeouts %v", job.cancelTimeouts)
		}
		// Started at once, cancelled after a minute, then 5 minutes and 30 seconds.
		if at := job.podEnded.Sub(job.acquired); at != 6*time.Minute+30*time.Second {
			t.Errorf("the pod was deleted after %s", at)
		}
	})
}

func TestE6_CancelIsSavedBeforeThePodIsDeleted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		job := &fakeJob{startAfter: time.Hour, cancelWaiting: 90 * time.Second}
		w := newWorld(t, job)
		w.fail = func(call, _ string) error {
			if call == "SaveJob" && job.canceled && time.Since(job.acquired) < 2*time.Minute {
				return errFake
			}
			if call == "Delete" && w.records[job.owner].Canceled.IsZero() {
				t.Error("a restarted controller would not know of the cancel")
			}
			return nil
		}
		w.run(t, testConfig(), 2*time.Hour)
		if job.ran != 0 || job.result != "canceled" {
			t.Errorf("the job ran %d times, result %s", job.ran, job.result)
		}
	})
}

func TestE7_CleanUpOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		job := &fakeJob{runFor: time.Minute}
		w := newWorld(t, job)
		w.run(t, testConfig(), time.Hour)
		var order []string
		for _, e := range w.effects[slices.Index(w.effects, "Record "):] {
			if call, name, _ := strings.Cut(e, " "); name == job.owner || name == "" {
				order = append(order, call)
			}
		}
		if want := []string{"Record", "Delete", "DeleteJob", "Close", "DeleteTaker"}; !slices.Equal(order, want) {
			t.Errorf("got %v, want %v", order, want)
		}
	})
}

func TestR2_ShutdownTouchesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, &fakeJob{runFor: time.Hour}, &fakeJob{startAfter: time.Hour}, &fakeJob{withdrawn: true})
		c := w.start(t, testConfig(), immortal)
		w.pass(30 * time.Second)
		before := slices.Clone(w.effects)
		begin := time.Now()
		c.shutdown()
		if took := time.Since(begin); c.err != nil || took > 10*time.Second {
			t.Errorf("Run returned %v after %s", c.err, took)
		}
		if !slices.Equal(before, w.effects) || len(w.takers) != 3 || len(w.records) != 2 || len(w.pods) != 2 {
			t.Errorf("the shutdown did %v", w.effects[len(before):])
		}
	})
}

func TestR2_StuckPartDoesNotDelayTheShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t)
		c := w.start(t, testConfig(), immortal)
		w.pass(soon)
		c.wg.Go(func() { time.Sleep(time.Hour) })
		begin := time.Now()
		c.shutdown()
		if took := time.Since(begin); c.err == nil || took > 10*time.Second {
			t.Errorf("Run returned %v after %s", c.err, took)
		}
		w.pass(time.Hour)
	})
}

func TestR5_OrphansAreDeleted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		job := &fakeJob{runFor: 30 * time.Minute}
		w := newWorld(t, job)
		first := w.start(t, testConfig(), immortal)
		w.pass(time.Minute)
		first.shutdown()
		w.do(func() {
			w.records["orphan-1"] = JobRecord{Job: Job{Name: "orphan-1"}, Started: true}
			w.pods["orphan-2"] = &fakePod{job: &fakeJob{startAfter: -1}, deleted: make(chan struct{})}
			go w.live("orphan-2", w.pods["orphan-2"])
		})
		second := w.start(t, testConfig(), immortal)
		w.pass(soon)
		if len(w.records) != 1 || len(w.pods) != 1 || w.pods[job.owner] == nil {
			t.Errorf("job records %v, pods %v", w.records, w.pods)
		}
		w.pass(time.Hour)
		second.shutdown()
		w.check(t)
	})
}

// What a watch sent before an outage of the API server says nothing about the time after it (J4, J6). The watch itself
// takes longer to come back than other calls.
func TestFresh_HealthyJobSurvivesAnOutage(t *testing.T) {
	for name, test := range map[string]struct {
		startAfter        time.Duration
		begin, back, hear time.Duration // after the pod's creation
		first             []Status
		fail              string // this call only, instead of all
	}{
		"right after the pod's creation": {0, 0, 30 * time.Second, 2 * time.Minute, []Status{unseen}, ""},
		"longer than podStartTimeout":    {10 * time.Second, 5 * time.Second, 11 * time.Minute, 13 * time.Minute, nil, ""},
		"when the pod is to be deleted": {630 * time.Second, 5 * time.Second, 11 * time.Minute, 13 * time.Minute, nil,
			"Delete"},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				job := &fakeJob{startAfter: test.startAfter, runFor: time.Hour}
				w := newWorld(t, job)
				w.stale = test.first
				broken := false
				w.fail = func(call, _ string) error {
					if call == "Start" {
						breakDown := func() { broken, w.away, w.deaf = true, test.fail == "", true }
						if test.begin == 0 {
							breakDown() // Start itself still succeeds.
						} else {
							time.AfterFunc(test.begin, func() { w.do(breakDown) })
						}
						time.AfterFunc(test.back, func() { w.do(func() { broken, w.away = false, false }) })
						time.AfterFunc(test.hear, func() { w.do(func() { w.deaf = false }) })
					}
					if broken && call == test.fail {
						return errFake
					}
					return nil
				}
				w.run(t, testConfig(), 3*time.Hour)
				if job.ran != 1 || job.result != "succeeded" {
					t.Errorf("ran %d times, result %s, reports %q", job.ran, job.result, job.reports)
				}
			})
		})
	}
}

func TestFresh_CancelOfAJobThatStartedUnseen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		job := &fakeJob{startAfter: 10 * time.Second, runFor: time.Hour, cancelWaiting: 20 * time.Second}
		w := newWorld(t, job)
		time.AfterFunc(5*time.Second, func() { w.do(func() { w.deaf = true }) })
		w.run(t, testConfig(), 2*time.Hour)
		if job.result != "canceled" || len(job.cancelTimeouts) != 1 || len(job.reports) != 0 {
			t.Errorf("result %s, reports %q, the agent got %v", job.result, job.reports, job.cancelTimeouts)
		}
	})
}

func TestJ4_RestartWhileThePodIsRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		job := &fakeJob{runFor: time.Minute}
		w := newWorld(t, job)
		begin := time.Now()
		w.fail = func(call, _ string) error {
			if call == "Start" && time.Since(begin) < 3*time.Minute {
				return ErrRefused
			}
			return nil
		}
		first := w.start(t, testConfig(), immortal)
		w.pass(time.Minute)
		first.shutdown()
		w.run(t, testConfig(), time.Hour)
		if job.ran != 1 || job.result != "succeeded" {
			t.Errorf("ran %d times, result %s, reports %q", job.ran, job.result, job.reports)
		}
	})
}

func TestJ4_ShutdownBetweenMarkAndPod(t *testing.T) {
	for _, answer := range []time.Duration{0, time.Hour} {
		synctest.Test(t, func(t *testing.T) {
			job := &fakeJob{runFor: time.Minute}
			w := newWorld(t)
			w.slow = map[string]time.Duration{"Start": answer}
			first := w.start(t, testConfig(), immortal)
			w.pass(soon)
			w.fail = func(call, name string) error {
				if call == "SaveJob" && w.records[name].Name != "" {
					first.stop()
				}
				return nil
			}
			begin := time.Now()
			w.add(job)
			<-first.done
			if took := time.Since(begin); first.err != nil || took > 10*time.Second {
				t.Errorf("Run returned %v after %s", first.err, took)
			}
			w.slow = nil
			w.run(t, testConfig(), time.Hour)
			if job.ran != 1 || job.result != "succeeded" {
				t.Errorf("ran %d times, result %s, reports %q", job.ran, job.result, job.reports)
			}
		})
	}
}

func TestR3_PodGoneBeforeStartAnswered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		job := &fakeJob{runFor: 5 * time.Second, exit: 137, vanishes: true}
		w := newWorld(t, job)
		w.slow = map[string]time.Duration{"Start": 30 * time.Second}
		w.failFirst("Start", 1, errLost)
		w.run(t, testConfig(), time.Hour)
		if job.ran != 1 || !slices.Equal(job.reports, []string{unseen.Reason}) {
			t.Errorf("ran %d times, reports %q", job.ran, job.reports)
		}
	})
}

// TestE2_CauseSurvivesARestart: the first controller either cannot report the failure, or cannot clean up after it has.
func TestE2_CauseSurvivesARestart(t *testing.T) {
	for _, stuck := range []string{"Complete", "DeleteJob"} {
		for _, job := range []*fakeJob{{startAfter: -1}, {runFor: time.Minute, exit: 137, vanishes: true}} {
			synctest.Test(t, func(t *testing.T) {
				w := newWorld(t, job)
				w.failFirst(stuck, -1, errFake)
				first := w.start(t, testConfig(), immortal)
				for first.seen[stuck] == 0 {
					w.pass(time.Second)
				}
				first.shutdown()
				w.failFirst("", 0, nil)
				second := w.run(t, testConfig(), time.Hour)
				want, failure := "The job's pod did not start within 10m0s: 0/3 nodes are available", "start_timeout"
				if job.vanishes {
					want, failure = "the job's pod was deleted", "deleted"
				}
				if !slices.Equal(job.reports, []string{want}) {
					t.Errorf("%s: reports %q, want %q", stuck, job.reports, want)
				}
				second.expect(t, map[string]float64{
					"brigada_job_infrastructure_failures_total{reason=" + failure + ",repository=o/r}": 1})
			})
		}
	}
}

// TestE2_SavedCauseIsDroppedOnceThePodStarts: the pod could not be deleted in time, so the job ran after all.
func TestE2_SavedCauseIsDroppedOnceThePodStarts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		job := &fakeJob{startAfter: 630 * time.Second, runFor: time.Hour, exit: 137, vanishes: true}
		w := newWorld(t, job)
		w.failFirst("Delete", -1, errFake)
		first := w.start(t, testConfig(), immortal)
		w.pass(11 * time.Minute)
		w.failFirst("", 0, nil)
		w.pass(time.Minute)
		first.shutdown()
		w.pass(time.Hour)
		second := w.run(t, testConfig(), time.Hour)
		if want := unseen.Reason; job.ran != 1 || !slices.Equal(job.reports, []string{want}) {
			t.Errorf("ran %d times, reports %q, want %q", job.ran, job.reports, want)
		}
		second.expect(t, map[string]float64{
			"brigada_job_infrastructure_failures_total{reason=deleted,repository=o/r}": 1})
	})
}

// TestMetrics_RestartDuringTheMeterWait: the job is over for the forge, which cannot say how it ended.
func TestMetrics_RestartDuringTheMeterWait(t *testing.T) {
	for result, test := range map[string]struct {
		job      fakeJob
		failures float64
		saves    int
	}{
		"succeeded": {fakeJob{}, 0, 2},
		"failed":    {fakeJob{exit: 137}, 1, 3},
		"canceled":  {fakeJob{exit: 137, cancelRunning: 30 * time.Second, ignoresCancel: true}, 0, 3},
	} {
		synctest.Test(t, func(t *testing.T) {
			job := &test.job
			job.runFor, job.meterAfter = time.Minute, 10*time.Second
			w := newWorld(t, job)
			first := w.start(t, testConfig(), immortal)
			w.pass(65 * time.Second)
			first.shutdown()
			second := w.run(t, testConfig(), time.Hour)
			for name, want := range map[string]float64{"brigada_jobs_completed_total": 1, "brigada_job_duration_seconds": 1,
				"brigada_job_infrastructure_failures_total": test.failures} {
				if n := total(t, name, first, second); n != want {
					t.Errorf("%s: %s: counted %v times, want %v", result, name, n, want)
				}
			}
			second.expect(t, map[string]float64{
				"brigada_jobs_completed_total{job=job-1,repository=o/r,result=" + result + ",workflow=ci.yml}": 1})
			if n := w.count("SaveJob"); n != test.saves {
				t.Errorf("%s: the job was saved %d times, want %d", result, n, test.saves)
			}
		})
	}
}

// total adds up a counter, or a histogram's observations, over all its labels and some controllers.
func total(t *testing.T, name string, controllers ...*controller) float64 {
	t.Helper()
	sum := 0.0
	for _, c := range controllers {
		for sample, v := range c.samples(t) {
			if strings.HasPrefix(sample, name+"{") && !strings.HasSuffix(sample, " sum") {
				sum += v
			}
		}
	}
	return sum
}

func TestD5_BusyTakerWhoseJobIsSkippedClosesLater(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, &fakeJob{withdrawn: true})
		w.failFirst("Close", 1, ErrTakerBusy) // The job is over before the taker acquires it.
		w.run(t, testConfig(), 12*time.Minute)
	})
}

func TestUnconfiguredRepositoryKeepsATakerWithAJob(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		job := &fakeJob{repository: "o/old", runFor: time.Minute}
		w := newWorld(t, job)
		cfg := testConfig()
		cfg.Repositories = []string{"o/old"}
		<-w.start(t, cfg, func(call string, after bool) bool { return call == "Acquire 1" && after }).done
		c := w.run(t, testConfig(), time.Hour)
		if job.ran != 1 || job.result != "succeeded" || c.seen["Close"] > 2 {
			t.Errorf("ran %d times, result %s, %d calls to close", job.ran, job.result, c.seen["Close"])
		}
	})
}

func TestRepositoryNoLongerConfigured(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := &fakeJob{repository: "o/old", runFor: 10 * time.Minute}
		w := newWorld(t, running, &fakeJob{repository: "o/old", withdrawn: true})
		cfg := testConfig()
		cfg.Repositories = []string{"o/old"}
		first := w.start(t, cfg, immortal)
		w.pass(30 * time.Second)
		first.shutdown()
		if len(w.takers) != 2 {
			t.Fatalf("%d takers", len(w.takers))
		}
		second := w.start(t, testConfig(), immortal)
		w.pass(soon)
		if len(w.takers) != 1 {
			t.Errorf("%d takers, want only the one with the job", len(w.takers))
		}
		w.pass(20 * time.Minute)
		second.shutdown()
		w.check(t)
		if running.ran != 1 || running.result != "succeeded" {
			t.Errorf("the job ran %d times, result %s", running.ran, running.result)
		}
	})
}

func TestUnreadableTakerState(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := &fakeJob{runFor: 10 * time.Minute, exit: 1}
		w := newWorld(t, running, &fakeJob{withdrawn: true})
		first := w.start(t, testConfig(), immortal)
		w.pass(30 * time.Second)
		first.shutdown()
		for name, r := range w.takers {
			r.State = []byte("?")
			w.takers[name] = r
		}
		w.run(t, testConfig(), time.Hour)
		if running.ran != 1 || len(running.reports) != 1 {
			t.Errorf("the job ran %d times, reports %q", running.ran, running.reports)
		}
	})
}

func TestMetricsOfOneJob(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		job := &fakeJob{startAfter: 20 * time.Second, runFor: 5 * time.Minute}
		w := newWorld(t, job)
		cfg := testConfig()
		cfg.RunnerVersion = "2.0.1"
		c := w.start(t, cfg, immortal)
		w.pass(10 * time.Second)
		info := fmt.Sprintf("brigada_job_info{job=job-1,pod=%s,repository=o/r,run_id=7,workflow=ci.yml}", job.owner)
		c.expect(t, map[string]float64{info: 1, "brigada_jobs{phase=waiting,repository=o/r}": 1})
		w.pass(time.Hour)
		c.shutdown()
		w.check(t)
		c.expect(t, map[string]float64{
			"brigada_job_start_duration_seconds{repository=o/r} count":                                1,
			"brigada_job_start_duration_seconds{repository=o/r} sum":                                  20,
			"brigada_job_duration_seconds{repository=o/r,result=succeeded,workflow=ci.yml} count":     1,
			"brigada_job_duration_seconds{repository=o/r,result=succeeded,workflow=ci.yml} sum":       300,
			"brigada_jobs_completed_total{job=job-1,repository=o/r,result=succeeded,workflow=ci.yml}": 1,
			"brigada_runner_version_mismatch{}":                                                       1,
			"brigada_takers{repository=o/r,state=busy}":                                               0,
		})
		if _, ok := c.samples(t)[info]; ok {
			t.Error("brigada_job_info outlived the job")
		}
	})
}
