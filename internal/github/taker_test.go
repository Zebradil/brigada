package github

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/zebradil/brigada/internal/core"
	"github.com/zebradil/brigada/internal/runservice"
)

// take calls Take again after a failure, as core does.
func (f *fake) take(taker core.Taker) (*core.Job, error) {
	ctx, cancel := context.WithTimeout(f.t.Context(), 24*time.Hour)
	defer cancel()
	for {
		job, err := taker.Take(ctx, f.save)
		if err == nil || errors.Is(err, core.ErrTakerGone) || ctx.Err() != nil {
			return job, err
		}
		time.Sleep(time.Second)
	}
}

func (f *fake) mustTake(taker core.Taker) *core.Job {
	f.t.Helper()
	job, err := f.take(taker)
	if err != nil {
		f.t.Fatal(err)
	}
	f.checkJob(job)
	return job
}

func (f *fake) checkJob(job *core.Job) {
	f.t.Helper()
	key := core.Key{Repository: "octo/demo", Workflow: "octo/demo/.github/workflows/ci.yaml", Job: "build (a)"}
	if job.Name != name || job.Key != key || job.RunID != "42" || !job.Expires.Equal(jobExpires) || len(job.Files) != 2 ||
		string(job.Files[runservice.MessageFile]) != jobMessage || string(job.Files[runservice.RunnerFile]) != runnerFile {
		f.t.Errorf("unexpected job %+v", job)
	}
	if f.runners[name] == nil || f.acquiredBy != f.runners[name].id {
		f.t.Error("job not acquired by the registered runner")
	}
}

func TestT1_TakesOneJob(t *testing.T) {
	for _, pss := range []bool{false, true} {
		play(t, func(t *testing.T, f *fake) {
			f.pss = pss
			time.AfterFunc(3*idlePoll+time.Second, f.offer)
			f.mustTake(f.taker())
			want := []string{"app login", "registration token", "admin token", "find scale set", "create scale set",
				"register", "login", "open session", "poll", "poll", "poll", "poll", "acknowledge", "acquirejob"}
			if !slices.Equal(f.ops, want) {
				t.Errorf("got %q", f.ops)
			}
			if len(f.failed) != 0 {
				t.Errorf("failures: %v", f.failed)
			}
		})
	}
}

// The controller stops after every request and every save, with the answer lost, and starts again.
func TestR3_StopAfterEveryStep(t *testing.T) {
	for _, restart := range []bool{true, false} {
		for stopAt, done := 1, false; !done; stopAt++ {
			play(t, func(t *testing.T, f *fake) {
				f.offer()
				ctx, stop := context.WithCancel(t.Context())
				steps, stopped := 0, ""
				f.step = func(op string) bool {
					if steps++; steps == stopAt {
						stopped = op
						stop()
						return true
					}
					return false
				}
				taker := f.taker()
				job, err := taker.Take(ctx, f.save)
				if stopped == "" {
					done = true
					if stopAt < 12 {
						t.Errorf("only %d steps", stopAt)
					}
					return
				}
				if job != nil || !errors.Is(err, context.Canceled) {
					t.Fatalf("stopped after %s: %v, %v", stopped, job, err)
				}
				if restart {
					taker = f.taker()
				}
				f.mustTake(taker)
				if f.duplicates != 0 || len(f.runners) != 1 {
					t.Errorf("stopped after %s: %d duplicates, runners %v", stopped, f.duplicates, f.runners)
				}
				// R1: a third controller finds the job on the taker and still hears the cancel.
				f.cancel(jobID, "00:07:00")
				if d, err := f.taker().WaitCancel(t.Context(), f.save); d != 7*time.Minute || err != nil {
					t.Errorf("stopped after %s: cancel %v, %v", stopped, d, err)
				}
			})
		}
	}
}

func TestT2_FailedSave(t *testing.T) {
	play(t, func(t *testing.T, f *fake) {
		f.offer()
		f.saveErr = repeat(3, errKube)
		f.mustTake(f.taker()) // the fake checks the order
		if d := time.Since(f.at[0]); d > time.Second {
			t.Errorf("first request came before the name was saved, %v ago", d)
		}
	})
	play(t, func(t *testing.T, f *fake) {
		f.saveErr = repeat(1000, errKube)
		ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
		defer cancel()
		if _, err := f.taker().Take(ctx, f.save); !errors.Is(err, context.DeadlineExceeded) || len(f.ops) != 0 {
			t.Errorf("%v, requests %q", err, f.ops)
		}
	})
}

func TestT4_Token(t *testing.T) {
	play(t, func(t *testing.T, f *fake) {
		start := time.Now()
		time.AfterFunc(4*time.Hour, f.offer)
		f.mustTake(f.taker()) // the fake checks the token's age
		if n, most := f.count("login"), int(time.Since(start)/(tokenLife-5*time.Minute-idlePoll))+1; n < 5 || n > most {
			t.Errorf("%d logins in 4 hours", n)
		}
	})
	play(t, func(t *testing.T, f *fake) {
		f.send("ForceTokenRefresh", "")
		time.AfterFunc(time.Minute, f.offer)
		f.mustTake(f.taker())
		if n := f.count("login"); n != 2 {
			t.Errorf("%d logins with a forced refresh", n)
		}
	})
	play(t, func(t *testing.T, f *fake) {
		f.offer()
		f.script["poll"] = []answer{{code: 401}}
		f.script["acquirejob"] = []answer{{code: 401}}
		start := time.Now()
		f.mustTake(f.taker())
		if n := f.count("login"); n != 3 || time.Since(start) != 0 || len(f.failed) != 0 {
			t.Errorf("%d logins after two 401, %v later, failures %v", n, time.Since(start), f.failed)
		}
	})
}

func TestT6_Acknowledge(t *testing.T) {
	play(t, func(t *testing.T, f *fake) {
		f.offer()
		f.script["acknowledge"] = []answer{{}}
		f.mustTake(f.taker())
		if got := f.times("acquirejob")[0] - f.times("acknowledge")[0]; got != 5*time.Second {
			t.Errorf("a silent acknowledgement took %v", got)
		}
	})
	play(t, func(t *testing.T, f *fake) {
		f.offer()
		f.script["acknowledge"] = []answer{broken(404, ackJobNotFound), broken(500, "")}
		f.mustTake(f.taker())
		if f.count("acknowledge") != 2 || f.count("acquirejob") != 1 || f.count("poll") != 2 {
			t.Errorf("got %q", f.ops)
		}
	})
}

func gaps(at []time.Duration) (out []time.Duration) {
	for i := range len(at) - 1 {
		out = append(out, at[i+1]-at[i])
	}
	return out
}

func TestT7_Skip(t *testing.T) {
	play(t, func(t *testing.T, f *fake) {
		f.offer()
		for _, code := range []int{404, 409, 422, 404, 409, 422, 404, 409} {
			f.script["acquirejob"] = append(f.script["acquirejob"], refusal(code))
		}
		f.mustTake(f.taker())
		s := time.Second
		want := []time.Duration{s, 2 * s, 4 * s, 8 * s, 16 * s, 32 * s, 60 * s, 60 * s}
		if got := gaps(f.times("acquirejob")); !slices.Equal(got, want) {
			t.Errorf("delays %v", got)
		}
	})
	play(t, func(t *testing.T, f *fake) { // the delay starts again after an idle poll
		f.offer()
		time.AfterFunc(5*time.Second, func() { f.change(func() { f.job = "" }) })
		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Second)
		defer cancel()
		time.AfterFunc(150*time.Second, f.offer)
		f.script["acquirejob"] = repeat(9, refusal(404))
		if _, err := f.taker().Take(ctx, f.save); !errors.Is(err, context.DeadlineExceeded) {
			t.Error(err)
		}
		got := gaps(f.times("acquirejob"))
		i := slices.IndexFunc(got, func(d time.Duration) bool { return d > time.Minute })
		if i < 0 || got[i+1] != time.Second {
			t.Errorf("delays %v", got)
		}
		if f.state().Job != nil {
			t.Error("a skipped job stays in the state")
		}
	})
}

// Answers that do not come from the run service say nothing about the job, which may be ours already.
func TestT7_OtherFailures(t *testing.T) {
	gateway := []answer{
		{code: 404, body: "<html>"}, {code: 409}, {code: 422, body: "{}"}, {code: 500}, {code: 200, body: "{}"},
	}
	play(t, func(t *testing.T, f *fake) { // acquired, crash, restart, gateway errors, success
		f.offer()
		f.mustTake(f.taker())
		polls := f.count("poll")
		f.change(func() { f.script["acquirejob"] = gateway })
		f.mustTake(f.taker())
		if n := f.count("acquirejob"); n != len(gateway)+2 || f.count("poll") != polls {
			t.Errorf("got %q", f.ops)
		}
	})
	for _, a := range []answer{{code: 404}, {code: 503, retryAfter: "86400"}} {
		play(t, func(t *testing.T, f *fake) { // skipped after exactly 10 minutes
			f.offer()
			f.script["acquirejob"] = repeat(1000, a)
			time.AfterFunc(10*time.Minute+500*time.Millisecond, func() {
				f.change(func() { delete(f.script, "acquirejob") })
			})
			f.mustTake(f.taker())
			at := f.times("acquirejob")
			if last := len(at) - 1; at[last-1]-at[0] != 10*time.Minute || at[last]-at[last-1] != time.Second {
				t.Errorf("tried at %v", at)
			}
			if f.count("poll") != 2 {
				t.Errorf("got %q", f.ops)
			}
		})
	}
}

func TestNoHotLoop(t *testing.T) {
	for _, a := range []answer{{code: 202}, {code: 200}, {code: 200, body: "{}"}, {code: 200, body: "null"},
		{code: 200, body: `{"messageType":"RunnerJobRequest","body":""}`}} {
		play(t, func(t *testing.T, f *fake) {
			f.offer()
			f.script["poll"] = repeat(100, a)
			taker := f.taker()
			f.mustTake(taker)
			if got := gaps(f.times("poll")); !slices.Equal(got, repeat(100, time.Second)) {
				t.Errorf("%q: polled after %v", a.body, got)
			}
			f.change(func() { f.script["poll"] = repeat(100, a) })
			f.cancel(jobID, "00:07:00")
			start := time.Now()
			if _, err := taker.WaitCancel(t.Context(), f.save); err != nil || time.Since(start) != 100*time.Second {
				t.Errorf("%q: %v after %v", a.body, err, time.Since(start))
			}
		})
	}
}

func TestT8_Session(t *testing.T) {
	play(t, func(t *testing.T, f *fake) { // the session is lost while idle
		time.AfterFunc(time.Minute, func() { f.change(func() { f.runners[name].session = "" }) })
		time.AfterFunc(2*time.Minute, f.offer)
		f.mustTake(f.taker())
		if f.count("open session") != 2 {
			t.Errorf("got %q", f.ops)
		}
	})
	play(t, func(t *testing.T, f *fake) { // an old session ends in time
		f.offer()
		f.script["open session"] = repeat(24, answer{code: 409})
		f.mustTake(f.taker())
		if got := gaps(f.times("open session")); !slices.Equal(got, repeat(24, 10*time.Second)) {
			t.Errorf("retried after %v", got)
		}
	})
	play(t, func(t *testing.T, f *fake) { // it does not
		f.offer()
		f.script["open session"] = repeat(100, answer{code: 409})
		start := time.Now()
		_, err := f.taker().Take(t.Context(), f.save)
		if !errors.Is(err, core.ErrTakerGone) || time.Since(start) != 4*time.Minute {
			t.Errorf("%v after %v", err, time.Since(start))
		}
	})
	play(t, func(t *testing.T, f *fake) { // ctx ends while the ID is being saved
		f.offer()
		ctx, stop := context.WithCancel(t.Context())
		taker := f.taker()
		_, err := taker.Take(ctx, func(saving context.Context, b []byte) error {
			if strings.Contains(string(b), "session_id") && ctx.Err() == nil {
				stop()
				return ctx.Err()
			}
			return f.save(saving, b)
		})
		if !errors.Is(err, context.Canceled) || f.state().SessionID == "" {
			t.Errorf("%v, saved %+v", err, f.state())
		}
		f.mustTake(taker)
		if f.count("open session") != 1 {
			t.Errorf("got %q", f.ops)
		}
	})
	play(t, func(t *testing.T, f *fake) { // no hot loop when every new session is invalid
		f.script["poll"] = repeat(1000, broken(400, sessionInvalid))
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
		defer cancel()
		if _, err := f.taker().Take(ctx, f.save); !errors.Is(err, context.DeadlineExceeded) || f.count("poll") > 100 {
			t.Errorf("%v after %d polls", err, f.count("poll"))
		}
	})
}

func TestT9_Gone(t *testing.T) {
	remove := func(f *fake) { f.change(func() { delete(f.runners, name) }) }
	for _, op := range []string{"poll", "open session"} {
		play(t, func(t *testing.T, f *fake) {
			f.script[op] = []answer{broken(404, runnerNotFound)}
			if _, err := f.taker().Take(t.Context(), f.save); !errors.Is(err, core.ErrTakerGone) {
				t.Errorf("%s: %v", op, err)
			}
		})
	}
	play(t, func(t *testing.T, f *fake) { // noticed by the login
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		_, _ = f.taker().Take(ctx, f.save)
		remove(f)
		if _, err := f.taker().Take(t.Context(), f.save); !errors.Is(err, core.ErrTakerGone) || len(f.failed) != 0 {
			t.Errorf("dead registration: %v, failures %v", err, f.failed)
		}
	})
}

// The broker refuses a session without a kind; only the login knows that the registration is gone.
func TestT9_GoneWithoutKind(t *testing.T) {
	for _, code := range []int{400, 403, 404, 409} {
		play(t, func(t *testing.T, f *fake) {
			f.script["poll"] = []answer{broken(400, sessionInvalid)}
			f.script["open session"] = append([]answer{{code: 500}}, repeat(1000, answer{code: code})...)
			f.step = func(op string) bool {
				if op == "register" {
					time.AfterFunc(time.Millisecond, func() { f.change(func() { delete(f.runners, name) }) })
				}
				return false
			}
			start := time.Now()
			_, err := f.taker().Take(t.Context(), f.save)
			if !errors.Is(err, core.ErrTakerGone) || time.Since(start) > 20*time.Second {
				t.Errorf("%d: %v after %v", code, err, time.Since(start))
			}
		})
	}
}

func TestT10_VersionTooOld(t *testing.T) {
	play(t, func(t *testing.T, f *fake) {
		f.offer()
		f.script["poll"] = repeat(2, broken(403, versionTooOld))
		f.mustTake(f.taker())
		got := gaps(f.times("poll"))
		if !slices.Equal(got, repeat(2, time.Minute)) || f.tooOld != 2 || len(f.failed) != 0 {
			t.Errorf("retried after %v, counted %d, failures %v", got, f.tooOld, f.failed)
		}
		if !strings.Contains(f.logs.String(), `"level":"ERROR"`) {
			t.Error("not logged as an error")
		}
	})
}

func TestT11_Retry(t *testing.T) {
	for _, op := range []string{"register", "find scale set", "login", "open session", "poll", "acquirejob"} {
		play(t, func(t *testing.T, f *fake) {
			f.offer()
			f.script[op] = []answer{{code: 502}, {cut: true}, {code: 429, retryAfter: "20"}, {}}
			f.mustTake(f.taker())
			at := f.times(op)
			if len(at) < 5 {
				t.Fatalf("%s: calls at %v", op, at)
			}
			g := gaps(at)
			s := time.Second
			if g[0] < s || g[0] > 30*s || g[2] != 20*s || g[3] < 30*s || g[3] > 130*s {
				t.Errorf("%s: retried after %v", op, g)
			}
		})
	}
	play(t, func(t *testing.T, f *fake) { // a registration of which the answer was lost is not made twice
		f.offer()
		f.script["register"] = []answer{{code: 502, do: true}}
		f.mustTake(f.taker())
		if len(f.runners) != 1 || f.count("remove runner") != 1 {
			t.Errorf("got %q", f.ops)
		}
	})
	play(t, func(t *testing.T, f *fake) { // D8: core repeats a refused registration, but not before GitHub wants it
		f.script["register"] = []answer{{code: 403, retryAfter: "20"}}
		start := time.Now()
		_, err := f.taker().Take(t.Context(), f.save)
		if err == nil || time.Since(start) != 20*time.Second || f.count("register") != 1 || f.failures() != "[register]" {
			t.Errorf("%v after %v, got %q, failures %v", err, time.Since(start), f.ops, f.failed)
		}
	})
	for _, op := range []string{"register", "poll"} { // nobody waits for a day
		play(t, func(t *testing.T, f *fake) {
			f.offer()
			f.script[op] = []answer{{code: 429, retryAfter: "86400"}}
			f.mustTake(f.taker())
			if got := gaps(f.times(op)); got[0] != 30*time.Second {
				t.Errorf("%s: retried after %v", op, got)
			}
		})
	}
	play(t, func(t *testing.T, f *fake) { // a reply without end is an error, not a truncated message
		f.offer()
		f.script["acquirejob"] = []answer{{code: 200, body: jobMessage + strings.Repeat(" ", maxReply)}}
		f.mustTake(f.taker())
		if f.count("acquirejob") != 2 || !strings.Contains(f.logs.String(), "too long") {
			t.Errorf("got %q", f.ops)
		}
	})
	for attempt := range 100 {
		if d := backoff(attempt, nil, maxWait); d < time.Second || d > 30*time.Second {
			t.Errorf("attempt %d waits %v", attempt, d)
		}
	}
}

func TestT12_OtherMessages(t *testing.T) {
	play(t, func(t *testing.T, f *fake) {
		for _, m := range []string{"AgentRefresh", "RunnerRefresh", "RunnerRefreshConfig", "Whatever", "JobCancellation"} {
			f.send(m, "{}")
		}
		f.offer()
		f.mustTake(f.taker())
		if n := strings.Count(f.logs.String(), "message ignored"); n != 5 {
			t.Errorf("%d messages logged", n)
		}
	})
}

func TestWaitCancel(t *testing.T) {
	play(t, func(t *testing.T, f *fake) {
		f.offer()
		taker := f.taker()
		f.mustTake(taker)
		f.cancel("0b7f0d5e-0000-4000-8000-000000000002", "0.00:01:00.0000") // of a job that was skipped earlier
		time.AfterFunc(time.Hour, func() { f.cancel(strings.ToUpper(jobID), "0.00:05:30.0000") })
		start := time.Now()
		d, err := taker.WaitCancel(t.Context(), f.save)
		if d != 330*time.Second || err != nil || time.Since(start) != time.Hour {
			t.Errorf("%v, %v after %v", d, err, time.Since(start))
		}
		if f.state().JobID != jobID {
			t.Error("the job's ID is not saved")
		}
	})
	play(t, func(t *testing.T, f *fake) { // T8 and T9 while the job runs
		f.offer()
		f.mustTake(f.taker())
		time.AfterFunc(time.Minute, func() { f.change(func() { f.runners[name].session = "" }) })
		time.AfterFunc(time.Hour, func() { f.change(func() { f.over = true }) })
		start := time.Now()
		_, err := f.taker().WaitCancel(t.Context(), f.save)
		if !errors.Is(err, core.ErrTakerGone) || time.Since(start) != time.Hour || f.count("open session") != 3 {
			t.Errorf("%v after %v, %d sessions", err, time.Since(start), f.count("open session"))
		}
	})
	play(t, func(t *testing.T, f *fake) { // R2: stopping leaves the session open
		f.offer()
		f.mustTake(f.taker())
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Second)
		defer cancel()
		_, err := f.taker().WaitCancel(ctx, f.save)
		if !errors.Is(err, context.DeadlineExceeded) || f.count("close session") != 0 {
			t.Errorf("%v, got %q", err, f.ops)
		}
	})
	play(t, func(t *testing.T, f *fake) {
		if _, err := f.taker().WaitCancel(t.Context(), f.save); !errors.Is(err, core.ErrTakerGone) {
			t.Errorf("never registered: %v", err)
		}
	})
	for s, want := range map[string]time.Duration{
		"0.00:05:00.0000": 5 * time.Minute, "00:00:10": 10 * time.Second, "00:00:00": 0,
		"1.02:03:04.5": 26*time.Hour + 3*time.Minute + 4500*time.Millisecond,
		"":             5 * time.Minute, "null": 5 * time.Minute, "300": 5 * time.Minute,
		"10675199.02:48:05.4775807": 5 * time.Minute,
	} {
		if got := parseTimeSpan(s); got != want {
			t.Errorf("%q is %v, want %v", s, got, want)
		}
	}
}

func TestE4_RenewAndComplete(t *testing.T) {
	play(t, func(t *testing.T, f *fake) {
		f.offer()
		job := f.mustTake(f.taker())
		taker := f.taker()
		if err := taker.Renew(t.Context(), job); err != nil {
			t.Error(err)
		}
		f.change(func() { f.script["renewjob"] = []answer{{code: 503}, {}} })
		start := time.Now()
		for range 2 {
			if err := taker.Renew(t.Context(), job); err == nil || errors.Is(err, core.ErrJobGone) {
				t.Errorf("failed renewal: %v", err)
			}
		}
		if time.Since(start) != 30*time.Second || f.failures() != "[renewjob]" {
			t.Errorf("one attempt each took %v, failures %v", time.Since(start), f.failed)
		}
		if err := taker.Complete(t.Context(), job, core.Failed, "pod evicted"); err != nil {
			t.Error(err)
		}
		if !strings.Contains(f.conclusion, `"conclusion":"failed"`) || !strings.Contains(f.conclusion, "pod evicted") {
			t.Errorf("sent %s", f.conclusion)
		}
		if err := taker.Complete(t.Context(), job, core.Canceled, ""); !errors.Is(err, core.ErrJobGone) {
			t.Errorf("second completion: %v", err)
		}
		if err := taker.Renew(t.Context(), job); !errors.Is(err, core.ErrJobGone) {
			t.Errorf("renewal of a job that is over: %v", err)
		}
	})
}

func TestClose(t *testing.T) {
	idle := func(f *fake) core.Taker {
		taker := f.taker()
		ctx, cancel := context.WithTimeout(f.t.Context(), time.Minute)
		defer cancel()
		_, _ = taker.Take(ctx, f.save)
		return taker
	}
	play(t, func(t *testing.T, f *fake) {
		taker := idle(f)
		for range 2 { // the second time everything is gone
			if err := taker.Close(t.Context()); err != nil {
				t.Error(err)
			}
		}
		if len(f.runners) != 0 || f.count("close session") != 1 {
			t.Errorf("runners %v, got %q", f.runners, f.ops)
		}
		if err := f.taker().Close(t.Context()); err != nil {
			t.Errorf("after a restart: %v", err)
		}
	})
	play(t, func(t *testing.T, f *fake) { // the idle taker got a job just now
		taker := idle(f)
		f.change(func() { f.busy = true })
		if err := taker.Close(t.Context()); !errors.Is(err, core.ErrTakerBusy) {
			t.Error(err)
		}
		f.offer()
		f.mustTake(taker)
		if f.count("open session") != 1 || f.count("close session") != 0 {
			t.Errorf("the session was not kept: %q", f.ops)
		}
	})
	play(t, func(t *testing.T, f *fake) { // a silent broker does not keep the registration
		taker := idle(f)
		f.change(func() { f.script["close session"] = repeat(9, answer{}) })
		start := time.Now()
		if err := taker.Close(t.Context()); err != nil || len(f.runners) != 0 || time.Since(start) > 5*time.Second {
			t.Errorf("%v after %v, runners %v", err, time.Since(start), f.runners)
		}
	})
	for _, op := range []string{"registration token", "app login", "admin token", "remove runner"} {
		play(t, func(t *testing.T, f *fake) { // not the runner is missing, but the way to it
			idle(f)
			f.change(func() { f.script[op] = []answer{{code: 404, body: `{"message":"` + mark + `"}`}} })
			taker := f.taker()
			if err := taker.Close(t.Context()); err == nil || strings.Contains(err.Error(), mark) || len(f.runners) != 1 {
				t.Errorf("404 of %s: %v, runners %v", op, err, f.runners)
			}
			if err := taker.Close(t.Context()); err != nil || len(f.runners) != 0 {
				t.Errorf("second try: %v, runners %v", err, f.runners)
			}
		})
	}
	play(t, func(t *testing.T, f *fake) { // stopped before the credentials were saved
		f.saved = []byte(`{"name":"` + name + `"}`)
		f.runners[name] = &fakeRunner{id: 9}
		for range 2 {
			if err := f.taker().Close(t.Context()); err != nil || len(f.runners) != 0 {
				t.Errorf("%v, runners %v", err, f.runners)
			}
		}
	})
	play(t, func(t *testing.T, f *fake) {
		taker := idle(f)
		f.change(func() { f.script["remove runner"] = repeat(5, answer{code: 500, body: `{"message":"` + mark + `"}`}) })
		err := taker.Close(t.Context())
		if err == nil || err.Error() != "remove runner: HTTP 500" || f.failures() != "[unregister]" {
			t.Errorf("%v, failures %v", err, f.failed)
		}
	})
}

func TestT3_BadState(t *testing.T) {
	b64 := func(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }
	jit := func(files string) string { return `{"name":"x","jit":"` + b64(files) + `"}` }
	play(t, func(t *testing.T, f *fake) {
		for _, saved := range []string{
			"", mark, `{"name":"x","jit":"` + mark + `"}`, jit("null"), jit("{}"), jit(`{".runner":"` + mark + `"}`),
			jit(fmt.Sprintf(`{".runner":%q,".credentials":%q,".credentials_rsaparams":%q}`, b64(runnerFile),
				b64(`{"data":{"clientId":"1","authorizationUrl":"http://login.test/token"}}`), b64("{}"))),
		} {
			_, err := f.forge().Taker(repository, name, []byte(saved))
			if err == nil || strings.Contains(err.Error(), mark) {
				t.Errorf("%s: %v", saved, err)
			}
		}
	})
	_, err := New(Config{AppID: "1", InstallationID: 2, PrivateKey: mark})
	if err == nil || strings.Contains(err.Error(), mark) {
		t.Errorf("bad key: %v", err)
	}
}
