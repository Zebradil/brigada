package github

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/actions/scaleset"
)

// watch runs WatchDemand until the test or stop ends it, and collects what it reports.
func (f *fake) watch() (seen *[]int, stop func()) {
	ctx, cancel := context.WithCancel(f.t.Context())
	done := make(chan struct{})
	seen = new([]int)
	g := f.forge()
	go func() {
		defer close(done)
		g.WatchDemand(ctx, repository, 7, func(demand int) { *seen = append(*seen, demand) })
	}()
	return seen, func() { cancel(); <-done }
}

func (f *fake) demand(n int, jobs string) {
	f.change(func() {
		f.assigned = n
		f.queue = append(f.queue, fmt.Sprintf(`{"messageId":%s,"messageType":"RunnerScaleSetJobMessages","body":%q,
			"statistics":{"totalAssignedJobs":%d}}`, f.id(), jobs, n))
	})
}

func TestD2_WatchDemand(t *testing.T) {
	play(t, func(t *testing.T, f *fake) {
		f.assigned = 2
		seen, stop := f.watch()
		synctest.Sleep(3 * time.Hour)
		f.demand(3, "")
		f.demand(3, "")
		f.demand(1, "")
		synctest.Wait()
		stop()
		if !slices.Equal(*seen, []int{2, 3, 1}) {
			t.Errorf("reported %v", *seen)
		}
		if f.capacity != "7" { // D6
			t.Errorf("capacity %q", f.capacity)
		}
		if len(f.queue) != 0 || f.owner != "" || len(f.failed) != 0 { // D7
			t.Errorf("left %d messages, session %q, failures %v", len(f.queue), f.owner, f.failed)
		}
	})
	play(t, func(t *testing.T, f *fake) { // offered jobs are asked for
		_, stop := f.watch()
		defer stop()
		f.demand(0, `[{"messageType":"JobAvailable","runnerRequestId":11},
			{"messageType":"JobAvailable","runnerRequestId":12}]`)
		synctest.Wait()
		if f.askedFor != "[11,12]" {
			t.Errorf("asked for %q", f.askedFor)
		}
	})
}

func TestD1_ScaleSet(t *testing.T) {
	labels := func(names ...string) (out []scaleset.Label) {
		for _, n := range names {
			out = append(out, scaleset.Label{Type: "System", Name: n})
		}
		return out
	}
	for _, c := range []struct {
		have *scaleset.RunnerScaleSet
		want string // the call that changes something
	}{
		{nil, "create scale set"},
		{&scaleset.RunnerScaleSet{ID: 3, Name: "homelab", Labels: labels("other")}, "update scale set"},
		{&scaleset.RunnerScaleSet{ID: 3, Name: "homelab", Labels: labels("homelab", "other")}, "update scale set"},
		{&scaleset.RunnerScaleSet{ID: 3, Name: "homelab", Labels: labels("homelab")}, ""},
	} {
		play(t, func(t *testing.T, f *fake) {
			f.scaleSet = c.have
			_, stop := f.watch()
			synctest.Wait()
			stop()
			for _, op := range []string{"create scale set", "update scale set"} {
				if n := f.count(op); n > 1 || (n == 1) != (op == c.want) {
					t.Errorf("%v: %s called %d times", c.have, op, n)
				}
			}
			if s := f.scaleSet; !slices.Equal(s.Labels, labels("homelab")) || s.Name != "homelab" ||
				c.want != "" && (!s.RunnerSetting.DisableUpdate || s.RunnerGroupID != 1) {
				t.Errorf("scale set is %+v", s)
			}
		})
	}
}

func TestD1_ScaleSetDeleted(t *testing.T) {
	play(t, func(t *testing.T, f *fake) {
		f.script["poll"] = []answer{broken(404, runnerNotFound)}
		g := f.forge()
		for range 2 {
			taker, _ := g.Taker(repository, name, nil)
			if _, err := taker.Take(t.Context(), f.save); err == nil {
				return
			}
			f.change(func() { f.scaleSet, f.saved, f.job = nil, nil, requestID; delete(f.runners, name) })
		}
		t.Errorf("got %q", f.ops)
	})
}

func TestD2_NoHotLoop(t *testing.T) {
	play(t, func(t *testing.T, f *fake) {
		f.script["get message"] = repeat(1000, answer{code: 202})
		_, stop := f.watch()
		synctest.Sleep(time.Minute)
		stop()
		if n := f.count("get message"); n > 61 {
			t.Errorf("%d polls in a minute", n)
		}
	})
}

func TestD7_SessionConflict(t *testing.T) {
	play(t, func(t *testing.T, f *fake) {
		f.owner = "somebody"
		seen, stop := f.watch()
		synctest.Sleep(10*time.Minute + time.Second)
		if got := gaps(f.times("open messages")); len(got) != 120 || slices.Max(got) != 5*time.Second || len(*seen) != 0 {
			t.Errorf("retried after %v, reported %v", got, *seen)
		}
		f.change(func() { f.owner = "" })
		synctest.Sleep(5 * time.Second)
		if len(*seen) != 1 {
			t.Errorf("reported %v", *seen)
		}
		stop()
	})
	play(t, func(t *testing.T, f *fake) { // stopping has 10 seconds, also when GitHub is silent
		_, stop := f.watch()
		synctest.Wait()
		f.change(func() { f.script["close messages"] = repeat(9, answer{}) })
		start := time.Now()
		stop()
		if d := time.Since(start); d > 5*time.Second {
			t.Errorf("stopped after %v", d)
		}
	})
}

func TestWatchDemand_Recovers(t *testing.T) {
	for call, op := range map[string]string{ // and what the log calls it
		"app login": "find scale set", "find scale set": "find scale set", "open messages": "open message session",
		"get message": "get message", "delete message": "delete message",
	} {
		play(t, func(t *testing.T, f *fake) {
			refused := answer{code: 400, body: `{"typeName":"A.WhyException, x","message":"` + mark + `"}`}
			f.script[call] = append(repeat(10, refused), answer{code: 500}, answer{cut: true})
			seen, stop := f.watch()
			f.demand(4, "")
			synctest.Sleep(20 * time.Minute)
			f.demand(5, "")
			synctest.Wait()
			stop()
			if len(*seen) == 0 || (*seen)[len(*seen)-1] != 5 || f.owner != "" {
				t.Errorf("%s: reported %v, session %q", op, *seen, f.owner)
			}
			if f.failures() != "[watch demand]" || !strings.Contains(f.logs.String(), op+": HTTP 400 WhyException") {
				t.Errorf("%s: failures %v\n%s", op, f.failed, f.logs.String())
			}
			g := gaps(f.times(call))
			if len(g) < 10 || slices.Min(g[:10]) < time.Second {
				t.Errorf("%s: retried after %v", op, g)
			}
		})
	}
}
