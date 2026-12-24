package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// secret stands for everything that must not get into logs and annotations (C4).
const secret = "TOKEN"

// lockTime is how long the forge keeps a job whose lock nobody renews.
const lockTime = 10 * time.Minute

var (
	errDead = errors.New("this controller is dead")
	errFake = errors.New("fake failure")
	// errLost: the call has its effect, but its answer is lost.
	errLost = errors.New("connection lost")
)

// unseen is what a watch tells of a pod that was gone before the watch began, or never existed.
var unseen = Status{Phase: Missing, Reason: "the job's pod does not exist", ExitCode: -1, MeterDone: true}

// fakeJob is a job on the fake forge. The first fields are the test's plan, the others what happened.
type fakeJob struct {
	repository     string // default "o/r"
	withdrawn      bool   // counts as demand but is never offered, and is over after a minute
	expires        time.Duration
	startAfter     time.Duration // negative: the pod is never scheduled
	runFor         time.Duration
	exit           int  // default 100
	oom            bool // with any exit code
	vanishes       bool // the pod is gone when its container ends, and nobody saw the end
	swept          bool // the pod is gone when its container ends, and a watch still saw the end
	nodeLost       bool // the pod's end is only assumed, and its object stays
	reason         string
	agentReason    string
	meterAfter     time.Duration // the usage sidecar ends this long after the job
	cancelWaiting  time.Duration // the user cancels this long after the acquisition
	cancelRunning  time.Duration // the user cancels this long after the Worker's start
	ignoresCancel  bool
	id, owner      string
	acquired       time.Time
	lockedUntil    time.Time
	canceled       bool
	ran            int
	over           bool
	result         string
	overAt         time.Time
	reports        []string // completions by a controller that counted
	podEnded       time.Time
	cancelTimeouts []time.Duration
}

type fakePod struct {
	job               *fakeJob
	size              Size
	status            Status
	canceled, deleted chan struct{}
}

// world is what outlives a controller: the forge, the cluster with its pods, and the saved state.
type world struct {
	ctx context.Context

	mu      sync.Mutex
	changed chan struct{} // closed and replaced after every change
	jobs    []*fakeJob
	takers  map[string]TakerRecord
	records map[string]JobRecord
	pods    map[string]*fakePod
	runners map[string]string // registrations: name to repository
	usages  []Usage
	effects []string // successful calls that change something, in order: "Start name"
	most    int      // takers at a time
	logs    strings.Builder
	graves  map[string]Status // what is known of deleted pods

	// fail may let a call fail, without its effect unless the error is errLost. It runs with mu held.
	fail func(call, name string) error
	// slow is how long the answer to a call takes after its effect. Tests set it before they start a controller.
	slow map[string]time.Duration
	// away: the cluster's API server does not answer.
	away bool
	// deaf: watches that have sent something learn nothing new, as if their connection was not back yet.
	deaf bool
	// stale holds the first statuses of the next watches, whatever the truth is.
	stale []Status
}

func newWorld(t *testing.T, jobs ...*fakeJob) *world {
	w := &world{ctx: t.Context(), changed: make(chan struct{}), takers: map[string]TakerRecord{},
		records: map[string]JobRecord{}, pods: map[string]*fakePod{}, runners: map[string]string{},
		graves: map[string]Status{}, fail: func(string, string) error { return nil }}
	w.add(jobs...)
	return w
}

func (w *world) add(jobs ...*fakeJob) {
	w.do(func() {
		for _, j := range jobs {
			if j.repository == "" {
				j.repository = "o/r"
			}
			if j.exit == 0 {
				j.exit = 100
			}
			w.jobs = append(w.jobs, j)
			j.id = fmt.Sprint("job-", len(w.jobs))
			if j.withdrawn {
				time.AfterFunc(time.Minute, func() { w.do(func() { w.end(j, "withdrawn") }) })
			}
		}
	})
}

// do changes the world.
func (w *world) do(f func()) {
	w.mu.Lock()
	defer w.mu.Unlock()
	f()
	close(w.changed)
	w.changed = make(chan struct{})
}

// pass lets d go by and everything happen that is due then. The empty changes show the race detector that the test
// reads the world only while nothing else goes on.
func (w *world) pass(d time.Duration) {
	w.do(func() {})
	time.Sleep(d)
	synctest.Wait()
	w.do(func() {})
}

// until waits for f, which runs with mu held.
func (w *world) until(ctx context.Context, f func() bool) error {
	for {
		w.mu.Lock()
		ok, changed := f(), w.changed
		w.mu.Unlock()
		if ok {
			return nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (w *world) end(j *fakeJob, result string) {
	if !w.isOver(j) {
		j.over, j.result, j.overAt = true, result, time.Now()
		delete(w.runners, j.owner)
	}
}

// lock gives the job another lockTime to live.
func (w *world) lock(j *fakeJob) {
	j.lockedUntil = time.Now().Add(lockTime)
	time.AfterFunc(lockTime+time.Second, func() { w.do(func() { w.isOver(j) }) })
}

func (w *world) isOver(j *fakeJob) bool {
	if !j.over && !j.lockedUntil.IsZero() && time.Now().After(j.lockedUntil) {
		j.over, j.result, j.overAt = true, "lost", j.lockedUntil
		delete(w.runners, j.owner)
	}
	return j.over
}

func (w *world) demand(repository string) int {
	n := 0
	for _, j := range w.jobs {
		if j.repository == repository && !w.isOver(j) {
			n++
		}
	}
	return n
}

// count returns how often a call had an effect.
func (w *world) count(call string) int {
	n := 0
	for _, e := range w.effects {
		if strings.HasPrefix(e, call+" ") {
			n++
		}
	}
	return n
}

func (w *world) cancel(j *fakeJob) { w.do(func() { j.canceled = true }) }

func (w *world) jobOf(name string) *fakeJob {
	for _, j := range w.jobs {
		if j.owner == name {
			return j
		}
	}
	return nil
}

// live is the kubelet, the agent and the Worker of one pod.
func (w *world) live(name string, p *fakePod) {
	j := p.job
	bury := func(last Status) {
		if last.EndedAt.IsZero() {
			last.Reason = "the job's pod was deleted"
		}
		last.Phase, last.MeterDone = Missing, true
		w.graves[name] = last
		delete(w.pods, name)
	}
	gone := func() { w.do(func() { bury(p.status) }) }
	var start <-chan time.Time
	if j.startAfter >= 0 {
		start = time.After(j.startAfter)
	}
	select {
	case <-start:
	case <-p.deleted:
		gone()
		return
	case <-w.ctx.Done():
		return
	}
	exit := j.exit
	alive := false
	w.do(func() {
		p.status.Phase, p.status.Reason, p.status.StartedAt = Running, "", time.Now()
		if alive = !w.isOver(j); alive { // A1
			j.ran++
			j.lockedUntil = time.Now().Add(j.runFor + 24*time.Hour) // The agent renews.
			if j.cancelRunning > 0 {
				time.AfterFunc(j.cancelRunning, func() { w.cancel(j) })
			}
		} else {
			exit = 1
		}
	})
	canceled := p.canceled
	if j.ignoresCancel {
		canceled = nil
	}
	if alive {
		select {
		case <-time.After(j.runFor):
		case <-canceled:
			exit = 103
		case <-p.deleted:
			if exit = 102; j.ignoresCancel {
				exit = 137
			}
		case <-w.ctx.Done():
			return
		}
	}
	w.do(func() {
		s, before := &p.status, p.status
		s.Phase, s.ExitCode, s.EndedAt, s.OOMKilled, s.Reason = Ended, exit, time.Now(), j.oom, j.reason
		s.Report = Report{V: 1, WorkerExit: exit, WorkerVersion: "2.0.0", Reason: j.agentReason}
		s.MeterDone = j.meterAfter == 0
		j.podEnded = time.Now()
		if result, ok := workerResults[exit]; ok {
			w.end(j, result)
		} else {
			w.lock(j)
		}
		if j.nodeLost {
			s.ExitCode, s.EndedAt, s.Report, s.MeterDone = -1, time.Time{}, Report{}, false
		}
		if j.vanishes {
			bury(before)
		} else if j.swept {
			bury(*s)
		}
	})
	if j.vanishes || j.swept || j.nodeLost {
		return
	}
	var meter <-chan time.Time
	if j.meterAfter > 0 {
		meter = time.After(j.meterAfter)
	}
	for {
		select {
		case <-meter:
			w.do(func() { p.status.Meter, p.status.MeterDone = "usage", true })
		case <-p.deleted:
			gone()
			return
		case <-w.ctx.Done():
			return
		}
	}
}

// killer decides whether the controller dies right before or after the effect of a call, such as "SaveJob 2" for the
// second one.
type killer func(call string, after bool) bool

func immortal(string, bool) bool { return false }

// link is one controller's connection to the world: all four ports.
type link struct {
	*world
	stop  context.CancelFunc
	kill  killer
	calls []string // as the killer sees them
	seen  map[string]int
	dead  bool
}

// clusterCalls are those that the cluster's API server answers.
var clusterCalls = []string{"SaveTaker", "SaveJob", "DeleteTaker", "DeleteJob", "List", "Start", "Cancel", "Delete"}

// call does one port call. Its effect may happen although the controller dies and does not learn of it.
func (l *link) call(ctx context.Context, call, name string, effect func() error) error {
	err := l.answer(ctx, call, name, effect)
	if err != nil && !errors.Is(err, errLost) || l.slow[call] == 0 {
		return err
	}
	select {
	case <-time.After(l.slow[call]):
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (l *link) answer(ctx context.Context, call, name string, effect func() error) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.dead {
		return errDead
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	l.seen[call]++
	id := fmt.Sprint(call, " ", l.seen[call])
	l.calls = append(l.calls, id)
	die := func() error {
		l.dead = true
		l.stop()
		return errDead
	}
	if l.kill(id, false) {
		return die()
	}
	var err, lost error
	if l.away && slices.Contains(clusterCalls, call) {
		err = errFake
	} else if err = l.fail(call, name); errors.Is(err, errLost) {
		err, lost = nil, err
	}
	if err == nil {
		err = effect()
	}
	if err == nil && !slices.Contains([]string{"List", "Watch", "Taker", "WatchDemand", "Renew"}, call) {
		l.effects = append(l.effects, call+" "+name)
	}
	close(l.changed)
	l.changed = make(chan struct{})
	if l.kill(id, true) {
		return die()
	}
	if err == nil {
		err = lost
	}
	return err
}

func (l *link) SaveTaker(ctx context.Context, r TakerRecord) error {
	return l.call(ctx, "SaveTaker", r.Name, func() error {
		l.takers[r.Name] = r
		l.most = max(l.most, len(l.takers))
		return nil
	})
}

func (l *link) SaveJob(ctx context.Context, r JobRecord) error {
	return l.call(ctx, "SaveJob", r.Name, func() error {
		if len(r.Files) != 1 || r.Files["message.json"] == nil {
			return errors.New("core changed the agent's files")
		}
		l.records[r.Name] = r
		return nil
	})
}

func (l *link) DeleteTaker(ctx context.Context, name string) error {
	return l.call(ctx, "DeleteTaker", name, func() error { delete(l.takers, name); return nil })
}

func (l *link) DeleteJob(ctx context.Context, name string) error {
	return l.call(ctx, "DeleteJob", name, func() error { delete(l.records, name); return nil })
}

func (l *link) List(ctx context.Context) (out Listing, err error) {
	err = l.call(ctx, "List", "", func() error {
		out = Listing{Takers: slices.Collect(maps.Values(l.takers)), Jobs: slices.Collect(maps.Values(l.records)),
			Pods: slices.Collect(maps.Keys(l.pods))}
		return nil
	})
	return out, err
}

func (l *link) Start(ctx context.Context, job *Job, size Size) error {
	name := job.Name
	return l.call(ctx, "Start", name, func() error {
		if l.pods[name] != nil {
			return nil
		}
		p := &fakePod{job: l.jobOf(name), size: size, canceled: make(chan struct{}), deleted: make(chan struct{})}
		p.status = Status{Phase: Waiting, Reason: "0/3 nodes are available", ExitCode: -1, Size: size}
		p.status.Size.Reason = ""
		l.pods[name] = p
		go l.live(name, p)
		return nil
	})
}

func (l *link) Watch(ctx context.Context, name string) <-chan Status {
	out := make(chan Status, 1)
	var last Status
	late := false // The pod was gone before.
	if l.call(ctx, "Watch", name, func() error {
		_, late = l.graves[name]
		if len(l.stale) > 0 {
			last, l.stale = l.stale[0], l.stale[1:]
			out <- last
		}
		return nil
	}) != nil {
		close(out)
		return out
	}
	go func() {
		defer close(out)
		for l.until(ctx, func() bool {
			if l.away || l.deaf && last != (Status{}) {
				return false
			}
			now := unseen
			if p := l.pods[name]; p != nil {
				now = p.status
			} else if grave, ok := l.graves[name]; ok && !late {
				now = grave
			}
			changed := now != last
			last = now
			return changed
		}) == nil {
			select { // A slow reader gets only the latest status.
			case <-out:
			default:
			}
			out <- last
		}
	}()
	return out
}

func (l *link) Cancel(ctx context.Context, name string, timeout time.Duration) error {
	return l.call(ctx, "Cancel", name, func() error {
		p := l.pods[name]
		if p == nil {
			return errors.New("no such pod")
		}
		p.job.cancelTimeouts = append(p.job.cancelTimeouts, timeout)
		if len(p.job.cancelTimeouts) == 1 {
			close(p.canceled)
		}
		return nil
	})
}

func (l *link) Delete(ctx context.Context, name string) error {
	return l.call(ctx, "Delete", name, func() error {
		if p := l.pods[name]; p != nil {
			select {
			case <-p.deleted:
			default:
				close(p.deleted)
			}
		}
		return nil
	})
}

func (l *link) Size(context.Context, Key) Size {
	return Size{CPU: 1, MemoryRequest: 2 << 30, MemoryLimit: 2 << 30, Reason: "default"}
}

func (l *link) Record(_ Key, u Usage) {
	_ = l.call(l.ctx, "Record", "", func() error { l.usages = append(l.usages, u); return nil })
}

func (l *link) WatchDemand(ctx context.Context, repository string, _ int, fn func(int)) {
	last := -1
	for l.until(ctx, func() bool {
		n := l.demand(repository)
		changed := n != last
		last = n
		return changed
	}) == nil {
		if l.call(ctx, "WatchDemand", repository, func() error { return nil }) != nil {
			return
		}
		fn(last)
	}
}

func (l *link) Taker(repository, name string, state []byte) (Taker, error) {
	t := &fakeTaker{link: l, repository: repository, name: name}
	err := l.call(l.ctx, "Taker", name, func() error {
		if state != nil && json.Unmarshal(state, &t.state) != nil {
			return errors.New("unreadable state")
		}
		return nil
	})
	return t, err
}

type fakeTaker struct {
	*link
	repository, name string
	state            struct {
		Secret     string
		Registered bool
		Job        string
	}
}

func (t *fakeTaker) persist(ctx context.Context, save SaveFunc) error {
	t.state.Secret = secret
	b, err := json.Marshal(t.state)
	if err != nil {
		return err
	}
	return save(ctx, b)
}

func (t *fakeTaker) Take(ctx context.Context, save SaveFunc) (*Job, error) {
	if !t.state.Registered {
		if err := t.persist(ctx, save); err != nil {
			return nil, err
		}
		if err := t.call(ctx, "Register", t.name, func() error { t.runners[t.name] = t.repository; return nil }); err != nil {
			return nil, err
		}
		t.state.Registered = true
		if err := t.persist(ctx, save); err != nil {
			return nil, err
		}
	}
	for {
		if t.state.Job == "" {
			var gone bool
			if err := t.until(ctx, func() bool {
				if gone = t.runners[t.name] == ""; gone {
					return true
				}
				for _, j := range t.jobs {
					if j.repository == t.repository && !j.withdrawn && !t.isOver(j) && (j.owner == "" || j.owner == t.name) {
						t.state.Job = j.id
						return true
					}
				}
				return false
			}); err != nil {
				return nil, err
			}
			if gone {
				return nil, ErrTakerGone
			}
			if err := t.persist(ctx, save); err != nil {
				return nil, err
			}
		}
		var job *Job
		if err := t.call(ctx, "Acquire", t.name, func() error {
			j := t.jobs[slices.IndexFunc(t.jobs, func(j *fakeJob) bool { return j.id == t.state.Job })]
			if t.isOver(j) || j.owner != "" && j.owner != t.name {
				return nil // T7
			}
			if j.owner == "" {
				j.owner, j.acquired = t.name, time.Now()
				t.lock(j)
				if j.cancelWaiting > 0 {
					time.AfterFunc(j.cancelWaiting, func() { t.cancel(j) })
				}
			}
			job = &Job{Name: t.name, Key: Key{Repository: t.repository, Workflow: "ci.yml", Job: j.id}, RunID: "7",
				Files: map[string][]byte{"message.json": []byte(secret)}}
			if j.expires > 0 {
				job.Expires = j.acquired.Add(j.expires)
			}
			return nil
		}); err != nil || job != nil {
			return job, err
		}
		t.state.Job = ""
	}
}

func (t *fakeTaker) WaitCancel(ctx context.Context, save SaveFunc) (time.Duration, error) {
	var gone, over bool
	if err := t.until(ctx, func() bool {
		j := t.jobOf(t.name)
		gone, over = t.runners[t.name] == "", t.isOver(j)
		return gone && !over || j.canceled
	}); err != nil {
		if over { // A save that was on its way when ctx ended still arrives.
			_ = t.persist(context.WithoutCancel(ctx), save)
		}
		return 0, err
	}
	if gone {
		return 0, ErrTakerGone
	}
	return 5 * time.Minute, t.call(ctx, "WaitCancel", t.name, func() error { return nil })
}

func (t *fakeTaker) Renew(ctx context.Context, job *Job) error {
	return t.call(ctx, "Renew", job.Name, func() error {
		j := t.jobOf(job.Name)
		if t.isOver(j) {
			return ErrJobGone
		}
		if j.lockedUntil.Before(time.Now().Add(lockTime)) {
			t.lock(j)
		}
		return nil
	})
}

func (t *fakeTaker) Complete(ctx context.Context, job *Job, c Conclusion, text string) error {
	return t.call(ctx, "Complete", job.Name, func() error {
		j := t.jobOf(job.Name)
		if t.isOver(j) {
			return ErrJobGone
		}
		j.reports = append(j.reports, text)
		t.end(j, string(c))
		return nil
	})
}

func (t *fakeTaker) Close(ctx context.Context) error {
	return t.call(ctx, "Close", t.name, func() error {
		if j := t.jobOf(t.name); j != nil && !t.isOver(j) {
			return ErrTakerBusy
		}
		delete(t.runners, t.name)
		return nil
	})
}

// controller is one run of a Controller against a world.
type controller struct {
	*Controller
	*link
	reg  *prometheus.Registry
	done chan struct{} // closed when Run has returned
	err  error         // of Run
}

func testConfig() Config {
	return Config{Repositories: []string{"o/r"}, MaxJobs: 5, PodStartTimeout: 10 * time.Minute, RunnerVersion: "2.0.0"}
}

func (w *world) start(t *testing.T, cfg Config, kill killer) *controller {
	ctx, cancel := context.WithCancel(t.Context())
	c := &controller{link: &link{world: w, stop: cancel, kill: kill, seen: map[string]int{}},
		reg: prometheus.NewRegistry(), done: make(chan struct{})}
	log := slog.New(slog.NewJSONHandler(lockedWriter{w}, nil))
	c.Controller = New(cfg, c.link, c.link, c.link, c.link, c.reg, log)
	go func() {
		defer close(c.done)
		c.err = c.Run(ctx)
	}()
	return c
}

// run lets a controller work for d. Nothing may be left then.
func (w *world) run(t *testing.T, cfg Config, d time.Duration) *controller {
	t.Helper()
	c := w.start(t, cfg, immortal)
	w.pass(d)
	c.shutdown()
	w.check(t)
	return c
}

func (c *controller) shutdown() {
	c.do(func() {})
	c.stop()
	<-c.done
	c.do(func() {})
}

type lockedWriter struct{ w *world }

func (l lockedWriter) Write(b []byte) (int, error) {
	l.w.mu.Lock()
	defer l.w.mu.Unlock()
	return l.w.logs.Write(b)
}

// check fails the test if anything is left in the world, or a secret got out.
func (w *world) check(t *testing.T) {
	t.Helper()
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.takers)+len(w.records)+len(w.pods)+len(w.runners) > 0 {
		t.Errorf("left over: takers %v, job records %v, pods %v, runners %v", slices.Collect(maps.Keys(w.takers)),
			slices.Collect(maps.Keys(w.records)), slices.Collect(maps.Keys(w.pods)), slices.Collect(maps.Keys(w.runners)))
	}
	if strings.Contains(w.logs.String(), secret) {
		t.Error("C4: a secret got into the log")
	}
}
