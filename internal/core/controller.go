package core

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

const (
	callLimit     = time.Minute     // one call that is expected to answer quickly
	stopLimit     = 9 * time.Second // R2 allows 10
	surplusLimit  = 5 * time.Minute // D5
	longestPause  = 30 * time.Second
	longestCreate = time.Minute // D8
)

// Config is what core needs to know from the configuration.
type Config struct {
	Repositories    []string // owner/name
	ScaleSet        string
	MaxJobs         int // per repository
	Warm            int // idle takers per repository beyond the demand
	PodStartTimeout time.Duration
	RunnerVersion   string // as reported to the forge
}

// Controller keeps enough takers for the demand and carries every job to its end.
type Controller struct {
	cfg      Config
	forge    Forge
	executor Executor
	store    Store
	sizer    Sizer
	metrics  *metrics
	log      *slog.Logger
	ready    atomic.Bool
	wg       sync.WaitGroup
}

// New returns a controller that does nothing until Run is called. It registers its metrics with reg.
func New(cfg Config, f Forge, e Executor, s Store, z Sizer, reg prometheus.Registerer, log *slog.Logger) *Controller {
	return &Controller{cfg: cfg, forge: f, executor: e, store: s, sizer: z, metrics: newMetrics(reg), log: log}
}

// Ready reports whether the saved state has been listed and every taker and job in it continues.
func (c *Controller) Ready() bool { return c.ready.Load() }

// RunnerVersionRejected tells the controller that the forge does not accept the configured RunnerVersion (T10).
func (c *Controller) RunnerVersionRejected() { c.metrics.versionMismatch.Set(1) }

// Run works until ctx ends. It then leaves takers, jobs and pods as they are, for the next controller to continue. It
// returns an error when a part of it did not stop in time.
func (c *Controller) Run(ctx context.Context) error {
	c.log.Info("starting", "scaleSet", c.cfg.ScaleSet, "repositories", c.cfg.Repositories)
	var l Listing
	if err := retry(ctx, c.log, "list the saved state", func(ctx context.Context) (err error) {
		l, err = c.store.List(ctx)
		return err
	}); err != nil {
		return nil // ctx ended
	}
	c.resume(ctx, l)
	c.ready.Store(true)

	<-ctx.Done()
	stopped := make(chan struct{})
	go func() { c.wg.Wait(); close(stopped) }()
	select {
	case <-stopped:
		return nil
	case <-time.After(stopLimit):
		return errors.New("some work did not stop in time")
	}
}

// resume starts all work: what the listing holds, and demand for the configured repositories.
func (c *Controller) resume(ctx context.Context, l Listing) {
	repos := map[string]*repository{}
	for _, name := range c.cfg.Repositories {
		repos[name] = newRepository(c, name, c.cfg.MaxJobs, c.cfg.Warm)
	}
	jobs := map[string]*JobRecord{}
	for i := range l.Jobs {
		jobs[l.Jobs[i].Name] = &l.Jobs[i]
	}
	takers := map[string]bool{}
	for _, t := range l.Takers {
		takers[t.Name] = true
		r := repos[t.Repository]
		if r == nil {
			r = newRepository(c, t.Repository, 0, 0)
			r.demand = 0
			repos[t.Repository] = r
		}
		r.mu.Lock()
		u := r.add(ctx, t.Name, t.State, jobs[t.Name])
		if r.max == 0 {
			// The repository is no longer configured: its jobs go on, its idle takers close at once.
			u.surplusSince = time.Now().Add(-surplusLimit)
		}
		r.mu.Unlock()
	}

	// R5. A name is never used twice, so new takers are not affected.
	orphan := func(name, what string, remove func(context.Context, string) error) {
		if takers[name] {
			return
		}
		log := c.log.With("name", name)
		log.Warn("deleting a " + what + " without a taker")
		c.wg.Go(func() {
			_ = retry(ctx, log, "delete the "+what, func(ctx context.Context) error { return remove(ctx, name) })
		})
	}
	for _, name := range l.Pods {
		orphan(name, "pod", c.executor.Delete)
	}
	for name := range jobs {
		orphan(name, "job record", c.store.DeleteJob)
	}

	for _, r := range repos {
		c.wg.Go(func() { r.run(ctx) })
		if r.max > 0 {
			c.wg.Go(func() { c.forge.WatchDemand(ctx, r.name, r.max, r.setDemand) })
		}
	}
}

// retry calls f until it succeeds or returns an error that means something, and pauses in between. When ctx ends first,
// it returns ctx's error; it never calls f after that.
func retry(ctx context.Context, log *slog.Logger, what string, f func(context.Context) error) error {
	b := backoff{max: longestPause}
	for ctx.Err() == nil {
		limited, cancel := context.WithTimeout(ctx, callLimit)
		err := f(limited)
		cancel()
		if err == nil || errors.Is(err, ErrJobGone) || errors.Is(err, ErrTakerGone) || errors.Is(err, ErrTakerBusy) {
			return err
		}
		if ctx.Err() == nil {
			log.Warn("failed to "+what+", trying again", "error", err)
			pause(ctx, b.next())
		}
	}
	return ctx.Err()
}

// backoff yields pauses that double from 1 second to max, with jitter.
type backoff struct{ max, last time.Duration }

func (b *backoff) next() time.Duration {
	b.last = min(max(2*b.last, time.Second), b.max)
	return max(b.last-rand.N(b.last/2), time.Second)
}

func pause(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
