package core

import (
	"context"
	"crypto/rand"
	"path"
	"slices"
	"strings"
	"sync"
	"time"
)

// repository keeps the number of its takers at what the demand asks for (D3 to D5, D8).
type repository struct {
	c         *Controller
	name      string
	max, warm int
	changed   chan struct{} // holds a token when the takers have to be counted again

	mu      sync.Mutex
	demand  int // negative until the forge has told it
	units   map[string]*unit
	backoff backoff
	retryAt time.Time // no new takers before
}

func newRepository(c *Controller, name string, maxJobs, warm int) *repository {
	c.metrics.maxJobs.WithLabelValues(name).Set(float64(maxJobs))
	r := &repository{c: c, name: name, max: maxJobs, warm: warm, changed: make(chan struct{}, 1), demand: -1,
		units: map[string]*unit{}}
	r.count()
	return r
}

func (r *repository) run(ctx context.Context) {
	for ctx.Err() == nil {
		var again <-chan time.Time
		if at := r.scale(ctx); !at.IsZero() {
			again = time.After(time.Until(at))
		}
		select {
		case <-ctx.Done():
		case <-r.changed:
		case <-again:
		}
	}
}

// scale creates missing takers and closes those that were surplus for long enough. It returns when it has to be called
// again even if nothing changes, or the zero time.
func (r *repository) scale(ctx context.Context) time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.demand < 0 {
		return time.Time{}
	}
	now := time.Now()
	wanted := min(r.max, r.demand+r.warm)
	surplus := len(r.units) - wanted
	var idle []*unit
	for _, u := range r.units {
		switch {
		case u.phase != idling:
		case u.closing:
			surplus--
		default:
			if u.surplusSince.IsZero() {
				u.surplusSince = now
			}
			idle = append(idle, u)
		}
	}
	slices.SortFunc(idle, func(a, b *unit) int { return a.surplusSince.Compare(b.surplusSince) })
	var again time.Time
	for i, u := range idle {
		if i >= surplus {
			u.surplusSince = time.Time{}
		} else if at := u.surplusSince.Add(surplusLimit); !at.After(now) {
			u.closing = true
			u.closeIdle()
		} else if again.IsZero() {
			again = at
		}
	}
	missing := wanted - len(r.units)
	if missing > 0 && now.Before(r.retryAt) {
		return r.retryAt
	}
	for range missing {
		r.add(ctx, newName(r.name), nil, nil)
	}
	return again
}

// add starts a unit. r.mu must be held.
func (r *repository) add(ctx context.Context, name string, state []byte, rec *JobRecord) *unit {
	u := &unit{c: r.c, repo: r, name: name, log: r.c.log.With("repository", r.name, "name", name)}
	u.wait(ctx)
	if rec != nil {
		u.phase = waiting
	}
	r.units[name] = u
	r.count()
	r.c.wg.Go(func() {
		u.run(ctx, state, rec)
		r.mu.Lock()
		u.closeIdle()
		delete(r.units, name)
		r.count()
		r.mu.Unlock()
		r.recount()
	})
	return u
}

func (r *repository) setDemand(n int) {
	r.c.metrics.demand.WithLabelValues(r.name).Set(float64(n))
	r.mu.Lock()
	r.demand = n
	r.mu.Unlock()
	r.recount()
}

func (r *repository) recount() {
	select {
	case r.changed <- struct{}{}:
	default:
	}
}

// failed notes that a taker could not be created and returns when to try again. Takers that fail together count once.
func (r *repository) failed() time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	if now.Before(r.retryAt) {
		return r.retryAt
	}
	if now.Sub(r.retryAt) > longestCreate {
		r.backoff = backoff{max: longestCreate} // it worked for a while
	}
	r.retryAt = now.Add(r.backoff.next())
	return r.retryAt
}

// count updates the gauges. r.mu must be held once r is in use.
func (r *repository) count() {
	n := map[phase]float64{}
	for _, u := range r.units {
		n[u.phase]++
	}
	m := r.c.metrics
	m.takers.WithLabelValues(r.name, "idle").Set(n[idling])
	m.takers.WithLabelValues(r.name, "busy").Set(n[waiting] + n[running])
	m.jobs.WithLabelValues(r.name, "waiting").Set(n[waiting])
	m.jobs.WithLabelValues(r.name, "running").Set(n[running])
}

// newName returns a DNS label of at most 50 characters that starts with the repository's name.
func newName(repository string) string {
	base := strings.Map(func(r rune) rune {
		if 'a' <= r && r <= 'z' || '0' <= r && r <= '9' {
			return r
		}
		return '-'
	}, path.Base(strings.ToLower(repository)))
	base = strings.Trim(base[:min(len(base), 39)], "-")
	if base == "" {
		base = "job"
	}
	return base + "-" + strings.ToLower(rand.Text()[:10])
}
