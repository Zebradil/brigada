package core

import (
	"context"
	"errors"
	"log/slog"
	"time"
)

// phase is what a unit is counted as.
type phase int

const (
	idling  phase = iota // the taker has no job
	waiting              // the job's container has not started
	running
)

// unit carries one taker, its job and its pod from creation to the end of the clean-up. When its context ends it stops
// wherever it is; the next controller starts it again from the saved state, which is why every step first looks whether
// it is done already.
type unit struct {
	c     *Controller
	repo  *repository
	name  string
	log   *slog.Logger
	taker Taker

	// repo.mu guards these.
	phase        phase
	idle         context.Context    // ends when the taker, still without a job, is to be closed
	closeIdle    context.CancelFunc // ends idle
	closing      bool               // closeIdle was called
	surplusSince time.Time          // zero while the taker is wanted
}

func (u *unit) run(ctx context.Context, state []byte, rec *JobRecord) {
	for {
		var err error
		if u.taker, err = u.c.forge.Taker(u.repo.name, u.name, state); err == nil {
			break
		}
		// The same state would fail again. A new taker of the same name replaces the old one, and can still end its job.
		u.log.Error("failed to set up the taker, starting it anew", "error", err)
		state = nil
		pause(ctx, time.Until(u.repo.failed()))
		if ctx.Err() != nil {
			return
		}
	}
	if rec == nil {
		job := u.take(ctx)
		if job == nil {
			_ = u.retry(ctx, "delete the taker's state", u.c.store.DeleteTaker)
			return
		}
		rec = &JobRecord{Job: *job, Acquired: time.Now()}
		u.log.Info("job acquired", "workflow", job.Key.Workflow, "job", job.Key.Job, "run", job.RunID)
		u.carry(ctx, *rec, false)
		return
	}
	u.log.Info("continuing a job", "workflow", rec.Key.Workflow, "job", rec.Key.Job, "run", rec.RunID)
	u.carry(ctx, *rec, true)
}

// take waits for a job. It returns nil when the taker is closed: because it was idle for too long, or gone, or because
// ctx ended.
func (u *unit) take(ctx context.Context) *Job {
	for ctx.Err() == nil {
		u.repo.mu.Lock()
		idle := u.idle
		u.repo.mu.Unlock()
		job, err := u.taker.Take(idle, u.save)
		switch {
		case err == nil:
			return job
		case ctx.Err() != nil:
		case errors.Is(err, ErrTakerGone):
			u.log.Warn("the taker is gone")
			u.repo.failed()
			_ = u.closeTaker(ctx)
			return nil
		case idle.Err() != nil: // D5
			if !errors.Is(u.closeTaker(ctx), ErrTakerBusy) {
				return nil
			}
			// The forge may still end that job before the taker has it.
			u.repo.mu.Lock()
			u.wait(ctx)
			u.repo.mu.Unlock()
			u.repo.recount()
		default:
			u.log.Warn("failed to take a job, trying again", "error", err)
			pause(ctx, time.Until(u.repo.failed()))
		}
	}
	return nil
}

// wait makes the taker an idle one that nobody has asked to close. repo.mu must be held once the unit runs.
func (u *unit) wait(ctx context.Context) {
	u.idle, u.closeIdle = context.WithCancel(ctx)
	u.closing, u.surplusSince = false, time.Time{}
}

func (u *unit) save(ctx context.Context, state []byte) error {
	return u.c.store.SaveTaker(ctx, TakerRecord{Name: u.name, Repository: u.repo.name, State: state})
}

func (u *unit) closeTaker(ctx context.Context) error {
	return retry(ctx, u.log, "close the taker", u.taker.Close)
}

// retry is the function of the same name for calls that need only the unit's name.
func (u *unit) retry(ctx context.Context, what string, f func(context.Context, string) error) error {
	return retry(ctx, u.log, what, func(ctx context.Context) error { return f(ctx, u.name) })
}

func (u *unit) enter(p phase) {
	u.repo.mu.Lock()
	u.phase = p
	u.repo.count()
	u.repo.mu.Unlock()
	u.repo.recount()
}
