package core

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"time"
)

const (
	renewEvery    = time.Minute      // J5
	renewAgain    = 10 * time.Second // J5
	expiryMargin  = 2 * time.Minute  // J6
	missingLimit  = 10 * time.Second // for a pod whose creation is still under way
	freshLimit    = 5 * time.Second
	createLimit   = 7 * time.Second  // after a shutdown began; less than stopLimit
	cancelMargin  = 30 * time.Second // E6
	completeLimit = 5 * time.Minute  // E4
	meterLimit    = 15 * time.Second // S5
)

// Results of a job as the metrics name them.
const (
	resultFailed   = "failed"
	resultCanceled = "canceled"
	resultUnknown  = "unknown"
)

// workerResults are the exit codes of a Worker that completed its job (E1).
var workerResults = map[int]string{
	100: "succeeded", 101: "succeeded", 102: resultFailed, 103: resultCanceled, 104: "skipped", 105: "abandoned",
}

// carrier brings one acquired job to its end.
type carrier struct {
	*unit
	rec   JobRecord
	saved bool // the store holds rec

	status       Status // the last one; without a phase until the executor told about a pod that may exist
	statuses     <-chan Status
	ask          bool      // open a new watch, to learn the current status
	asked        bool      // the watch has not answered yet
	answered     time.Time // when it sent its first status, the only one known to be current
	missingSince time.Time
	starting     bool // this process has seen the pod before its main container started

	renewAt time.Time
	gone    bool // the forge no longer knows the job
	told    bool // the agent knows of the cancel
	wake    time.Time
}

// end says how a job ended and what is left to report.
type end struct {
	result     string
	conclusion Conclusion // empty when there is nothing to report
	Verdict               // empty unless the conclusion is Failed
}

func (u *unit) carry(ctx context.Context, rec JobRecord, saved bool) {
	j := &carrier{unit: u, rec: rec, saved: saved, ask: rec.Started, renewAt: rec.Acquired.Add(renewEvery)}
	if !rec.Started {
		j.status.Phase = Missing
	}
	u.c.metrics.jobInfo.WithLabelValues(u.repo.name, u.name, rec.Key.Workflow, rec.Key.Job, rec.RunID).Set(1)
	u.enter(waiting)

	listening, stopListening := context.WithCancel(ctx)
	defer stopListening()
	cancels := make(chan time.Duration, 1)
	listened := make(chan struct{})
	go func() {
		defer close(listened)
		if rec.Canceled.IsZero() {
			j.listen(listening, cancels)
		}
	}()

	stopWatching := func() {}
	defer func() { stopWatching() }()
	watch := func() {
		stopWatching()
		var watching context.Context
		watching, stopWatching = context.WithCancel(ctx)
		j.statuses = u.c.executor.Watch(watching, u.name)
		j.ask, j.asked = false, true
	}
	e := j.follow(ctx, watch, cancels)
	stopListening()
	<-listened // It saves the taker's state, which the clean-up deletes.
	if ctx.Err() == nil {
		j.finish(ctx, e)
	}
}

// listen waits for the forge to cancel the job.
func (j *carrier) listen(ctx context.Context, cancels chan<- time.Duration) {
	b := backoff{max: longestPause}
	for ctx.Err() == nil {
		timeout, err := j.taker.WaitCancel(ctx, j.save)
		switch {
		case err == nil:
			cancels <- timeout
			return
		case errors.Is(err, ErrTakerGone):
			return // The agent notices the end of the job itself (A6).
		case ctx.Err() == nil:
			j.log.Warn("failed to wait for a cancel, trying again", "error", err)
			pause(ctx, b.next())
		}
	}
}

// follow does the job's steps as they become due, until the job ended or ctx did.
func (j *carrier) follow(ctx context.Context, watch func(), cancels <-chan time.Duration) *end {
	b := backoff{max: longestPause}
	for ctx.Err() == nil {
		j.wake = time.Time{}
		e, err := j.step(ctx)
		if e != nil {
			return e
		}
		if err == nil {
			b.last = 0
		} else if ctx.Err() == nil {
			j.log.Warn("failed to continue the job, trying again", "error", err)
			j.due(time.Now().Add(b.next()))
		}
		if j.ask {
			watch()
		}
		var wake <-chan time.Time
		if !j.wake.IsZero() {
			wake = time.After(time.Until(j.wake))
		}
		select {
		case <-ctx.Done():
		case <-wake:
		case s, ok := <-j.statuses:
			if ok {
				j.see(s)
			} else {
				j.statuses = nil
			}
		case timeout := <-cancels:
			j.log.Info("the job is cancelled", "timeout", timeout)
			j.rec.Canceled, j.rec.CancelTimeout, j.saved = time.Now(), timeout, false
		}
	}
	return nil
}

// due reports whether t has come. If not, the unit wakes up then.
func (j *carrier) due(t time.Time) bool {
	if !time.Now().Before(t) {
		return true
	}
	if j.wake.IsZero() || t.Before(j.wake) {
		j.wake = t
	}
	return false
}

func (j *carrier) see(s Status) {
	if j.asked {
		j.asked, j.answered = false, time.Now()
	}
	if s.Phase == Missing {
		switch {
		case !s.EndedAt.IsZero():
			s.Phase = Ended // The pod is gone, but its end was seen.
		case j.status.Phase != Missing:
			j.missingSince = time.Now()
		case s.Size == Size{}:
			return // A new watch knows less than the one that saw the pod go.
		}
	}
	j.status = s
	started := s.Phase == Running || s.Phase == Ended && !s.StartedAt.IsZero()
	if started && j.rec.Verdict != (Verdict{}) && !j.rec.Verdict.Reported {
		j.rec.Verdict, j.saved = Verdict{}, false // It was about a pod that had not started.
	}
	switch s.Phase {
	case Waiting:
		j.starting = true
	case Running:
		j.enter(running)
	}
	if j.starting && !s.StartedAt.IsZero() {
		j.starting = false
		j.c.metrics.startSeconds.WithLabelValues(j.repo.name).Observe(s.StartedAt.Sub(j.rec.Acquired).Seconds())
	}
}

// step does what is due now, and returns how the job ended, or nil while it goes on. After an error it is called again.
func (j *carrier) step(ctx context.Context) (*end, error) {
	ctx, cancel := context.WithTimeout(ctx, callLimit)
	defer cancel()
	phase := j.status.Phase
	for phase != Running && phase != Ended && !j.gone && j.due(j.renewAt) { // J5
		j.renew(ctx)
	}
	var err error
	if !j.saved { // J1, and the cancel, which arrives only once
		err = j.c.store.SaveJob(ctx, j.rec)
		j.saved = err == nil
	}
	e := j.verdict()
	switch {
	case e != nil && (phase == Ended || !j.rec.Started):
		return e, nil // No container of the job can be running.
	case e != nil:
		return j.stop(ctx, e)
	case err != nil:
		return nil, err
	case !j.rec.Started:
		return nil, j.start(ctx)
	case phase == Running && !j.rec.Canceled.IsZero() && !j.told: // E6
		err = j.c.executor.Cancel(ctx, j.name, j.rec.CancelTimeout)
		j.told = err == nil
	}
	return nil, err
}

// verdict says how the job ended as far as the last status tells, or nil if it goes on.
func (j *carrier) verdict() *end {
	phase, canceled := j.status.Phase, !j.rec.Canceled.IsZero()
	notStarted := phase == Missing || phase == Waiting
	switch {
	case phase == Ended:
		return j.ended()
	case j.rec.Verdict.Reported:
		return j.failed("", "")
	case notStarted && canceled && j.saved: // E6
		return j.failed("", "")
	case notStarted && j.gone: // J5
		return &end{result: resultUnknown}
	case phase == Missing && j.rec.Started: // J4
		if j.due(j.missingSince.Add(missingLimit)) {
			return j.failed("deleted", cmp.Or(j.status.Reason, "The job's pod was deleted before the job ended."))
		}
	case notStarted && j.due(j.startBy()): // J6
		reason := cmp.Or(j.status.Reason, "no reason known")
		if phase == Missing {
			reason = "it could not be created"
		}
		return j.failed("start_timeout", fmt.Sprintf("The job's pod did not start within %s: %s",
			j.startBy().Sub(j.rec.Acquired).Round(time.Second), reason))
	case phase == Running && canceled && j.due(j.rec.Canceled.Add(j.rec.CancelTimeout+cancelMargin)): // E6
		return j.failed("", "")
	}
	return nil
}

// stop ends a job by deleting its pod. It needs a status that is current: since the last one the container may have
// started or ended, and while the executor cannot tell, nothing is known.
func (j *carrier) stop(ctx context.Context, e *end) (*end, error) {
	current := func() bool { return !j.asked && time.Since(j.answered) < freshLimit }
	if current() && e.Verdict != j.rec.Verdict {
		rec := j.rec
		rec.Verdict = e.Verdict
		if err := j.c.store.SaveJob(ctx, rec); err != nil {
			return nil, err
		}
		j.rec = rec
	}
	if !current() {
		j.ask = !j.asked
		return nil, nil
	}
	if err := j.c.executor.Delete(ctx, j.name); err != nil {
		return nil, err
	}
	return e, nil
}

func (j *carrier) renew(ctx context.Context) {
	err := j.taker.Renew(ctx, &j.rec.Job)
	j.gone = errors.Is(err, ErrJobGone)
	j.renewAt = time.Now().Add(renewEvery)
	if err != nil && !j.gone {
		j.log.Warn("failed to renew the job's lock", "error", err)
		j.renewAt = time.Now().Add(renewAgain)
	}
}

// startBy is when the main container must have started (J6).
func (j *carrier) startBy() time.Time {
	t := j.rec.Acquired.Add(j.c.cfg.PodStartTimeout)
	if last := j.rec.Expires.Add(-expiryMargin); !j.rec.Expires.IsZero() && last.Before(t) {
		return last
	}
	return t
}

func (j *carrier) start(ctx context.Context) error {
	rec := j.rec
	rec.Size = j.c.sizer.Size(ctx, rec.Key)
	rec.Started = true // J4
	if ctx.Err() != nil {
		return ctx.Err()
	}
	// A shutdown must not come between the mark and the pod: the next controller would take the pod for lost.
	both, cancel := context.WithTimeout(context.WithoutCancel(ctx), callLimit)
	defer cancel()
	defer context.AfterFunc(ctx, func() { time.AfterFunc(createLimit, cancel) })()

	if err := j.c.store.SaveJob(both, rec); err != nil {
		return err
	}
	j.rec = rec
	err := j.c.executor.Start(both, &j.rec.Job, j.rec.Size)
	if errors.Is(err, ErrRefused) {
		j.rec.Started = false
		j.saved = j.c.store.SaveJob(both, j.rec) == nil
		return err
	}
	if err != nil {
		j.log.Warn("creating the pod failed without a clear answer", "error", err)
	} else {
		j.log.Info("pod created", "cpu", rec.Size.CPU, "memory", rec.Size.MemoryLimit, "size", rec.Size.Reason)
	}
	j.status, j.ask, j.starting = Status{}, true, true
	return nil
}

// failed is the end of a job that its Worker did not complete: E3 after a cancel, else E2.
func (j *carrier) failed(failure, text string) *end {
	v := j.rec.Verdict
	if !j.rec.Canceled.IsZero() && !v.Reported {
		return &end{result: resultCanceled, conclusion: Canceled}
	}
	if v == (Verdict{}) {
		v = Verdict{Failure: failure, Text: text}
	}
	return &end{result: resultFailed, conclusion: Failed, Verdict: v}
}

// ended is the end of a job whose main container ended.
func (j *carrier) ended() *end {
	s := j.status
	if result, ok := workerResults[s.ExitCode]; ok {
		return &end{result: result}
	}
	failure := "ended"
	switch {
	case s.OOMKilled:
		failure = "oom"
	case s.Report.Reason != "":
		failure = "agent"
	}
	text := s.Reason // It includes the agent's reason.
	switch {
	case text != "":
	case s.Report.Reason != "":
		text = "brigada's agent failed: " + s.Report.Reason
	case s.OOMKilled:
		text = fmt.Sprintf("The job ran out of memory. Its limit is %d MiB.", s.Size.MemoryLimit>>20)
	default:
		text = fmt.Sprintf("The job's pod ended without a result, exit code %d.", s.ExitCode)
	}
	return j.failed(failure, text)
}

// finish reports the job's end if nobody else has, and cleans up. It only goes on while ctx lives.
func (j *carrier) finish(ctx context.Context, e *end) {
	reported := true
	if e.conclusion != "" && !j.rec.Verdict.Reported {
		limited, cancel := context.WithTimeout(ctx, completeLimit)
		err := retry(limited, j.log, "complete the job", func(ctx context.Context) error {
			return j.taker.Complete(ctx, &j.rec.Job, e.conclusion, e.Text)
		})
		cancel()
		switch {
		case ctx.Err() != nil:
			return
		case errors.Is(err, ErrJobGone) && e.result == resultFailed:
			e.result = resultUnknown // The Worker may have completed it.
		case err != nil && !errors.Is(err, ErrJobGone):
			j.log.Error("gave up completing the job", "error", err)
			reported = false
		case err == nil && e.conclusion == Failed:
			// After a restart the forge would only say that the job is over, not why.
			j.rec.Verdict = e.Verdict
			j.rec.Verdict.Reported = true
			if err := j.c.store.SaveJob(ctx, j.rec); err != nil {
				j.log.Warn("failed to save the job's verdict", "error", err)
			}
		}
	}
	j.log.Info("job ended", "result", e.result, "text", e.Text)

	if j.ran() { // E7
		j.awaitMeter(ctx)
		if ctx.Err() != nil {
			return
		}
		s := j.status
		j.c.sizer.Record(j.rec.Key, Usage{EndedAt: s.EndedAt, Size: j.rec.Size, MemoryLimit: s.Size.MemoryLimit,
			OOMKilled: s.OOMKilled, Meter: s.Meter})
	}
	_ = j.retry(ctx, "delete the pod", j.c.executor.Delete)
	// ErrTakerBusy is no obstacle here: the registration disappears once the forge gives up the job.
	if reported {
		j.forget(ctx, e)
		_ = j.closeTaker(ctx)
		_ = j.retry(ctx, "delete the taker's state", j.c.store.DeleteTaker)
	} else {
		// The forge would still give the job to this taker. With the job record gone first, a controller that
		// restarts in between would run the job again.
		_ = j.closeTaker(ctx)
		_ = j.retry(ctx, "delete the taker's state", j.c.store.DeleteTaker)
		j.forget(ctx, e)
	}
	if ctx.Err() == nil {
		j.c.metrics.jobInfo.DeleteLabelValues(j.repo.name, j.name, j.rec.Key.Workflow, j.rec.Key.Job, j.rec.RunID)
	}
}

// forget deletes the job record and only then counts the job, since a restarted controller finishes, and counts, every
// job that still has one.
func (j *carrier) forget(ctx context.Context, e *end) {
	if j.retry(ctx, "delete the job record", j.c.store.DeleteJob) == nil {
		j.c.metrics.jobEnded(j, e)
	}
}

// ran reports whether the main container is known to have run and ended. The one on a lost node is not.
func (j *carrier) ran() bool { return !j.status.StartedAt.IsZero() && !j.status.EndedAt.IsZero() }

// awaitMeter waits for the usage sidecar's message.
func (j *carrier) awaitMeter(ctx context.Context) {
	limit := time.After(meterLimit)
	for !j.status.MeterDone {
		select {
		case <-ctx.Done():
			return
		case <-limit:
			return
		case s, ok := <-j.statuses:
			if !ok || s.EndedAt.IsZero() {
				return
			}
			j.status = s
		}
	}
}
