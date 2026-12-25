// Package agent is brigada's side of a job pod: it keeps the job's lock, runs GitHub's stock Worker, passes on cancels
// and shutdowns, and reports how the Worker ended.
package agent

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/zebradil/brigada/internal/runservice"
)

const (
	renewEvery   = time.Minute
	renewRetry   = 10 * time.Second
	renewTries   = 5 // before the Worker starts
	renewTimeout = 20 * time.Second
	feedTimeout  = 30 * time.Second // also how long the Worker itself waits for its job
	goneTimeout  = 30 * time.Second
	// GitHub gives a cancelled job at least cancelMin; the Worker is killed cancelMargin earlier.
	cancelMin    = time.Minute
	cancelMargin = 15 * time.Second
	// Together at most 5 seconds of the pod's grace period, which the Worker needs to end its steps.
	completeTries   = 2
	completeTimeout = 2 * time.Second // each
	completePause   = time.Second

	neverRan     = -1  // Report.WorkerExit without a Worker
	agentFailed  = 1   // exit code: the job is not completed
	workerFailed = 102 // the Worker's exit code for a job it completed as failed

	shutdownText = "the job's pod was shut down while the job was running: " +
		"it was deleted or evicted, or its node was drained"
)

// Report is the termination message. It has the JSON form of core.Report, which the agent must not import.
type Report struct {
	V             int    `json:"v"`
	WorkerExit    int    `json:"worker_exit"`
	WorkerVersion string `json:"worker_version,omitempty"`
	Reason        string `json:"reason,omitempty"`
	Usage         Usage  `json:"usage,omitzero"`
}

func newReport(workerExit int, reason string) Report {
	return Report{V: 1, WorkerExit: workerExit, Reason: oneLine(reason)}
}

// completedJob tells the exit codes with which the Worker says that it completed the job itself.
func completedJob(workerExit int) bool { return workerExit >= 100 && workerExit <= 105 }

// oneLine makes s fit for a termination message, which the kubelet cuts at 4096 bytes.
func oneLine(s string) string {
	s = strings.Join(strings.Fields(strings.ToValidUTF8(s, "?")), " ")
	return strings.ToValidUTF8(s[:min(len(s), 500)], "")
}

// cause returns the innermost error, for a DNS error without the host. The rest quotes URLs, paths and host names,
// which may be environment values.
func cause(err error) string {
	for errors.Unwrap(err) != nil {
		err = errors.Unwrap(err)
	}
	if dns, ok := errors.AsType[*net.DNSError](err); ok {
		return dns.Err
	}
	return err.Error()
}

// Run runs the job that the environment describes and returns the exit code of the process. version is brigada's own.
func Run(version string) int {
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGTERM, syscall.SIGINT)

	root := cmp.Or(os.Getenv("RUNNER_ROOT"), "/home/runner")
	var r Report
	exit := agentFailed
	if a, err := load(log, signals, root, version); err != nil {
		r = newReport(neverRan, err.Error())
	} else {
		r, exit = a.run(context.Background())
	}
	if r.WorkerExit != neverRan {
		r.WorkerVersion = workerVersion(filepath.Join(root, "_diag"))
	}
	log.Info("job ended", "exit_code", exit, "worker_exit", r.WorkerExit, "worker_version", r.WorkerVersion,
		"reason", r.Reason)
	b, err := json.Marshal(r)
	if err == nil {
		err = os.WriteFile(cmp.Or(os.Getenv("BRIGADA_TERMINATION_LOG"), "/dev/termination-log"), b, 0o644)
	}
	if err != nil {
		log.Error("could not write the termination message", "error", cause(err))
	}
	return exit
}

// newClient returns a client that opens a connection per request: a reused one that has died silently would fail every
// renewal until the lock is lost.
func newClient() *http.Client {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.DisableKeepAlives = true
	return &http.Client{Timeout: renewTimeout, Transport: t}
}

// load takes the job's files and writes the Worker's settings. Its errors are fit for the termination message.
func load(log *slog.Logger, signals <-chan os.Signal, root, version string) (*agent, error) {
	dir := cmp.Or(os.Getenv("BRIGADA_JOB_DIR"), "/brigada/job/files")
	message, settings := filepath.Join(dir, runservice.MessageFile), filepath.Join(dir, runservice.RunnerFile)
	raw, err := os.ReadFile(message)
	if err != nil {
		return nil, errors.New("could not read the job message: " + cause(err))
	}
	runner, err := os.ReadFile(settings)
	if err != nil {
		return nil, errors.New("could not read the runner settings: " + cause(err))
	}
	// Steps must not find the message: it holds the job token and all secrets.
	for _, f := range []string{message, settings} {
		if err := os.Remove(f); err != nil {
			return nil, errors.New("could not delete the job files: " + cause(err))
		}
	}
	msg, err := runservice.Parse(raw)
	if err != nil {
		return nil, err
	}
	err = os.MkdirAll(root, 0o755)
	if err == nil {
		err = os.WriteFile(filepath.Join(root, ".runner"), runner, 0o600)
	}
	if err != nil {
		return nil, errors.New("could not write the runner settings: " + cause(err))
	}
	var named struct{ AgentName string }
	_ = json.Unmarshal(runner, &named) // the Worker judges the file
	if err := writeSetupInfo(root, version, named.AgentName, msg.RunnerGroup); err != nil {
		log.Warn("could not write the setup info", "error", cause(err))
	}
	client := newClient()
	worker := cmp.Or(os.Getenv("BRIGADA_WORKER"), "/home/runner/bin/Runner.Worker")
	return &agent{
		log:        log,
		job:        utf16LE(raw),
		cancelFile: cmp.Or(os.Getenv("BRIGADA_CANCEL_FILE"), "/brigada/control/cancel"),
		cgroup:     cmp.Or(os.Getenv("BRIGADA_CGROUP"), "/sys/fs/cgroup"),
		signals:    signals,
		renew: func(ctx context.Context) error {
			_, err := msg.Renew(ctx, client)
			return err
		},
		complete: func(ctx context.Context) error { return msg.Complete(ctx, client, "failed", shutdownText) },
		start:    func() (*process, error) { return startWorker(worker, workerEnv(os.Environ(), root), os.Getpid() == 1) },
	}, nil
}

type agent struct {
	log        *slog.Logger
	job        []byte // as the Worker reads it
	cancelFile string
	cgroup     string // the container's own
	signals    <-chan os.Signal
	renew      func(context.Context) error
	complete   func(context.Context) error // as failed, with shutdownText
	start      func() (*process, error)

	cancelProblem string // logged last
}

// run returns the report and the exit code of the process.
func (a *agent) run(ctx context.Context) (report Report, exit int) {
	poll := time.NewTicker(time.Second)
	defer poll.Stop()
	if reason := a.takeLock(ctx, poll.C); reason != "" {
		return newReport(neverRan, reason), agentFailed
	}
	measured := a.measure()
	w, err := a.start()
	if err != nil {
		measured()
		return newReport(neverRan, "could not start the Worker: "+cause(err)), agentFailed
	}
	a.log.Info("Worker started")

	var wg sync.WaitGroup
	defer wg.Wait()
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	control := make(chan uint32, 1)
	defer close(control)
	defer w.in.Close() // ends a write the Worker did not read
	fed, gone := make(chan struct{}), make(chan struct{})
	wg.Go(func() { a.feed(w.in, fed, control) })
	renewing, stopRenewing := context.WithCancel(ctx)
	defer stopRenewing()
	wg.Go(func() { a.keepLock(renewing, gone) })
	var usage Usage
	defer func() { report.Usage = usage }()

	// The Worker reads a single frame after its job, so only the first one counts.
	sent := false
	send := func(typ uint32) {
		if !sent {
			sent = true
			a.log.Info("sending a control frame to the Worker", "type", typ)
			control <- typ
		}
	}
	killed := "" // why the agent killed the Worker
	kill := func(reason string) {
		a.log.Warn("killing the Worker", "reason", reason)
		killed = cmp.Or(killed, reason)
		w.kill()
	}
	feedLimit := time.After(feedTimeout)
	var limit <-chan time.Time
	var limitAt time.Time
	var limitReason string
	killAfter := func(d time.Duration, reason string) {
		if at := time.Now().Add(d); limit == nil || at.Before(limitAt) {
			limit, limitAt, limitReason = time.After(d), at, reason
		}
	}
	cancelled := false
	checkCancel := func() {
		if cancelled {
			return
		}
		var timeout time.Duration
		if timeout, cancelled = a.cancelTimeout(); cancelled {
			send(cancelRequest)
			killAfter(max(timeout, cancelMin)-cancelMargin, "the Worker did not end within the cancel timeout")
		}
	}
	var completion chan error // open while the agent completes the job
	completed := false
	end := func(code int) (Report, int) {
		usage = measured() // first, since the completion can take seconds
		if completion != nil && !completedJob(code) {
			completed = <-completion == nil
		}
		switch {
		case completed:
			return newReport(code, shutdownText), workerFailed
		case completedJob(code):
			return newReport(code, ""), code
		}
		return newReport(code, cmp.Or(killed, "the Worker exited with code "+strconv.Itoa(code))), agentFailed
	}
	for {
		// From the signal on, the job ends as shut down: a cancel, or a renewal that finds the job over because the agent
		// just completed it, counts only after a failed completion.
		ticks, over := poll.C, gone
		if completion != nil || completed {
			ticks, over = nil, nil
		}
		select {
		case code := <-w.exited:
			return end(code)
		case <-ticks:
			checkCancel()
		case <-a.signals:
			select {
			case code := <-w.exited: // before the signal or together with it
				return end(code)
			default:
			}
			if completion == nil && !completed {
				checkCancel() // a cancel written before the signal decides what the job ends as
			}
			if completion == nil && !sent {
				// The annotation has to come with the first completion, and the Worker's has none.
				completion = make(chan error, 1)
				wg.Go(func() { completion <- a.completeShutDown(ctx) })
			}
		case err := <-completion:
			completion = nil
			if completed = err == nil; completed {
				a.log.Info("completed the job as failed", "reason", shutdownText)
				stopRenewing()
			} else {
				a.log.Warn("could not complete the job, leaving it to the Worker", "error", cause(err))
			}
			send(runnerShutdown)
		case <-over:
			gone = nil
			send(cancelRequest)
			killAfter(goneTimeout, "the job was over on GitHub and the Worker did not end")
		case <-fed:
			fed, feedLimit = nil, nil
		case <-feedLimit:
			kill("the Worker did not take its job within 30 seconds")
		case <-limit:
			kill(limitReason)
		}
	}
}

// completeShutDown completes the job as failed, because the pod is being shut down.
func (a *agent) completeShutDown(ctx context.Context) error {
	for try := 1; ; try++ {
		attempt, stop := context.WithTimeout(ctx, completeTimeout)
		err := a.complete(attempt)
		stop()
		if err == nil || errors.Is(err, runservice.ErrNotFound) || try == completeTries {
			return err
		}
		a.log.Warn("could not complete the job", "try", try, "error", cause(err))
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(completePause):
		}
	}
}

// takeLock renews the job's lock for the first time and returns why the Worker must not start, if so.
func (a *agent) takeLock(ctx context.Context, poll <-chan time.Time) string {
	var wg sync.WaitGroup
	defer wg.Wait()
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	locked := make(chan error, 1)
	wg.Go(func() { locked <- a.firstRenewal(ctx) })
	for done, reason := false, ""; ; {
		if _, cancelled := a.cancelTimeout(); cancelled {
			return "cancelled before the Worker started"
		}
		if done {
			return reason
		}
		select {
		case err := <-locked:
			done = true
			if err != nil {
				reason = "could not renew the job's lock: " + cause(err)
			}
		case <-a.signals:
			done, reason = true, "shut down before the Worker started"
		case <-poll:
		}
	}
}

func (a *agent) firstRenewal(ctx context.Context) error {
	for try := 1; ; try++ {
		err := a.renew(ctx)
		if err == nil || errors.Is(err, runservice.ErrNotFound) || try == renewTries {
			return err
		}
		a.log.Warn("could not renew the job's lock", "try", try, "error", cause(err))
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(renewRetry):
		}
	}
}

// keepLock renews the job's lock until ctx ends, or closes gone when the job is over.
func (a *agent) keepLock(ctx context.Context, gone chan<- struct{}) {
	wait := renewEvery
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		err := a.renew(ctx)
		switch {
		case err == nil:
			wait = renewEvery
		case ctx.Err() != nil:
			return
		case errors.Is(err, runservice.ErrNotFound):
			a.log.Warn("the job is over on GitHub")
			close(gone)
			return
		default:
			a.log.Warn("could not renew the job's lock", "error", cause(err))
			wait = renewRetry
		}
	}
}

// feed sends the job, closes fed, and then sends the first control frame. A failed write needs no handling: the Worker
// has ended, or feedTimeout ends it.
func (a *agent) feed(w io.Writer, fed chan<- struct{}, control <-chan uint32) {
	err := writeFrame(w, newJobRequest, a.job)
	if err == nil {
		close(fed)
		if typ, ok := <-control; ok {
			err = writeFrame(w, typ, nil)
		}
	}
	if err != nil {
		a.log.Warn("could not write to the Worker", "error", cause(err))
	}
}

// cancelTimeout reads the control file. A text that is no duration still is a cancel, with the shortest timeout.
func (a *agent) cancelTimeout() (time.Duration, bool) {
	b, err := os.ReadFile(a.cancelFile)
	problem := ""
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		problem = cause(err)
	}
	if problem != "" && problem != a.cancelProblem {
		a.log.Warn("could not read the cancel file", "error", problem)
	}
	a.cancelProblem = problem
	text := strings.TrimSpace(string(b))
	if err != nil || text == "" {
		return 0, false
	}
	d, err := time.ParseDuration(text)
	if err != nil {
		a.log.Warn("the cancel file holds no duration")
	}
	return d, true
}
