// Package core carries jobs from a forge to an executor and back. It knows neither GitHub nor Kubernetes: everything
// outside comes through the interfaces in this file.
package core

import (
	"context"
	"errors"
	"time"
)

var (
	// ErrJobGone: the forge no longer knows the job, because it is over.
	ErrJobGone = errors.New("job is over on the forge")
	// ErrTakerGone: the forge no longer knows the taker. It cannot be used again.
	ErrTakerGone = errors.New("taker is gone")
	// ErrTakerBusy: the taker cannot be closed because it has been given a job.
	ErrTakerBusy = errors.New("taker has a job")
	// ErrRefused: the executor has certainly not created the pod.
	ErrRefused = errors.New("pod was refused")
)

// Key identifies a job across runs, spelled as the forge does.
type Key struct {
	Repository string // owner/name
	Workflow   string // path of the workflow file that defines the job, without a ref
	Job        string // display name
}

// Job is one acquired job.
type Job struct {
	Name    string // the unit's name: also the taker's and the pod's
	Key     Key
	RunID   string
	Expires time.Time // from then on nothing can be reported to the forge
	// Files are what the agent in the pod needs. Core does not look into them.
	Files map[string][]byte
}

// Conclusion is what core itself reports for a job that its Worker did not complete.
type Conclusion string

const (
	Failed   Conclusion = "failed"
	Canceled Conclusion = "canceled"
)

// Forge finds and takes jobs. Its methods are safe for concurrent use.
type Forge interface {
	// WatchDemand calls fn with the repository's demand, first the current one and then at every change, until ctx
	// ends. It handles its own errors and reports maxJobs as the capacity.
	WatchDemand(ctx context.Context, repository string, maxJobs int, fn func(demand int))
	// Taker returns a taker that starts from state; nil state makes a new one. It does no I/O.
	Taker(repository, name string, state []byte) (Taker, error)
}

// SaveFunc persists a taker's state. The taker goes on only after it returned nil.
type SaveFunc func(ctx context.Context, state []byte) error

// Taker takes one job. Its methods are safe for concurrent use, except that Take and WaitCancel never run together.
type Taker interface {
	// Take continues from the taker's state until it has acquired a job. It returns ErrTakerGone when the taker has to
	// be replaced, and ctx's error when ctx ends; Take may be called again after that.
	Take(ctx context.Context, save SaveFunc) (*Job, error)
	// WaitCancel polls until the forge cancels the job and returns the time the job has left to end. It returns
	// ErrTakerGone when no cancel can arrive any more.
	WaitCancel(ctx context.Context, save SaveFunc) (time.Duration, error)
	// Renew extends the job's lock once, or returns ErrJobGone.
	Renew(ctx context.Context, job *Job) error
	// Complete ends the job on the forge with one annotation, if text is not empty. It returns ErrJobGone when the job
	// was over already.
	Complete(ctx context.Context, job *Job, c Conclusion, text string) error
	// Close ends the session and the registration; objects already gone are no error. It returns ErrTakerBusy when the
	// forge has given the taker a job that is not over.
	Close(ctx context.Context) error
}

// Size is what a job's main container gets.
type Size struct {
	CPU           float64 // requested cores
	MemoryRequest int64   // bytes
	MemoryLimit   int64   // bytes
	Reason        string  // history, matrix, oom or default
}

// Phase is a job pod's state, reduced to what core decides on.
type Phase string

const (
	Missing Phase = "missing" // no such pod
	Waiting Phase = "waiting" // the main container has not started
	Running Phase = "running"
	// Ended: the main container ended, or it never will start. Also when the pod's deletion is overdue, since its node
	// is lost then.
	Ended Phase = "ended"
)

// Status is a snapshot of a job pod.
type Status struct {
	Phase Phase
	// Reason is one line for people: why the pod waits, or how it ended.
	Reason    string
	ExitCode  int // of the main container; -1 when it left none
	OOMKilled bool
	StartedAt time.Time // of the main container
	EndedAt   time.Time
	Size      Size   // as applied; Reason is empty
	Report    Report // the agent's termination message
}

// Report is the agent's termination message.
type Report struct {
	V             int    `json:"v"`
	WorkerExit    int    `json:"worker_exit"`
	WorkerVersion string `json:"worker_version,omitempty"`
	Reason        string `json:"reason,omitempty"`
	// Usage is zero when the agent could not measure it, and when an OOM kill took the agent along.
	Usage Measurement `json:"usage,omitzero"`
}

// Measurement is what the main container used while the Worker ran.
type Measurement struct {
	EndedAt            time.Time `json:"ended_at"`
	Duration           float64   `json:"duration_s"`
	WorkingSetMax      uint64    `json:"working_set_max_bytes"`
	MemoryPeak         uint64    `json:"memory_peak_bytes"` // with the page cache
	CPU                float64   `json:"cpu_s"`
	MemoryPressureFull float64   `json:"memory_pressure_full_s"`
	CPUPressureSome    float64   `json:"cpu_pressure_some_s"`
}

// Executor runs jobs in pods.
type Executor interface {
	// Start creates the job's pod. A pod of that name that exists already is success. The error wraps ErrRefused only
	// when it is certain that there is no pod, as with an exceeded quota; after any other error there may be one, and
	// the job fails unless that pod shows up.
	Start(ctx context.Context, job *Job, size Size) error
	// Watch sends the pod's status, first the current one and then every change, until ctx ends; then it closes the
	// channel. The first status is read fresh; nothing is sent while it cannot be read. A slow reader gets only the
	// latest status. A pod being deleted keeps its phase until it is gone.
	Watch(ctx context.Context, name string) <-chan Status
	// Cancel tells the agent to cancel the job within timeout.
	Cancel(ctx context.Context, name string, timeout time.Duration) error
	// Delete deletes the pod with its own grace period. A missing pod is success.
	Delete(ctx context.Context, name string) error
}

// TakerRecord is a taker's saved state. State is a secret.
type TakerRecord struct {
	Name       string
	Repository string
	State      []byte
}

// JobRecord is a job's saved state. Job.Files are secret.
type JobRecord struct {
	Job
	Acquired time.Time
	Size     Size
	Started  bool // set before the pod is created
	// Canceled and CancelTimeout are set when the forge has cancelled the job.
	Canceled      time.Time
	CancelTimeout time.Duration
	// Verdict is set before core deletes the pod of a job it fails, and when it has reported the failure, so that a
	// restarted controller reports and counts the same.
	Verdict Verdict
}

// Verdict is why core fails a job that its Worker did not complete.
type Verdict struct {
	Failure string `json:"failure"` // for the metrics, one of a few words
	Text    string `json:"text"`    // for the annotation
	// Reported: the forge has accepted it, so the job is over.
	Reported bool `json:"reported"`
}

// Listing is everything the cluster holds.
type Listing struct {
	Takers []TakerRecord
	Jobs   []JobRecord
	Pods   []string
}

// Store keeps the state a restarted controller needs. Saving replaces, deleting a missing object is success.
type Store interface {
	SaveTaker(ctx context.Context, r TakerRecord) error
	SaveJob(ctx context.Context, r JobRecord) error
	DeleteTaker(ctx context.Context, name string) error
	DeleteJob(ctx context.Context, name string) error
	List(ctx context.Context) (Listing, error)
}

// Usage is what a finished job used.
type Usage struct {
	EndedAt     time.Time
	Size        Size // recommended at the start
	MemoryLimit int64
	OOMKilled   bool
	Measured    Measurement // zero without one
}

// Sizer chooses sizes and learns from finished jobs.
type Sizer interface {
	// Size always answers, within about 2 seconds.
	Size(ctx context.Context, k Key) Size
	// Record queues the usage of a finished job and returns at once.
	Record(k Key, u Usage)
}
