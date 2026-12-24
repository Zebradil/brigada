package core

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

type metrics struct {
	demand, maxJobs, takers, jobs, jobInfo *prometheus.GaugeVec
	versionMismatch                        prometheus.Gauge
	completed, failures                    *prometheus.CounterVec
	startSeconds, jobSeconds               *prometheus.HistogramVec
}

func newMetrics(reg prometheus.Registerer) *metrics {
	f := promauto.With(reg)
	gauge := func(name, help string, labels ...string) *prometheus.GaugeVec {
		return f.NewGaugeVec(prometheus.GaugeOpts{Name: name, Help: help}, append([]string{"repository"}, labels...))
	}
	counter := func(name, help string, labels ...string) *prometheus.CounterVec {
		return f.NewCounterVec(prometheus.CounterOpts{Name: name, Help: help}, append([]string{"repository"}, labels...))
	}
	histogram := func(name, help string, buckets []float64, labels ...string) *prometheus.HistogramVec {
		return f.NewHistogramVec(prometheus.HistogramOpts{Name: name, Help: help, Buckets: buckets},
			append([]string{"repository"}, labels...))
	}
	return &metrics{
		demand:  gauge("brigada_demand", "Jobs assigned to the repository's scale set that are not over."),
		maxJobs: gauge("brigada_max_jobs", "Most takers and jobs the repository may have at a time."),
		takers:  gauge("brigada_takers", "Takers by state: idle without a job, busy with one.", "state"),
		jobs: gauge("brigada_jobs",
			"Acquired jobs by phase: waiting until the job's container started, then running until clean-up.", "phase"),
		jobInfo: gauge("brigada_job_info", "1 for every job from its acquisition to the end of its clean-up.",
			"pod", "workflow", "job", "run_id"),
		versionMismatch: f.NewGauge(prometheus.GaugeOpts{Name: "brigada_runner_version_mismatch",
			Help: "1 when the forge rejected the configured runnerVersion, or when the Worker of the last finished job had " +
				"another version."}),
		completed: counter("brigada_jobs_completed_total",
			"Finished jobs by result: succeeded, failed, canceled, skipped, abandoned, or unknown when the forge had "+
				"ended the job before brigada learned its result.", "workflow", "job", "result"),
		failures: counter("brigada_job_infrastructure_failures_total",
			"Jobs that brigada had to complete as failed. Reasons: oom (the main container ran out of memory), deleted "+
				"(the pod disappeared), start_timeout (the pod did not start in time), agent (the agent reported a "+
				"failure), ended (any other end of the pod, such as an eviction).", "reason"),
		startSeconds: histogram("brigada_job_start_duration_seconds",
			"Time from a job's acquisition to the start of its container.",
			[]float64{1, 2, 5, 10, 20, 30, 60, 120, 300, 600, 1200}),
		jobSeconds: histogram("brigada_job_duration_seconds", "Time a job's container ran.",
			[]float64{10, 30, 60, 120, 300, 600, 1200, 1800, 3600, 7200, 14400, 21600}, "workflow", "result"),
	}
}

func (m *metrics) jobEnded(j *carrier, e *end) {
	repository, key, s := j.repo.name, j.rec.Key, j.status
	m.completed.WithLabelValues(repository, key.Workflow, key.Job, e.result).Inc()
	if e.Failure != "" && e.result == resultFailed {
		m.failures.WithLabelValues(repository, e.Failure).Inc()
	}
	if !j.ran() {
		return
	}
	m.jobSeconds.WithLabelValues(repository, key.Workflow, e.result).Observe(s.EndedAt.Sub(s.StartedAt).Seconds())
	if v := s.Report.WorkerVersion; v != "" { // C5
		m.versionMismatch.Set(0)
		if v != j.c.cfg.RunnerVersion {
			m.versionMismatch.Set(1)
			j.log.Warn("the Worker's version differs from runnerVersion", "worker", v, "runnerVersion", j.c.cfg.RunnerVersion)
		}
	}
}
