// Package sizing chooses the size of a job from the usage of its past runs and records the usage of finished ones. The
// history is the ci_job_* series in a Prometheus-compatible database.
package sizing

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/zebradil/brigada/internal/core"
)

const (
	historyRange = "30d"
	queryTimeout = 2 * time.Second
	writeTimeout = 10 * time.Second
	lastTimeout  = 5 * time.Second
	retryEvery   = 30 * time.Second
	maxRetries   = 20
	maxUnsent    = 1000
)

// Config configures a Sizer.
type Config struct {
	HistoryURL string // base of the Prometheus API; empty: every job gets the default
	ImportURL  string // takes the Prometheus text format; empty: usage is only logged
	// DefaultCPU (cores) and DefaultMemory (bytes, request and limit) are for jobs without history.
	DefaultCPU    float64
	DefaultMemory int64
	// MemoryLimitByRepository replaces DefaultMemory. Keys are owner/name in any case.
	MemoryLimitByRepository map[string]int64
	MemoryCap               int64 // highest limit that history can lead to; 0: 9 GiB
	// MemoryFactor times the highest working set of past runs is a job's limit, at least 1. After an OOM kill it is
	// OOMFactor, above 1, times the limit that killed the job. 0: the default.
	MemoryFactor, OOMFactor float64
}

// Sizer implements core.Sizer.
type Sizer struct {
	history, importURL string
	def                core.Size
	limits             map[string]int64 // by lower-case repository
	rule               rule
	log                *slog.Logger
	http               *http.Client
	importHTTP         *http.Client // does not follow redirects

	wake   chan struct{}
	mu     sync.Mutex
	unsent []*usage // oldest first
}

var _ core.Sizer = (*Sizer)(nil)

// usage is a finished job's samples on their way to the import endpoint.
type usage struct {
	key   key
	at    time.Time
	body  []byte
	tries int // only touched by Run
}

// New checks the configured sizes. Run has to run for usage to be written.
func New(c Config, log *slog.Logger, client *http.Client) (*Sizer, error) {
	if !(c.DefaultCPU > 0) || math.IsInf(c.DefaultCPU, 1) || c.DefaultMemory <= 0 {
		return nil, errors.New("default size: CPU and memory must be above zero")
	}
	if c.MemoryCap < 0 {
		return nil, errors.New("memory cap must not be negative")
	}
	if c.MemoryCap == 0 {
		c.MemoryCap = memCap
	}
	if c.MemoryFactor == 0 {
		c.MemoryFactor = DefaultMemoryFactor
	}
	if c.OOMFactor == 0 {
		c.OOMFactor = DefaultOOMFactor
	}
	if !(c.MemoryFactor >= 1) || math.IsInf(c.MemoryFactor, 1) {
		return nil, errors.New("memory factor must be at least 1")
	}
	if !(c.OOMFactor > 1) || math.IsInf(c.OOMFactor, 1) {
		return nil, errors.New("OOM factor must be above 1")
	}
	limits := map[string]int64{}
	for repo, limit := range c.MemoryLimitByRepository {
		owner, name, _ := strings.Cut(repo, "/")
		if owner == "" || name == "" || strings.Contains(name, "/") || limit <= 0 {
			return nil, fmt.Errorf("memory limit of repository %q: want owner/name and a limit above zero", repo)
		}
		lower := strings.ToLower(repo)
		if _, ok := limits[lower]; ok {
			return nil, fmt.Errorf("memory limit of repository %q is set twice", lower)
		}
		limits[lower] = limit
	}
	// Whole millicores, rounded up; the subtrahend absorbs float errors such as 0.07*1000 > 70.
	cpu := max(math.Ceil(c.DefaultCPU*1000-1e-6), 1) / 1000
	// A followed redirect turns the POST into a GET, whose success says nothing about the samples.
	importHTTP := *client
	importHTTP.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &Sizer{history: strings.TrimRight(c.HistoryURL, "/"), importURL: c.ImportURL,
		def:    core.Size{CPU: cpu, MemoryRequest: c.DefaultMemory, MemoryLimit: c.DefaultMemory, Reason: byDefault},
		limits: limits, rule: rule{c.MemoryFactor, c.OOMFactor, c.MemoryCap}, log: log, http: client, importHTTP: &importHTTP,
		wake: make(chan struct{}, 1)}, nil
}

func (s *Sizer) defaultFor(repo string) core.Size {
	d := s.def
	if limit, ok := s.limits[repo]; ok {
		d.MemoryRequest, d.MemoryLimit = limit, limit
	}
	return d
}

// Size implements core.Sizer.
func (s *Sizer) Size(ctx context.Context, ck core.Key) core.Size {
	start := time.Now()
	k := jobKey(ck)
	def := s.defaultFor(k.repo)
	log := s.logger(k)
	var exact, legs []run
	if s.history != "" {
		var err error
		if exact, legs, err = s.runs(ctx, k); err != nil {
			log = log.With("history_error", err.Error())
		}
	}
	rec := recommend(exact, legs, def, s.rule)
	// A limit of zero comes from complete runs that lack their memory sample.
	if rec.MemoryLimit <= 0 {
		rec.Size = def
	}
	log.Info("job size", "reason", rec.Reason, "runs", rec.runs, "memory_limit_bytes", rec.MemoryLimit,
		"memory_request_bytes", rec.MemoryRequest, "cpu_request", rec.CPU, "history_ws_max_bytes", rec.histMax,
		"oom_bump_bytes", rec.oomBump, "default_memory_limit_bytes", def.MemoryLimit,
		"duration_ms", time.Since(start).Milliseconds())
	return rec.Size
}

func (s *Sizer) logger(k key) *slog.Logger {
	return s.log.With("repo", k.repo, "workflow", k.workflow, "job", k.job)
}

func (s *Sizer) runs(ctx context.Context, k key) (exact, legs []run, err error) {
	q := fmt.Sprintf(`{__name__=~"ci_job_(memory_working_set_max_bytes|memory_limit_bytes|cpu_seconds|`+
		`duration_seconds|oom_killed|record_complete)",repo=%s,workflow=%s,job=~%s}[%s]`,
		strconv.Quote(k.repo), strconv.Quote(k.workflow), strconv.Quote(k.legsPattern()), historyRange)
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.history+"/api/v1/query?query="+url.QueryEscape(q), nil)
	if err != nil {
		return nil, nil, errors.New("query: invalid history URL")
	}
	resp, err := s.http.Do(req)
	if err != nil {
		return nil, nil, fmt.Errorf("query: %w", loggable(err))
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return nil, nil, fmt.Errorf("query: HTTP %d", resp.StatusCode)
	}
	var body struct {
		Status string
		Data   struct {
			Result []struct {
				Metric map[string]string
				Values [][2]any
			}
		}
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return nil, nil, fmt.Errorf("query: %w", loggable(err))
	}
	if body.Status != "success" {
		return nil, nil, errors.New("query: the answer is not a success")
	}
	type id struct {
		job string
		ts  float64
	}
	byRun := map[id]*run{}
	for _, series := range body.Data.Result {
		for _, v := range series.Values {
			ts, _ := v[0].(float64)
			str, _ := v[1].(string)
			val, err := strconv.ParseFloat(str, 64)
			// ParseFloat accepts "NaN" and "Inf"; neither is a usable sample.
			if err != nil || math.IsNaN(val) || math.IsInf(val, 0) {
				continue
			}
			i := id{series.Metric["job"], ts}
			r := byRun[i]
			if r == nil {
				r = &run{job: i.job, at: time.UnixMilli(int64(ts * 1000))}
				byRun[i] = r
			}
			switch series.Metric["__name__"] {
			case "ci_job_memory_working_set_max_bytes":
				r.ws = val
			case "ci_job_memory_limit_bytes":
				r.limit = val
			case "ci_job_cpu_seconds":
				r.cpu = val
			case "ci_job_duration_seconds":
				r.dur = val
			case "ci_job_oom_killed":
				r.oom = val == 1
			case "ci_job_record_complete":
				r.complete = val == 1
			}
		}
	}
	for _, r := range byRun {
		legs = append(legs, *r)
		if r.job == k.job {
			exact = append(exact, *r)
		}
	}
	return exact, legs, nil
}

// loggable reduces an error of an HTTP call to a network error or timeout. Others may quote a URL, with its query or
// credentials, or the answer.
func loggable(err error) error {
	// A url.Error is a net.Error itself, so look below it.
	if e, ok := errors.AsType[*url.Error](err); ok {
		err = e.Err
	}
	if e, ok := errors.AsType[net.Error](err); ok {
		return e
	}
	return errors.New("no valid answer")
}

// Record implements core.Sizer.
func (s *Sizer) Record(ck core.Key, u core.Usage) {
	k := jobKey(ck)
	m := u.Measured
	complete := !m.EndedAt.IsZero()
	limit := u.MemoryLimit
	if limit == 0 {
		limit = u.Size.MemoryLimit // the pod left no status, but this is what it was created with
	}
	// shortcut: whole seconds, so two unmeasured runs of one key that end in the same second merge into one run of the
	// history; upgrade if such runs show up.
	at := u.EndedAt
	if complete {
		at = m.EndedAt
	}
	if at.IsZero() {
		at = time.Now()
	}
	samples := map[string]float64{
		"ci_job_memory_limit_bytes": float64(limit),
		"ci_job_oom_killed":         b2f(u.OOMKilled),
		"ci_job_record_complete":    b2f(complete),
	}
	if complete {
		samples["ci_job_memory_working_set_max_bytes"] = float64(m.WorkingSetMax)
		samples["ci_job_memory_peak_bytes"] = float64(m.MemoryPeak)
		samples["ci_job_cpu_seconds"] = m.CPU
		samples["ci_job_duration_seconds"] = m.Duration
		samples["ci_job_memory_pressure_full_seconds"] = m.MemoryPressureFull
		samples["ci_job_cpu_pressure_some_seconds"] = m.CPUPressureSome
	}
	if u.Size.MemoryLimit > 0 {
		samples["ci_job_recommended_memory_limit_bytes"] = float64(u.Size.MemoryLimit)
		samples["ci_job_recommended_cpu_request"] = u.Size.CPU
		// An OOM kill is known from the pod's status alone, measured or not.
		if complete || u.OOMKilled {
			samples["ci_job_recommendation_exceeded"] =
				b2f(exceeded(float64(m.WorkingSetMax), float64(u.Size.MemoryLimit), float64(limit), u.OOMKilled))
		}
	}
	s.logger(k).Info("job usage", "at", at.UTC(), "reason", u.Size.Reason, "samples", samples)
	if s.importURL == "" {
		return
	}
	s.mu.Lock()
	full := len(s.unsent) >= maxUnsent
	if full {
		s.unsent = s.unsent[1:]
	}
	s.unsent = append(s.unsent, &usage{key: k, at: at, body: exposition(k, at, samples)})
	s.mu.Unlock()
	if full {
		s.log.Warn("too much job usage waits to be written, dropped the oldest")
	}
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// exceeded reports whether the run would have outgrown the recommended limit. An OOM kill caps the measured working set
// at the applied limit, so a kill at a limit no lower than the recommendation counts too.
func exceeded(ws, recommended, applied float64, oom bool) bool {
	return ws > recommended || (oom && recommended <= applied)
}

func b2f(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

var labelValue = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)

// exposition renders samples in the Prometheus text format with one timestamp.
func exposition(k key, at time.Time, samples map[string]float64) []byte {
	var b bytes.Buffer
	labels := fmt.Sprintf(`{repo="%s",workflow="%s",job="%s"}`,
		labelValue.Replace(k.repo), labelValue.Replace(k.workflow), labelValue.Replace(k.job))
	for name, v := range samples {
		fmt.Fprintf(&b, "%s%s %s %d\n", name, labels, strconv.FormatFloat(v, 'f', -1, 64), at.UnixMilli())
	}
	return b.Bytes()
}

// Run writes recorded usage until ctx ends, and then tries once more for a short time. What is recorded after that is
// not written, so ctx should end after the last Record.
func (s *Sizer) Run(ctx context.Context) {
	tick := time.NewTicker(retryEvery)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			last, cancel := context.WithTimeout(context.WithoutCancel(ctx), lastTimeout)
			defer cancel()
			s.flush(last, false)
			if n := len(s.waiting()); n > 0 {
				s.log.Error("job usage was not written", "count", n)
			}
			return
		case <-s.wake:
			s.flush(ctx, true)
		case <-tick.C:
			s.flush(ctx, false)
		}
	}
}

// flush tries once to write what waits, or only what was never tried.
func (s *Sizer) flush(ctx context.Context, onlyNew bool) {
	for _, u := range s.waiting() {
		if onlyNew && u.tries > 0 {
			continue
		}
		err := s.send(ctx, u)
		// Without an answer the endpoint is likely down for the rest too, and each attempt can take the whole write
		// timeout. A rejection may concern this one only.
		if _, rejected := errors.AsType[statusError](err); err != nil && !rejected {
			return
		}
	}
}

func (s *Sizer) waiting() []*usage {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.unsent)
}

// send tries to write u once and takes it out of the queue when it is written or out of retries.
func (s *Sizer) send(ctx context.Context, u *usage) error {
	err := s.write(ctx, u.body)
	if err != nil && ctx.Err() != nil {
		return err // says nothing about the endpoint
	}
	u.tries++
	if err == nil || u.tries > maxRetries {
		s.mu.Lock()
		s.unsent = slices.DeleteFunc(s.unsent, func(o *usage) bool { return o == u })
		s.mu.Unlock()
	}
	log := s.logger(u.key).With("at", u.at.UTC(), "tries", u.tries)
	switch {
	case err != nil && u.tries > maxRetries:
		log.Error("job usage dropped", "error", err.Error())
	case err != nil:
		log.Warn("job usage not written, will retry", "error", err.Error())
	case u.tries > 1:
		log.Info("job usage written after a retry")
	}
	return err
}

// statusError is an unsuccessful answer of the import endpoint.
type statusError int

func (e statusError) Error() string { return fmt.Sprintf("import: HTTP %d", int(e)) }

func (s *Sizer) write(ctx context.Context, body []byte) error {
	ctx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.importURL, bytes.NewReader(body))
	if err != nil {
		return errors.New("import: invalid import URL")
	}
	req.Header.Set("Content-Type", "text/plain")
	resp, err := s.importHTTP.Do(req)
	if err != nil {
		return fmt.Errorf("import: %w", loggable(err))
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return statusError(resp.StatusCode)
	}
	return nil
}
