package github

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
	"uuid"

	"github.com/actions/scaleset"

	"github.com/zebradil/brigada/internal/core"
	"github.com/zebradil/brigada/internal/runservice"
)

// Message types that brigada acts on. It ignores all others.
const (
	jobRequest   = "RunnerJobRequest"
	jobCancel    = "JobCancellation"
	tokenRefresh = "ForceTokenRefresh"
)

// state is what a restarted controller needs to go on with a taker. Each field is saved before the step that needs it.
type state struct {
	Name      string  `json:"name"`
	JIT       string  `json:"jit,omitempty"` // just-in-time configuration as GitHub encodes it
	RunnerID  int64   `json:"runner_id,omitempty"`
	SessionID string  `json:"session_id,omitempty"`
	Job       *jobRef `json:"job,omitempty"`
	JobID     string  `json:"job_id,omitempty"` // of the acquired job
}

// jobRef is the body of a job message.
type jobRef struct {
	RequestID      string `json:"runner_request_id"`
	RunServiceURL  string `json:"run_service_url"`
	BillingOwnerID string `json:"billing_owner_id"`
	Acknowledge    bool   `json:"should_acknowledge,omitempty"`
}

// taker implements core.Taker.
type taker struct {
	f          *Forge
	repository string
	log        *slog.Logger

	// Only Take and WaitCancel use these two.
	named    bool   // the name is saved, so a registration may exist
	acquired string // ID of the job that Take returned

	mu      sync.Mutex
	state   state
	runner  *runner // from state.JIT
	token   string
	renewAt time.Time // of the token
}

// Taker implements core.Forge.
func (f *Forge) Taker(repository, name string, saved []byte) (core.Taker, error) {
	t := &taker{f: f, repository: repository, state: state{Name: name}, named: saved != nil,
		log: f.cfg.Log.With("repository", repository, "taker", name)}
	if saved == nil {
		return t, nil
	}
	if json.Unmarshal(saved, &t.state) != nil {
		return nil, errors.New("saved taker state is not the expected JSON")
	}
	if t.state.JIT != "" {
		var err error
		if t.runner, err = parseJIT(t.state.JIT); err != nil {
			return nil, err
		}
	}
	return t, nil
}

func (t *taker) current() (state, *runner) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.state, t.runner
}

// store makes s the taker's state once save has persisted it.
func (t *taker) store(ctx context.Context, save core.SaveFunc, s state) error {
	b, err := json.Marshal(s)
	if err != nil {
		return err
	}
	for attempt := 0; ; attempt++ {
		if err = save(ctx, b); err == nil {
			break
		}
		wait := backoff(attempt, nil, maxWait)
		t.log.Warn("taker state not saved, retrying", "error", err, "retry_in", wait)
		if err := sleep(ctx, wait); err != nil {
			return err
		}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.state = s
	return nil
}

// retry waits, at most for the time most, before another attempt at op, which failed with err. Or it returns the error
// that ends the taker's work.
func (t *taker) retry(ctx context.Context, op string, err error, attempt int, most time.Duration) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	wait := backoff(attempt, err, most)
	switch kind(err) {
	case runnerNotFound, invalidClient:
		t.log.Info("registration is gone", "operation", op)
		return core.ErrTakerGone
	case versionTooOld:
		wait = time.Minute
		t.f.cfg.TooOld(t.repository)
		t.log.Error("GitHub rejects the configured runner version", "version", t.f.cfg.RunnerVersion)
	default:
		t.f.cfg.Failed(t.repository, op)
		t.log.Warn("call to GitHub failed, retrying", "operation", op, "error", err, "retry_in", wait)
	}
	return sleep(ctx, wait)
}

// Take implements core.Taker. A failed registration ends it, since core backs off for the whole repository (D8).
func (t *taker) Take(ctx context.Context, save core.SaveFunc) (*core.Job, error) {
	if err := t.register(ctx, save); err != nil {
		return nil, err
	}
	for skipped := 0; ; {
		s, _ := t.current()
		if s.Job == nil {
			body, err := t.next(ctx, save, "Online", jobRequest)
			if err != nil {
				return nil, err
			}
			if body == "" {
				skipped = 0
				continue
			}
			s, _ = t.current()
			if json.Unmarshal([]byte(body), &s.Job) != nil || s.Job == nil {
				t.log.Error("job message is not the expected JSON")
			} else if t.acknowledge(ctx, s) {
				if err := t.store(ctx, save, s); err != nil {
					return nil, err
				}
			}
		}
		if s, _ = t.current(); s.Job != nil {
			job, err := t.acquire(ctx, s)
			if job != nil || err != nil {
				return job, err
			}
			s.Job, s.JobID = nil, ""
			if err := t.store(ctx, save, s); err != nil {
				return nil, err
			}
		}
		// GitHub offers a job again at once.
		if err := sleep(ctx, min(time.Minute, time.Second<<min(skipped, 6))); err != nil {
			return nil, err
		}
		skipped++
	}
}

// register makes the just-in-time registration unless the state has one.
func (t *taker) register(ctx context.Context, save core.SaveFunc) error {
	s, _ := t.current()
	if s.JIT != "" {
		return nil
	}
	stale := t.named
	if !t.named {
		if err := t.store(ctx, save, s); err != nil {
			return err
		}
		t.named = true
	}
	jit, r, err := t.registerOnce(ctx, stale)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		t.f.cfg.Failed(t.repository, "register")
		if e, ok := errors.AsType[*apiError](err); ok && e.retryAfter > 0 {
			if err := sleep(ctx, min(e.retryAfter, maxWait)); err != nil {
				return err
			}
		}
		return err
	}
	s.JIT, s.RunnerID = jit.EncodedJITConfig, int64(jit.Runner.ID)
	t.mu.Lock()
	t.runner = r
	t.mu.Unlock()
	return t.store(ctx, save, s)
}

// registerOnce first removes a registration of the same name if there may be a stale one.
func (t *taker) registerOnce(ctx context.Context, stale bool) (
	*scaleset.RunnerScaleSetJitRunnerConfig, *runner, error) {
	c, err := t.f.client(t.repository)
	if err != nil {
		return nil, nil, err
	}
	if stale {
		if err := t.unregister(ctx, c, 0); err != nil {
			return nil, nil, err
		}
	}
	t.f.mu.Lock()
	id := t.f.scaleSets[t.repository]
	t.f.mu.Unlock()
	if id == 0 {
		if id, err = t.f.scaleSet(ctx, c, t.repository); err != nil {
			return nil, nil, err
		}
	}
	s, _ := t.current()
	setting := &scaleset.RunnerScaleSetJitRunnerSetting{Name: s.Name, WorkFolder: "_work"}
	jit, err := c.GenerateJitRunnerConfig(ctx, setting, id)
	if err != nil {
		err = fromLibrary("register", err)
		if answered(err, "register", http.StatusNotFound) {
			// The scale set is gone: the next attempt looks it up.
			t.f.mu.Lock()
			delete(t.f.scaleSets, t.repository)
			t.f.mu.Unlock()
		}
		return nil, nil, err
	}
	if jit.Runner == nil {
		return nil, nil, errors.New("just-in-time configuration without a runner")
	}
	r, err := parseJIT(jit.EncodedJITConfig)
	return jit, r, err
}

// unregister removes the registration with that ID, or of the taker's name if id is 0. A missing one is success. It
// returns core.ErrTakerBusy when the runner has a job.
func (t *taker) unregister(ctx context.Context, c *scaleset.Client, id int64) error {
	if id == 0 {
		s, _ := t.current()
		r, err := c.GetRunnerByName(ctx, s.Name)
		if err != nil || r == nil {
			return fromLibrary("find runner", err)
		}
		id = int64(r.ID)
	}
	err := c.RemoveRunner(ctx, id)
	switch {
	case errors.Is(err, scaleset.RunnerNotFoundError):
		return nil
	case errors.Is(err, scaleset.JobStillRunningError):
		return core.ErrTakerBusy
	}
	return fromLibrary("remove runner", err)
}

// call sends one request with the runner's token, twice if the token turns out to be no longer valid.
func (t *taker) call(ctx context.Context, c *http.Client, op, method, base, path string, query url.Values,
	body any) ([]byte, error) {
	u, err := url.Parse(base)
	if err != nil {
		return nil, fmt.Errorf("%s: invalid base URL", op)
	}
	u = u.JoinPath(path)
	u.RawQuery = query.Encode()
	var b []byte
	if body != nil {
		if b, err = json.Marshal(body); err != nil {
			return nil, err
		}
	}
	for first := true; ; first = false {
		token, err := t.accessToken(ctx)
		if err != nil {
			return nil, err
		}
		reply, err := send(ctx, c, op, method, u.String(), http.Header{
			"Authorization": {"Bearer " + token}, "Content-Type": {"application/json; charset=utf-8"},
		}, b)
		if !first || !answered(err, op, http.StatusUnauthorized) {
			return reply, err
		}
		t.dropToken()
	}
}

func (t *taker) accessToken(ctx context.Context) (string, error) {
	t.mu.Lock()
	r, token, renewAt := t.runner, t.token, t.renewAt
	t.mu.Unlock()
	asked := time.Now()
	if asked.Before(renewAt) {
		return token, nil
	}
	token, lifetime, err := r.login(ctx, t.f.http)
	if err != nil {
		return "", err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.token, t.renewAt = token, asked.Add(lifetime-5*time.Minute)
	return token, nil
}

func (t *taker) dropToken() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.renewAt = time.Time{}
}

// dropSession forgets the session. The saved state may keep it: GitHub then says that it is invalid.
func (t *taker) dropSession() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.state.SessionID = ""
}

// openSession opens a broker session unless there is one.
func (t *taker) openSession(ctx context.Context, save core.SaveFunc) error {
	var conflict time.Time // since when
	for attempt := 0; ; attempt++ {
		s, r := t.current()
		if s.SessionID != "" {
			return nil
		}
		reply, err := t.call(ctx, t.f.http, "open session", http.MethodPost, r.broker, "session", nil, map[string]any{
			"sessionId": uuid.Nil().String(), "ownerName": "brigada", "useFipsEncryption": false, "brokerSession": true,
			"agent": map[string]any{
				"id": s.RunnerID, "name": s.Name, "version": t.f.cfg.RunnerVersion, "osDescription": "Linux",
			},
		})
		// GitHub does not say here that the registration is gone, but the next login does.
		if e, ok := errors.AsType[*apiError](err); ok && e.kind == "" && e.code/100 == 4 &&
			e.code != http.StatusTooManyRequests {
			t.dropToken()
		}
		if answered(err, "open session", http.StatusConflict) {
			t.f.cfg.Failed(t.repository, "open session")
			if conflict.IsZero() {
				conflict = time.Now()
				t.log.Info("waiting for the end of the registration's old session")
			}
			if time.Since(conflict) >= 4*time.Minute {
				t.log.Warn("the registration's old session does not end, giving up")
				return core.ErrTakerGone
			}
			if err := sleep(ctx, 10*time.Second); err != nil {
				return err
			}
			continue
		}
		var session struct{ SessionID string }
		if err == nil && (json.Unmarshal(reply, &session) != nil || session.SessionID == "") {
			err = errors.New("open session: unexpected reply")
		}
		if err != nil {
			if err := t.retry(ctx, "open session", err, attempt, maxWait); err != nil {
				return err
			}
			continue
		}
		s.SessionID = session.SessionID
		err = t.store(ctx, save, s)
		if err != nil {
			// While this session lives, GitHub allows no other: do not lose its ID.
			ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 4*time.Second)
			defer cancel()
			_ = t.store(ctx, save, s)
		}
		return err
	}
}

func (t *taker) query(session, status string) url.Values {
	return url.Values{
		"sessionId": {session}, "status": {status}, "runnerVersion": {t.f.cfg.RunnerVersion},
		"os": {"Linux"}, "architecture": {"X64"}, "disableUpdate": {"true"},
	}
}

// next polls until a message of type want comes and returns its body, or "" when GitHub has none for now. It deals with
// everything else by itself; its error ends the taker's work.
func (t *taker) next(ctx context.Context, save core.SaveFunc, status, want string) (string, error) {
	for attempt := 0; ; attempt++ {
		if err := t.openSession(ctx, save); err != nil {
			return "", err
		}
		s, r := t.current()
		asked := time.Now()
		reply, err := t.call(ctx, t.f.poll, "poll", http.MethodGet, r.broker, "message", t.query(s.SessionID, status), nil)
		var m struct{ MessageType, Body string }
		if err == nil && len(reply) > 0 && json.Unmarshal(reply, &m) != nil {
			err = errors.New("poll: unexpected reply")
		}
		if err != nil {
			if kind(err) == sessionInvalid {
				t.dropSession()
				if attempt == 0 {
					continue
				}
			}
			if err := t.retry(ctx, "poll", err, attempt, maxWait); err != nil {
				return "", err
			}
			continue
		}
		attempt = 0
		switch {
		case strings.EqualFold(m.MessageType, want) && m.Body != "":
			return m.Body, nil
		case m.MessageType == "" || strings.EqualFold(m.MessageType, want):
			return "", pace(ctx, asked)
		case strings.EqualFold(m.MessageType, tokenRefresh):
			t.dropToken()
		default:
			t.log.Info("message ignored", "type", m.MessageType)
		}
		// GitHub may repeat the message at once.
		if err := sleep(ctx, time.Second); err != nil {
			return "", err
		}
	}
}

// acknowledge tells GitHub that the job message arrived. It returns false if the job is no longer there.
func (t *taker) acknowledge(ctx context.Context, s state) bool {
	if !s.Job.Acknowledge {
		return true
	}
	_, r := t.current()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_, err := t.call(ctx, t.f.http, "acknowledge", http.MethodPost, r.broker, "acknowledge",
		t.query(s.SessionID, "Online"), map[string]string{"runnerRequestId": s.Job.RequestID})
	if err != nil {
		t.f.cfg.Failed(t.repository, "acknowledge")
		t.log.Info("job message not acknowledged", "error", err)
	}
	return kind(err) != ackJobNotFound
}

// refused tells whether the run service itself, not a gateway before it, says that the job cannot be acquired.
func refused(err error) bool {
	e, ok := errors.AsType[*apiError](err)
	return ok && e.source == "actions-run-service" &&
		(e.code == http.StatusNotFound || e.code == http.StatusConflict || e.code == http.StatusUnprocessableEntity)
}

// acquire turns the saved job reference into a job, or returns nil without an error if the job is to be skipped.
func (t *taker) acquire(ctx context.Context, s state) (*core.Job, error) {
	const op = "acquirejob"
	// The job may be ours although the answer was lost. A lock lives for 10 minutes.
	end := time.Now().Add(10 * time.Minute)
	for attempt := 0; ; attempt++ {
		raw, err := t.call(ctx, t.f.http, op, http.MethodPost, s.Job.RunServiceURL, op, nil,
			map[string]string{
				"jobMessageId": s.Job.RequestID, "runnerOS": "Linux", "billingOwnerId": s.Job.BillingOwnerID,
			})
		var m *runservice.Message
		if err == nil {
			m, err = runservice.Parse(raw)
		}
		if err == nil {
			_, r := t.current()
			t.acquired = m.JobID
			workflow, _, _ := strings.Cut(m.WorkflowRef, "@")
			return &core.Job{
				Name:    s.Name,
				Key:     core.Key{Repository: m.Repository, Workflow: workflow, Job: m.DisplayName},
				RunID:   m.RunID,
				Expires: m.Expires,
				Files:   map[string][]byte{runservice.MessageFile: raw, runservice.RunnerFile: r.file},
			}, nil
		}
		left := time.Until(end)
		if left <= 0 || refused(err) {
			t.f.cfg.Failed(t.repository, op)
			t.log.Warn("job skipped", "error", err)
			return nil, ctx.Err()
		}
		if err := t.retry(ctx, op, err, attempt, left); err != nil {
			return nil, err
		}
	}
}

// WaitCancel implements core.Taker.
func (t *taker) WaitCancel(ctx context.Context, save core.SaveFunc) (time.Duration, error) {
	s, r := t.current()
	if r == nil {
		return 0, core.ErrTakerGone
	}
	// Take leaves this to us, because core has to save the job first.
	if t.acquired != "" && s.JobID != t.acquired {
		s.JobID = t.acquired
		if err := t.store(ctx, save, s); err != nil {
			return 0, err
		}
	}
	for {
		body, err := t.next(ctx, save, "Busy", jobCancel)
		if err != nil {
			return 0, err
		}
		if body == "" {
			continue
		}
		var c struct {
			JobID   string
			Timeout json.RawMessage
		}
		// The ID is not known if the controller died right after the job was saved.
		if json.Unmarshal([]byte(body), &c) == nil && (s.JobID == "" || strings.EqualFold(c.JobID, s.JobID)) {
			return parseTimeSpan(strings.Trim(string(c.Timeout), `"`)), nil
		}
		t.log.Info("cancel of another job ignored")
		if err := sleep(ctx, time.Second); err != nil {
			return 0, err
		}
	}
}

// Renew implements core.Taker.
func (t *taker) Renew(ctx context.Context, job *core.Job) error {
	return t.report("renewjob", job, func(m *runservice.Message) error {
		_, err := m.Renew(ctx, t.f.http)
		return err
	})
}

// Complete implements core.Taker.
func (t *taker) Complete(ctx context.Context, job *core.Job, c core.Conclusion, text string) error {
	return t.report("completejob", job, func(m *runservice.Message) error {
		return m.Complete(ctx, t.f.http, string(c), text)
	})
}

func (t *taker) report(op string, job *core.Job, do func(*runservice.Message) error) error {
	m, err := runservice.Parse(job.Files[runservice.MessageFile])
	if err != nil {
		return err
	}
	err = do(m)
	if errors.Is(err, runservice.ErrNotFound) {
		return core.ErrJobGone
	}
	if err != nil {
		t.f.cfg.Failed(t.repository, op)
	}
	return clean(err)
}

// Close implements core.Taker.
func (t *taker) Close(ctx context.Context) error {
	s, r := t.current()
	c, err := t.f.client(t.repository)
	if err != nil {
		return err
	}
	// First, because a taker that has a job after all still needs its session.
	if err := t.unregister(ctx, c, s.RunnerID); err != nil {
		if !errors.Is(err, core.ErrTakerBusy) {
			t.f.cfg.Failed(t.repository, "unregister")
		}
		return err
	}
	if s.SessionID != "" {
		// Without its registration the session is of no use to anybody, so a failure does not matter.
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		_, _ = t.call(ctx, t.f.http, "close session", http.MethodDelete, r.broker, "session",
			url.Values{"sessionId": {s.SessionID}}, nil)
		t.dropSession()
	}
	return nil
}
