// Package github is everything brigada knows about GitHub: scale sets, through GitHub's own library, and the runner
// protocol, which it speaks itself to take a job without starting a runner.
package github

import (
	"cmp"
	"context"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/actions/scaleset"

	"github.com/zebradil/brigada/internal/core"
)

// defaultGroup is the runner group every repository has.
const defaultGroup = 1

// Config is what New needs. Only BaseURL and Transport may be left empty.
type Config struct {
	AppID          string
	InstallationID int64
	PrivateKey     string // PEM
	ScaleSet       string // name and label of the scale set in each repository
	RunnerVersion  string // reported to GitHub
	BaseURL        string // of the repositories; empty means https://github.com
	Transport      http.RoundTripper
	Log            *slog.Logger
	// Failed is called for each failed call to GitHub, except that TooOld is called when GitHub rejects RunnerVersion.
	// Both must be safe for concurrent use.
	Failed func(repository, operation string)
	TooOld func(repository string)
}

// Forge implements core.Forge.
type Forge struct {
	cfg  Config
	http *http.Client
	poll *http.Client

	mu        sync.Mutex
	clients   map[string]*scaleset.Client
	scaleSets map[string]int
}

var _ core.Forge = (*Forge)(nil)

// New checks the credentials' form and does no I/O.
func New(cfg Config) (*Forge, error) {
	cfg.BaseURL = cmp.Or(cfg.BaseURL, "https://github.com")
	if cfg.Transport == nil {
		cfg.Transport = scaleset.DefaultTransport()
	}
	f := &Forge{
		cfg:  cfg,
		http: &http.Client{Transport: cfg.Transport, Timeout: 30 * time.Second},
		// GitHub holds an idle poll for 65 seconds.
		poll:      &http.Client{Transport: cfg.Transport, Timeout: 100 * time.Second},
		clients:   map[string]*scaleset.Client{},
		scaleSets: map[string]int{},
	}
	_, err := f.newClient("owner/name")
	return f, err
}

func (f *Forge) newClient(repository string) (*scaleset.Client, error) {
	retry := scaleset.DefaultRetryConfig()
	retry.Backoff = func(least, most time.Duration, attempt int, resp *http.Response) time.Duration {
		// The library would wait for as long as GitHub asks.
		return min(scaleset.DefaultBackoff(least, most, attempt, resp), maxWait)
	}
	return scaleset.NewClientWithGitHubApp(scaleset.ClientWithGitHubAppConfig{
		GitHubConfigURL: strings.TrimRight(f.cfg.BaseURL, "/") + "/" + repository,
		GitHubAppAuth: scaleset.GitHubAppAuth{
			ClientID: f.cfg.AppID, InstallationID: f.cfg.InstallationID, PrivateKey: f.cfg.PrivateKey,
		},
		SystemInfo: scaleset.SystemInfo{System: "brigada"},
	}, scaleset.WithHTTPClient(f.http), scaleset.WithRetry(retry))
}

func (f *Forge) client(repository string) (*scaleset.Client, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.clients[repository]
	if c == nil {
		var err error
		if c, err = f.newClient(repository); err != nil {
			return nil, err
		}
		f.clients[repository] = c
	}
	return c, nil
}

// scaleSet makes sure that the repository's scale set exists with the right label, and returns its ID.
func (f *Forge) scaleSet(ctx context.Context, c *scaleset.Client, repository string) (int, error) {
	want := &scaleset.RunnerScaleSet{
		Name: f.cfg.ScaleSet, RunnerGroupID: defaultGroup,
		Labels:        []scaleset.Label{{Type: "System", Name: f.cfg.ScaleSet}},
		RunnerSetting: scaleset.RunnerSetting{DisableUpdate: true},
	}
	op := "find scale set"
	s, err := c.GetRunnerScaleSet(ctx, defaultGroup, f.cfg.ScaleSet)
	switch {
	case err != nil:
	case s == nil:
		op = "create scale set"
		s, err = c.CreateRunnerScaleSet(ctx, want)
	case len(s.Labels) != 1 || !strings.EqualFold(s.Labels[0].Name, f.cfg.ScaleSet):
		op = "update scale set"
		s, err = c.UpdateRunnerScaleSet(ctx, s.ID, want)
	}
	if err != nil {
		return 0, fromLibrary(op, err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.scaleSets[repository] = s.ID
	return s.ID, nil
}

// WatchDemand implements core.Forge.
func (f *Forge) WatchDemand(ctx context.Context, repository string, maxJobs int, fn func(demand int)) {
	last := -1
	report := func(s *scaleset.RunnerScaleSetStatistic) {
		if s != nil && s.TotalAssignedJobs != last {
			last = s.TotalAssignedJobs
			fn(last)
		}
	}
	for attempt := 0; ; attempt++ {
		polled, err := f.watchSession(ctx, repository, maxJobs, report)
		if ctx.Err() != nil {
			return
		}
		if polled {
			attempt = 0
		}
		wait := backoff(attempt, err, maxWait)
		if answered(err, "open message session", http.StatusConflict) {
			wait = 5 * time.Second
		}
		f.cfg.Failed(repository, "watch demand")
		f.cfg.Log.Warn("no message session, retrying", "repository", repository, "error", err, "retry_in", wait)
		if sleep(ctx, wait) != nil {
			return
		}
	}
}

// watchSession opens a message session and follows it until it fails. polled tells whether it worked for a while.
func (f *Forge) watchSession(ctx context.Context, repository string, maxJobs int,
	report func(*scaleset.RunnerScaleSetStatistic)) (polled bool, err error) {
	c, err := f.client(repository)
	if err != nil {
		return false, err
	}
	id, err := f.scaleSet(ctx, c, repository)
	if err != nil {
		return false, err
	}
	session, err := c.MessageSessionClient(ctx, id, "brigada")
	if err != nil {
		return false, fromLibrary("open message session", err)
	}
	// The controller has 10 seconds to stop, and until this session is closed or expired no other can be opened.
	finish := func(do func(context.Context) error) error {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 4*time.Second)
		defer cancel()
		return do(ctx)
	}
	defer func() {
		if err := finish(session.Close); err != nil {
			f.cfg.Failed(repository, "close message session")
			f.cfg.Log.Warn("message session not closed", "repository", repository,
				"error", fromLibrary("close message session", err))
		}
	}()
	report(session.Session().Statistics)
	for seen := 0; ; polled = true {
		asked := time.Now()
		m, err := session.GetMessage(ctx, seen, maxJobs)
		if err != nil {
			return polled, fromLibrary("get message", err)
		}
		if m == nil {
			if err := pace(ctx, asked); err != nil {
				return polled, err
			}
			continue
		}
		report(m.Statistics)
		if len(m.JobAvailableMessages) > 0 {
			var ids []int64
			for _, j := range m.JobAvailableMessages {
				ids = append(ids, j.RunnerRequestID)
			}
			// A job that is only offered stays unassigned until the scale set asks for it.
			if _, err := session.AcquireJobs(ctx, ids); err != nil {
				return polled, fromLibrary("acquire jobs", err)
			}
		}
		seen = m.MessageID
		if err := finish(func(ctx context.Context) error { return session.DeleteMessage(ctx, seen) }); err != nil {
			return polled, fromLibrary("delete message", err)
		}
	}
}
