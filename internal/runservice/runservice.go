// Package runservice speaks to GitHub's run service on behalf of one acquired job, with the token inside its job
// message. The controller and the agent share it.
package runservice

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Names of the files a job Secret holds for the agent.
const (
	MessageFile = "message.json" // the acquirejob reply, byte for byte
	RunnerFile  = "runner.json"  // the runner's .runner file
)

// ErrNotFound: the run service does not know the job, because it is over.
var ErrNotFound = errors.New("job not found")

// StatusError is any other unsuccessful answer. It leaves out the body, which may quote the request.
type StatusError struct {
	Op         string
	Code       int
	RetryAfter time.Duration
}

func (e *StatusError) Error() string { return fmt.Sprintf("%s: HTTP %d", e.Op, e.Code) }

// Message holds the fields brigada reads from a job message.
type Message struct {
	PlanID, JobID    string
	DisplayName      string
	Repository       string // github.repository
	WorkflowRef      string // job.workflow_ref: the file that defines the job, with "@<ref>"
	RunID            string
	RunnerGroup      string
	BillingOwnerID   string
	Expires          time.Time // of the job token
	serviceURL, auth string
}

// Parse reads a job message. Its errors never quote the message.
func Parse(raw []byte) (*Message, error) {
	var m struct {
		Plan           struct{ PlanID string }
		JobID          string
		JobDisplayName string
		BillingOwnerID string
		ContextData    map[string]json.RawMessage
		Variables      map[string]json.RawMessage
		Resources      struct {
			Endpoints []struct {
				Name, URL     string
				Authorization struct{ Parameters map[string]string }
			}
		}
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, errors.New("job message is not the expected JSON")
	}
	gh, job := contextStrings(m.ContextData["github"]), contextStrings(m.ContextData["job"])
	out := &Message{PlanID: m.Plan.PlanID, JobID: m.JobID, DisplayName: m.JobDisplayName, BillingOwnerID: m.BillingOwnerID,
		Repository: gh["repository"], RunID: gh["run_id"], WorkflowRef: job["workflow_ref"]}
	var group struct{ Value string }
	if json.Unmarshal(m.Variables["system.runnerGroupName"], &group) == nil {
		out.RunnerGroup = group.Value
	}
	for _, e := range m.Resources.Endpoints {
		if !strings.EqualFold(e.Name, "SystemVssConnection") {
			continue
		}
		out.serviceURL = e.URL
		for k, v := range e.Authorization.Parameters {
			if strings.EqualFold(k, "AccessToken") {
				out.auth = v
			}
		}
	}
	if out.PlanID == "" || out.JobID == "" || out.serviceURL == "" || out.auth == "" {
		return nil, errors.New("job message lacks its plan, job ID or connection")
	}
	out.Expires = expiry(out.auth)
	return out, nil
}

// contextStrings returns the string entries of a serialised dictionary: {"t":2,"d":[{"k":"repository","v":"o/r"},…]}.
func contextStrings(raw json.RawMessage) map[string]string {
	var d struct {
		D []struct {
			K string
			V json.RawMessage
		}
	}
	out := map[string]string{}
	if json.Unmarshal(raw, &d) != nil {
		return out
	}
	for _, e := range d.D {
		var s string
		if json.Unmarshal(e.V, &s) == nil {
			out[e.K] = s
		}
	}
	return out
}

// expiry returns the exp claim of a JWT, or the zero time.
func expiry(token string) time.Time {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return time.Time{}
	}
	b, err := base64.RawURLEncoding.DecodeString(parts[1])
	var c struct{ Exp int64 }
	if err != nil || json.Unmarshal(b, &c) != nil || c.Exp == 0 {
		return time.Time{}
	}
	return time.Unix(c.Exp, 0)
}

// Renew extends the job's lock and returns when it runs out.
func (m *Message) Renew(ctx context.Context, c *http.Client) (time.Time, error) {
	var out struct{ LockedUntil time.Time }
	err := m.post(ctx, c, "renewjob", map[string]any{"planId": m.PlanID, "jobId": m.JobID}, &out)
	return out.LockedUntil, err
}

// Complete ends the job: conclusion is failed or canceled. text, if any, becomes a failure annotation.
func (m *Message) Complete(ctx context.Context, c *http.Client, conclusion, text string) error {
	body := map[string]any{"planId": m.PlanID, "jobId": m.JobID, "conclusion": conclusion, "billingOwnerId": m.BillingOwnerID}
	if text != "" {
		body["annotations"] = []map[string]any{{"level": "FAILURE", "title": "brigada", "message": text}}
	}
	return m.post(ctx, c, "completejob", body, nil)
}

func (m *Message) post(ctx context.Context, c *http.Client, op string, in, out any) error {
	base, err := url.Parse(m.serviceURL)
	if err != nil {
		return errors.New("job message has an invalid service URL")
	}
	b, err := json.Marshal(in)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base.JoinPath(op).String(), bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+m.auth)
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "brigada")
	resp, err := c.Do(req)
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}
	defer resp.Body.Close()
	reply, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	switch {
	case resp.StatusCode == http.StatusNotFound && fromRunService(reply):
		return ErrNotFound
	case resp.StatusCode/100 != 2:
		return &StatusError{Op: op, Code: resp.StatusCode, RetryAfter: RetryAfter(resp.Header)}
	case err != nil:
		return fmt.Errorf("%s: %w", op, err)
	case out == nil:
		return nil
	}
	if json.Unmarshal(reply, out) != nil {
		return fmt.Errorf("%s: unexpected reply", op)
	}
	return nil
}

// fromRunService tells the service's own 404 from one of a proxy in between.
func fromRunService(body []byte) bool {
	var e struct{ Source string }
	return json.Unmarshal(body, &e) == nil && e.Source == "actions-run-service"
}

// RetryAfter reads the header's seconds form; 0 without one.
func RetryAfter(h http.Header) time.Duration {
	d, err := time.ParseDuration(h.Get("Retry-After") + "s")
	if err != nil || d < 0 {
		return 0
	}
	return d
}
