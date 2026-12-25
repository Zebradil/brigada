package runservice

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func message(url string) []byte {
	claims := base64.RawURLEncoding.EncodeToString([]byte(`{"exp":1700000000}`))
	return fmt.Appendf(nil, `{"plan":{"planId":"p1"},"jobId":"j1","jobDisplayName":"build (a, b)","billingOwnerId":"U_1",
		"variables":{"system.runnerGroupName":{"value":"Default"},"odd":7},
		"contextData":{"github":{"t":2,"d":[{"k":"repository","v":"o/r"},{"k":"run_id","v":"42"},{"k":"event","v":{"t":2}}]},
		"job":{"t":2,"d":[{"k":"workflow_ref","v":"o/r/.github/workflows/ci.yaml@refs/heads/main"}]}},
		"resources":{"endpoints":[{"name":"SystemVssConnection","url":%q,"authorization":{"parameters":{"AccessToken":"h.%s.s"}}}]}}`, url, claims)
}

func TestParse(t *testing.T) {
	m, err := Parse(message("https://example.invalid/7/"))
	if err != nil {
		t.Fatal(err)
	}
	if m.PlanID != "p1" || m.JobID != "j1" || m.DisplayName != "build (a, b)" || m.Repository != "o/r" || m.RunID != "42" ||
		m.RunnerGroup != "Default" ||
		m.WorkflowRef != "o/r/.github/workflows/ci.yaml@refs/heads/main" || !m.Expires.Equal(time.Unix(1700000000, 0)) {
		t.Errorf("got %+v", m)
	}
	for _, bad := range []string{`secret-token`, `{"jobId":"secret-token"}`} {
		if _, err := Parse([]byte(bad)); err == nil || strings.Contains(err.Error(), "secret-token") {
			t.Errorf("Parse(%s): %v", bad, err)
		}
	}
}

func TestCalls(t *testing.T) {
	var path, body string
	status, reply := 200, `{"lockedUntil":"2026-01-02T03:04:05.123456789Z"}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		path, body = r.URL.Path, string(b)
		if !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer h.") {
			t.Error("no job token")
		}
		w.Header().Set("Retry-After", "7")
		w.WriteHeader(status)
		io.WriteString(w, reply)
	}))
	defer srv.Close()
	for _, suffix := range []string{"/158/", "/158"} {
		m, err := Parse(message(srv.URL + suffix))
		if err != nil {
			t.Fatal(err)
		}
		until, err := m.Renew(t.Context(), srv.Client())
		if err != nil || until.Year() != 2026 || path != "/158/renewjob" {
			t.Errorf("renew: %v %v %s", until, err, path)
		}
	}
	m, _ := Parse(message(srv.URL + "/158/"))
	status, reply = 204, ""
	if err := m.Complete(t.Context(), srv.Client(), "failed", "why"); err != nil {
		t.Error(err)
	}
	var sent struct {
		Conclusion  string
		Annotations []struct{ Level, Message string }
	}
	if json.Unmarshal([]byte(body), &sent) != nil || sent.Conclusion != "failed" || len(sent.Annotations) != 1 || sent.Annotations[0].Message != "why" {
		t.Errorf("sent %s", body)
	}
	status, reply = 404, `{"source":"actions-run-service","statusCode":404,"errorMessage":"workflow instance not found"}`
	if err := m.Complete(t.Context(), srv.Client(), "failed", ""); !errors.Is(err, ErrNotFound) {
		t.Errorf("own 404: %v", err)
	}
	reply = "<html>"
	var se *StatusError
	if _, err := m.Renew(t.Context(), srv.Client()); !errors.As(err, &se) || se.Code != 404 || se.RetryAfter != 7*time.Second {
		t.Errorf("foreign 404: %v", err)
	}
}
