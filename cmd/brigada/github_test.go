package main

import (
	"bytes"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

var testKey = sync.OnceValue(func() *rsa.PrivateKey {
	k, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		panic(err)
	}
	return k
})

func pemKey() string {
	return string(pem.EncodeToMemory(
		&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(testKey())}))
}

const (
	repository = "octo/app"
	jobID      = "0b7f0d5e-0000-4000-8000-000000000001"
)

// gitHub plays GitHub for one repository with at most one job. It only answers: whether brigada speaks the protocol
// correctly is tested in internal/github.
type gitHub struct {
	t *testing.T

	mu       sync.Mutex
	changed  chan struct{} // closed at every change, to wake up polls
	calls    map[string]int
	refuse   bool // registrations
	tooOld   bool // the runner version
	capacity string
	owner    bool // of the message session
	demand   int
	told     int // demand
	lastID   int
	runners  map[int]string // names
	offered  bool
	taker    int    // ID of the runner that acquired the job
	acquired int    // how often
	over     bool   // the job
	cancel   bool   // still to be delivered
	reported string // body of completejob
}

func newGitHub(t *testing.T) *gitHub {
	return &gitHub{t: t, changed: make(chan struct{}), calls: map[string]int{}, runners: map[int]string{}}
}

func (g *gitHub) change(do func()) {
	g.mu.Lock()
	defer g.mu.Unlock()
	do()
	close(g.changed)
	g.changed = make(chan struct{})
}

// wait holds a poll until ready or for 50 seconds. It gives up the lock meanwhile.
func (g *gitHub) wait(r *http.Request, ready func() bool) {
	end := time.After(50 * time.Second)
	for !ready() {
		changed := g.changed
		g.mu.Unlock()
		stop := false
		select {
		case <-changed:
		case <-end:
			stop = true
		case <-r.Context().Done():
			stop = true
		}
		g.mu.Lock()
		if stop {
			return
		}
	}
}

func encode(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func jwt(claims string) string {
	part := base64.RawURLEncoding.EncodeToString
	return part([]byte(`{"alg":"RS256"}`)) + "." + part([]byte(claims)) + "." + secret
}

func (g *gitHub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	g.mu.Lock()
	code, answer := g.answer(r, body)
	g.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	io.WriteString(w, answer)
}

func (g *gitHub) answer(r *http.Request, body []byte) (int, string) {
	path := r.URL.Path
	last := path[strings.LastIndex(path, "/")+1:]
	if strings.Contains(path, "/sessions/") || strings.Contains(path, "/agents/") || strings.HasPrefix(path, "/q/") {
		last = "ID"
	}
	call := r.Method + " " + r.Host + " " + last
	g.calls[call]++
	// The runner's token ends with its ID, and so does its session.
	id, _ := strconv.Atoi(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "+secret))

	switch call {
	case "POST api.github.com access_tokens", "POST api.github.com registration-token":
		return 201, encode(map[string]string{"token": secret, "expires_at": "2100-01-01T00:00:00Z"})
	case "POST api.github.com runner-registration":
		return 200, encode(map[string]string{"url": "https://actions.test/", "token": jwt(`{"exp":4102444800}`)})

	case "GET actions.test runnerscalesets":
		return 200, `{"count":1,"value":[{"id":3,"name":"my-runners","labels":[{"type":"System","name":"my-runners"}]}]}`
	case "POST actions.test sessions":
		if g.owner {
			return 409, "{}"
		}
		g.owner, g.told = true, g.demand
		return 200, encode(map[string]any{"sessionId": jobID, "messageQueueUrl": "https://queue.test/q",
			"messageQueueAccessToken": secret, "statistics": map[string]int{"totalAssignedJobs": g.demand}})
	case "DELETE actions.test ID":
		if strings.Contains(path, "/sessions/") {
			g.owner = false
			return 204, ""
		}
		id, _ := strconv.Atoi(path[strings.LastIndex(path, "/")+1:])
		delete(g.runners, id)
		return 204, ""
	case "GET queue.test q":
		g.capacity = r.Header.Get("X-ScaleSetMaxCapacity")
		if g.wait(r, func() bool { return g.told != g.demand }); g.told == g.demand {
			return 202, ""
		}
		g.told = g.demand
		return 200, fmt.Sprintf(`{"messageId":1,"messageType":"RunnerScaleSetJobMessages","body":"",
			"statistics":{"totalAssignedJobs":%d}}`, g.demand)
	case "DELETE queue.test ID":
		return 204, ""

	case "POST actions.test generatejitconfig":
		if g.refuse {
			return 403, encode(map[string]string{"message": secret})
		}
		var in struct{ Name string }
		_ = json.Unmarshal(body, &in)
		g.lastID++
		g.runners[g.lastID] = in.Name
		return 200, encode(map[string]any{"runner": map[string]any{"id": g.lastID, "name": in.Name},
			"encodedJITConfig": jit(g.lastID)})
	case "GET actions.test agents":
		for id, name := range g.runners {
			if name == r.FormValue("agentName") {
				return 200, encode(map[string]any{"count": 1, "value": []any{map[string]any{"id": id, "name": name}}})
			}
		}
		return 200, `{"count":0,"value":[]}`

	case "POST login.test token":
		_ = r.ParseForm()
		form := string(body)
		_, form, _ = strings.Cut(form, "client_assertion=")
		claims, _ := base64.RawURLEncoding.DecodeString(strings.Split(form, ".")[1])
		var in struct{ Iss string }
		_ = json.Unmarshal(claims, &in)
		return 200, encode(map[string]any{"access_token": secret + in.Iss, "expires_in": 2999})
	case "POST broker.test session":
		return 201, encode(map[string]string{"sessionId": fmt.Sprint("session-", id)})
	case "DELETE broker.test session", "POST broker.test acknowledge":
		return 200, ""
	case "GET broker.test message":
		if g.tooOld {
			return 403, `{"source":"actions-broker-listener","errorKind":"RunnerVersionTooOld"}`
		}
		offer := func() bool { return g.offered && g.taker == 0 }
		canceled := func() bool { return g.cancel && g.taker == id }
		g.wait(r, func() bool { return offer() || canceled() })
		switch {
		case offer():
			return 200, encode(map[string]string{"messageType": "RunnerJobRequest", "body": encode(map[string]any{
				"runner_request_id": "request-1", "run_service_url": "https://run.test/7/", "billing_owner_id": "B_1"})})
		case canceled():
			g.cancel = false
			return 200, encode(map[string]string{"messageType": "JobCancellation",
				"body": encode(map[string]string{"jobId": jobID, "timeout": "00:05:00"})})
		}
		return 202, ""

	case "POST run.test acquirejob":
		if g.taker != 0 && g.taker != id {
			return 409, `{"source":"actions-run-service"}`
		}
		g.taker = id
		g.acquired++
		return 200, jobMessage()
	case "POST run.test renewjob", "POST run.test completejob":
		if g.over {
			return 404, `{"source":"actions-run-service"}`
		}
		if last == "completejob" {
			g.over, g.reported = true, string(body)
		}
		return 200, `{"lockedUntil":"2100-01-01T00:00:00Z"}`
	}
	g.t.Errorf("unexpected request %s", call)
	return 500, "{}"
}

func jit(id int) string {
	k := testKey()
	files, _ := json.Marshal(map[string][]byte{
		".runner": []byte(`{"ServerUrlV2":"https://broker.test/"}`),
		".credentials": fmt.Appendf(nil,
			`{"data":{"clientId":"%d","authorizationUrl":"https://login.test/token"}}`, id),
		".credentials_rsaparams": []byte(encode(map[string][]byte{"exponent": {1, 0, 1}, "modulus": k.N.Bytes(),
			"d": k.D.Bytes(), "p": k.Primes[0].Bytes(), "q": k.Primes[1].Bytes()})),
	})
	return base64.StdEncoding.EncodeToString(files)
}

func jobMessage() string {
	var b bytes.Buffer
	fmt.Fprintf(&b, `{"plan":{"planId":"p1"},"jobId":%q,"jobDisplayName":"build","billingOwnerId":"B_1",
		"contextData":{"github":{"t":2,"d":[{"k":"repository","v":%q},{"k":"run_id","v":"42"}]},
		"job":{"t":2,"d":[{"k":"workflow_ref","v":"octo/app/.github/workflows/ci.yaml@refs/heads/main"}]}},
		"resources":{"endpoints":[{"name":"SystemVssConnection","url":"https://run.test/7/",
		"authorization":{"parameters":{"AccessToken":%q}}}]}}`, jobID, repository, jwt(`{"exp":4102444800}`))
	return b.String()
}
