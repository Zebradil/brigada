package github

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/actions/scaleset"

	"github.com/zebradil/brigada/internal/core"
)

const (
	repository = "octo/demo"
	name       = "demo-1"
	requestID  = "request-1"
	jobID      = "0b7f0d5e-0000-4000-8000-000000000001"
	mark       = "s3cret" // part of everything that must not be logged
	idlePoll   = 65 * time.Second
	tokenLife  = 2999 * time.Second
	// How long the fake keeps a session that nobody polls.
	sessionLife = time.Minute
)

var testKey = sync.OnceValue(func() *rsa.PrivateKey {
	k, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		panic(err)
	}
	return k
})

// answer replaces a proper one. The zero code never answers; cut breaks the connection.
type answer struct {
	code       int
	body       string
	retryAfter string
	cut        bool
	do         bool // the call takes effect all the same
}

type fakeRunner struct {
	id       int
	session  string
	lastSeen time.Time
	polling  int
}

// fake plays the scale set service, the token endpoint, the broker and the run service for one repository. It checks
// in every test that the taker has saved what T2 wants, uses live tokens (T4) and reports the right status (T5).
type fake struct {
	t       *testing.T
	server  *httptest.Server
	logs    bytes.Buffer
	pss     bool
	tooOld  int
	failed  map[string]int
	step    func(op string) bool // called when an operation has taken effect; true stops the client before the answer
	saveErr []error

	mu      sync.Mutex
	changed chan struct{} // closed at every change, to wake up polls
	script  map[string][]answer
	ops     []string
	at      []time.Time // of ops
	saved   []byte
	serial  int

	scaleSet   *scaleset.RunnerScaleSet
	owner      string // message session
	queue      []string
	assigned   int
	capacity   string
	askedFor   string
	runners    map[string]*fakeRunner
	duplicates int
	tokens     map[string]time.Time // when they end
	assertions map[string]bool
	job        string // request ID on offer
	acquiredBy int
	over       bool
	busy       bool
	messages   []string // for the taker, delivered before the job
	conclusion string
}

// play runs test inside a bubble with fake time.
func play(t *testing.T, test func(t *testing.T, f *fake)) {
	t.Helper()
	testKey()
	synctest.Test(t, func(t *testing.T) {
		f := &fake{t: t, failed: map[string]int{}, script: map[string][]answer{}, changed: make(chan struct{}),
			runners: map[string]*fakeRunner{}, tokens: map[string]time.Time{}, assertions: map[string]bool{}}
		f.server = httptest.NewTestServer(t, f.routes())
		test(t, f)
		// C4: nothing secret and no query gets into the log.
		for _, bad := range []string{mark, "sessionId=", "client_assertion", "Bearer"} {
			if strings.Contains(f.logs.String(), bad) {
				t.Errorf("log contains %q:\n%s", bad, f.logs.String())
			}
		}
	})
}

// forge is a controller that has just started.
func (f *fake) forge() *Forge {
	f.t.Helper()
	key := &pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(testKey())}
	g, err := New(Config{
		AppID: "1", InstallationID: 2, ScaleSet: "homelab", RunnerVersion: "2.300.0", BaseURL: "http://github.test",
		PrivateKey: string(pem.EncodeToMemory(key)),
		Transport:  f.server.Client().Transport,
		Log:        slog.New(slog.NewJSONHandler(&f.logs, nil)),
		Failed: func(r, op string) {
			if r != repository {
				f.t.Errorf("failure reported for %q", r)
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			f.failed[op]++
		},
		TooOld: func(string) { f.tooOld++ },
	})
	if err != nil {
		f.t.Fatal(err)
	}
	return g
}

// taker is what a controller that has just started makes of the saved state.
func (f *fake) taker() core.Taker {
	f.t.Helper()
	taker, err := f.forge().Taker(repository, name, f.saved)
	if err != nil {
		f.t.Fatal(err)
	}
	return taker
}

func (f *fake) save(ctx context.Context, state []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.saveErr) > 0 {
		err := f.saveErr[0]
		f.saveErr = f.saveErr[1:]
		return err
	}
	f.saved = bytes.Clone(state)
	if f.step != nil && f.step("save") {
		return ctx.Err()
	}
	return nil
}

func (f *fake) state() state {
	var s state
	if len(f.saved) > 0 && json.Unmarshal(f.saved, &s) != nil {
		f.t.Error("saved state is not JSON")
	}
	return s
}

// change alters the fake's world and wakes up the polls.
func (f *fake) change(do func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	do()
	close(f.changed)
	f.changed = make(chan struct{})
}

func (f *fake) offer() { f.change(func() { f.job = requestID }) }

func (f *fake) cancel(id, timeout string) {
	f.send("JobCancellation", fmt.Sprintf(`{"jobId":%q,"timeout":%q}`, id, timeout))
}

func (f *fake) send(messageType, body string) {
	b, _ := json.Marshal(map[string]any{"messageId": 5, "messageType": messageType, "body": body})
	f.change(func() { f.messages = append(f.messages, string(b)) })
}

// times returns when op was called, counted from the first operation.
func (f *fake) times(op string) (out []time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i, o := range f.ops {
		if o == op {
			out = append(out, f.at[i].Sub(f.at[0]))
		}
	}
	return out
}

func (f *fake) count(op string) int { return len(f.times(op)) }

func (f *fake) id() string { f.serial++; return strconv.Itoa(f.serial) }

func reply(code int, v any) (int, string) {
	b, _ := json.Marshal(v)
	return code, string(b)
}

func brokerError(code int, kind string) (int, string) {
	return code, fmt.Sprintf(`{"source":"actions-broker-listener","errorMessage":"%s","errorKind":%q,"statusCode":%d}`,
		mark, kind, code)
}

func runError(code int) (int, string) {
	return code, fmt.Sprintf(`{"source":"actions-run-service","statusCode":%d,"errorMessage":"%s"}`, code, mark)
}

func exception(code int, kind string) (int, string) {
	return code, fmt.Sprintf(`{"typeName":"Microsoft.TeamFoundation.DistributedTask.WebApi.%s, x","message":%q}`,
		kind, mark)
}

func (f *fake) routes() http.Handler {
	mux := http.NewServeMux()
	on := func(op, pattern string, do func(r *http.Request, body []byte) (int, string)) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			f.mu.Lock()
			f.ops, f.at = append(f.ops, op), append(f.at, time.Now())
			var a answer
			scripted := len(f.script[op]) > 0
			if scripted {
				a, f.script[op] = f.script[op][0], f.script[op][1:]
			}
			code, text := a.code, a.body
			if !scripted || a.do {
				c, s := do(r, body)
				if !scripted {
					code, text = c, s
				}
			}
			stop := !scripted && f.step != nil && f.step(op)
			f.mu.Unlock()
			if a.cut {
				panic(http.ErrAbortHandler)
			}
			if stop || code == 0 {
				<-r.Context().Done()
				return
			}
			if a.retryAfter != "" {
				w.Header().Set("Retry-After", a.retryAfter)
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(code)
			io.WriteString(w, text)
		})
	}

	token := func(*http.Request, []byte) (int, string) {
		return reply(201, map[string]string{"token": mark, "expires_at": "2100-01-01T00:00:00Z"})
	}
	on("app login", "POST github.test/api/v3/app/installations/2/access_tokens", token)
	on("registration token", "POST github.test/api/v3/repos/octo/demo/actions/runners/registration-token", token)
	on("admin token", "POST github.test/api/v3/actions/runner-registration", func(*http.Request, []byte) (int, string) {
		return reply(200, map[string]string{"url": "http://actions.test/tenant/", "token": jwt(time.Now().Add(time.Hour))})
	})
	f.scaleSetRoutes(on)

	const agents = " actions.test/tenant/_apis/distributedtask/pools/0/agents"
	on("find runner", "GET"+agents, func(r *http.Request, _ []byte) (int, string) {
		n := r.FormValue("agentName")
		if x := f.runners[n]; x != nil {
			return reply(200, map[string]any{"count": 1, "value": []any{map[string]any{"id": x.id, "name": n}}})
		}
		return 200, `{"count":0,"value":[]}`
	})
	on("remove runner", "DELETE"+agents+"/{id}", func(r *http.Request, _ []byte) (int, string) {
		for n, x := range f.runners {
			if strconv.Itoa(x.id) == r.PathValue("id") {
				if f.busy || f.acquiredBy == x.id && !f.over {
					return exception(400, "TaskAgentJobStillRunningException")
				}
				delete(f.runners, n)
				return 204, ""
			}
		}
		return exception(404, "TaskAgentNotFoundException")
	})
	on("login", "POST login.test/token", f.login)
	f.brokerRoutes(on)

	on("acquirejob", "POST run.test/7/acquirejob", func(r *http.Request, body []byte) (int, string) {
		f.authorized(r)
		var in struct{ JobMessageID, RunnerOS, BillingOwnerID string }
		_ = json.Unmarshal(body, &in)
		if s := f.state(); s.Job == nil || s.Job.RequestID != in.JobMessageID {
			f.t.Error("T2: job reference not saved before acquirejob")
		}
		x := f.runners[name]
		if in.JobMessageID != f.job || in.RunnerOS != "Linux" || in.BillingOwnerID != "B_1" || x == nil {
			return runError(404)
		}
		if f.acquiredBy != 0 && f.acquiredBy != x.id {
			return runError(409)
		}
		f.acquiredBy = x.id
		return 200, jobMessage
	})
	ofJob := func(do func(body []byte) (int, string)) func(*http.Request, []byte) (int, string) {
		return func(r *http.Request, body []byte) (int, string) {
			if r.Header.Get("Authorization") != "Bearer "+jobToken {
				f.t.Error("run service called without the job's token")
			}
			if f.over {
				return runError(404)
			}
			return do(body)
		}
	}
	on("renewjob", "POST run.test/7/renewjob", ofJob(func([]byte) (int, string) {
		return 200, `{"lockedUntil":"2100-01-01T00:00:00Z"}`
	}))
	on("completejob", "POST run.test/7/completejob", ofJob(func(body []byte) (int, string) {
		f.conclusion, f.over = string(body), true
		return 204, ""
	}))
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		f.t.Errorf("unexpected request %s %s%s", r.Method, r.Host, r.URL.Path)
		w.WriteHeader(500)
	})
	return mux
}

type register = func(op, pattern string, do func(r *http.Request, body []byte) (int, string))

func (f *fake) scaleSetRoutes(on register) {
	const sets = " actions.test/tenant/_apis/runtime/runnerscalesets"
	put := func(_ *http.Request, body []byte) (int, string) {
		f.scaleSet = &scaleset.RunnerScaleSet{}
		_ = json.Unmarshal(body, f.scaleSet)
		f.scaleSet.ID = 3
		return reply(200, f.scaleSet)
	}
	on("find scale set", "GET"+sets, func(r *http.Request, _ []byte) (int, string) {
		if f.scaleSet == nil || r.FormValue("name") != f.scaleSet.Name || r.FormValue("runnerGroupId") != "1" {
			return 200, `{"count":0,"value":[]}`
		}
		return reply(200, map[string]any{"count": 1, "value": []any{f.scaleSet}})
	})
	on("create scale set", "POST"+sets, put)
	on("update scale set", "PATCH"+sets+"/3", put)
	on("open messages", "POST"+sets+"/3/sessions", func(*http.Request, []byte) (int, string) {
		if f.owner != "" {
			return exception(409, "SessionConflictException")
		}
		f.owner = fmt.Sprintf("00000000-0000-4000-8000-%012s", f.id())
		return reply(200, map[string]any{"sessionId": f.owner, "messageQueueUrl": "http://queue.test/q?x=" + mark,
			"messageQueueAccessToken": mark, "statistics": map[string]int{"totalAssignedJobs": f.assigned}})
	})
	on("close messages", "DELETE"+sets+"/3/sessions/{id}", func(r *http.Request, _ []byte) (int, string) {
		if r.PathValue("id") == f.owner {
			f.owner = ""
		}
		return 204, ""
	})
	on("acquire jobs", "POST"+sets+"/3/acquirejobs", func(_ *http.Request, body []byte) (int, string) {
		f.askedFor = string(body)
		return 200, `{"count":1,"value":[1]}`
	})
	on("get message", "GET queue.test/q", func(r *http.Request, _ []byte) (int, string) {
		f.capacity = r.Header.Get(scaleset.HeaderScaleSetMaxCapacity)
		if f.wait(r, 50*time.Second, func() bool { return len(f.queue) > 0 }) {
			return 200, f.queue[0]
		}
		return 202, ""
	})
	on("delete message", "DELETE queue.test/q/{id}", func(*http.Request, []byte) (int, string) {
		f.queue = f.queue[1:]
		return 204, ""
	})
	on("register", "POST"+sets+"/3/generatejitconfig", func(_ *http.Request, body []byte) (int, string) {
		if f.scaleSet == nil {
			return exception(404, "RunnerScaleSetNotFoundException")
		}
		var in struct{ Name string }
		_ = json.Unmarshal(body, &in)
		if f.state().Name != in.Name {
			f.t.Error("T2: name not saved before registration")
		}
		if f.runners[in.Name] != nil {
			f.duplicates++
			return exception(409, "TaskAgentExistsException")
		}
		id, _ := strconv.Atoi(f.id())
		f.runners[in.Name] = &fakeRunner{id: id}
		return reply(200, map[string]any{"runner": map[string]any{"id": id, "name": in.Name}, "encodedJITConfig": f.jit(id)})
	})
}

// wait holds a poll until ready or for d. It gives up the lock meanwhile.
func (f *fake) wait(r *http.Request, d time.Duration, ready func() bool) bool {
	end := time.After(d)
	for !ready() {
		changed := f.changed
		f.mu.Unlock()
		select {
		case <-changed:
			f.mu.Lock()
		case <-end:
			f.mu.Lock()
			return false
		case <-r.Context().Done():
			f.mu.Lock()
			return false
		}
	}
	return true
}

// jit builds a configuration as GitHub does, with capital letters, numbers as strings and a byte order mark.
func (f *fake) jit(id int) string {
	k := testKey()
	params, _ := json.Marshal(map[string][]byte{"exponent": {1, 0, 1}, "modulus": k.N.Bytes(), "d": k.D.Bytes(),
		"p": k.Primes[0].Bytes(), "q": k.Primes[1].Bytes(), "dp": {1}, "dq": {1}, "inverseQ": {1}})
	credentials := map[string]any{"ClientId": strconv.Itoa(id), "AuthorizationUrl": "http://login.test/token"}
	if f.pss {
		credentials["requireFipsCryptography"] = "True"
	}
	c, _ := json.Marshal(map[string]any{"scheme": "OAuth", "data": credentials})
	files, _ := json.Marshal(map[string][]byte{
		".runner": []byte("\xef\xbb\xbf" + runnerFile), ".credentials": c, ".credentials_rsaparams": params})
	return base64.StdEncoding.EncodeToString(files)
}

const runnerFile = `{"AgentId":"1","AgentName":"demo-1","ServerUrlV2":"http://broker.test/","UseV2Flow":"true"}`

func (f *fake) login(_ *http.Request, body []byte) (int, string) {
	form, _ := url.ParseQuery(string(body))
	parts := strings.Split(form.Get("client_assertion"), ".")
	if len(parts) != 3 || form.Get("grant_type") != "client_credentials" ||
		form.Get("client_assertion_type") != "urn:ietf:params:oauth:client-assertion-type:jwt-bearer" {
		f.t.Error("login without an assertion")
		return 400, `{"error":"invalid_request"}`
	}
	var header struct{ Typ, Alg string }
	var claims struct {
		Iss, Sub, Aud, Jti string
		Nbf, Iat, Exp      int64
	}
	for i, into := range []any{&header, &claims} {
		b, _ := base64.RawURLEncoding.DecodeString(parts[i])
		_ = json.Unmarshal(b, into)
	}
	sig, _ := base64.RawURLEncoding.DecodeString(parts[2])
	sum := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	var err error
	if f.pss {
		err = rsa.VerifyPSS(&testKey().PublicKey, crypto.SHA256, sum[:], sig,
			&rsa.PSSOptions{SaltLength: rsa.PSSSaltLengthEqualsHash})
	} else {
		err = rsa.VerifyPKCS1v15(&testKey().PublicKey, crypto.SHA256, sum[:], sig)
	}
	now := time.Now().Unix()
	if err != nil || header.Typ != "JWT" || header.Alg != map[bool]string{false: "RS256", true: "PS256"}[f.pss] ||
		claims.Iss == "" || claims.Iss != claims.Sub || claims.Aud != "http://login.test/token" ||
		claims.Nbf > now || claims.Iat > now || claims.Exp <= now || claims.Exp > now+300 ||
		claims.Jti == "" || f.assertions[claims.Jti] {
		f.t.Errorf("invalid assertion: %v %+v %+v", err, header, claims)
	}
	f.assertions[claims.Jti] = true
	for _, x := range f.runners {
		if strconv.Itoa(x.id) == claims.Iss {
			token := mark + f.id()
			f.tokens[token] = time.Now().Add(tokenLife)
			return reply(200, map[string]any{"access_token": token, "expires_in": int(tokenLife.Seconds())})
		}
	}
	return 400, `{"error":"invalid_client","error_description":"` + mark + `"}`
}

func (f *fake) authorized(r *http.Request) {
	token, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if time.Until(f.tokens[token]) < 5*time.Minute {
		f.t.Errorf("T4: %s without a token that lives 5 more minutes", r.URL.Path)
	}
}

func (f *fake) brokerRoutes(on register) {
	on("open session", "POST broker.test/session", func(r *http.Request, body []byte) (int, string) {
		f.authorized(r)
		var in struct {
			BrokerSession bool
			Agent         struct {
				ID            int
				Name, Version string
			}
		}
		_ = json.Unmarshal(body, &in)
		if f.state().JIT == "" {
			f.t.Error("T2: credentials not saved before the session")
		}
		x := f.runners[in.Agent.Name]
		if x == nil || f.over {
			return brokerError(404, "RunnerNotFound")
		}
		if in.Agent.ID != x.id || in.Agent.Version != "2.300.0" || !in.BrokerSession {
			f.t.Errorf("unexpected session request %s", body)
		}
		if x.session != "" && (x.polling > 0 || time.Since(x.lastSeen) < sessionLife) {
			return 409, ""
		}
		x.session, x.lastSeen = "session-"+f.id(), time.Now()
		return reply(201, map[string]any{
			"sessionId": x.session, "ownerName": "brigada", "brokerSession": true, "assignmentQueued": false,
		})
	})
	on("close session", "DELETE broker.test/session", func(r *http.Request, _ []byte) (int, string) {
		for _, x := range f.runners {
			if x.session == r.FormValue("sessionId") {
				x.session = ""
				return 204, ""
			}
		}
		return brokerError(400, "RunnerSessionInvalid")
	})
	on("acknowledge", "POST broker.test/acknowledge", func(r *http.Request, body []byte) (int, string) {
		f.authorized(r)
		if string(body) != `{"runnerRequestId":"`+f.job+`"}` {
			f.t.Errorf("unexpected acknowledgement %s", body)
		}
		return 200, ""
	})
	on("poll", "GET broker.test/message", func(r *http.Request, _ []byte) (int, string) {
		f.authorized(r)
		q := r.URL.Query()
		if q.Get("runnerVersion") != "2.300.0" || q.Get("os") != "Linux" || q.Get("disableUpdate") != "true" {
			f.t.Errorf("unexpected poll query %v", q)
		}
		if want := map[bool]string{false: "Online", true: "Busy"}[f.acquiredBy != 0]; q.Get("status") != want {
			f.t.Errorf("T5: polled as %s, want %s", q.Get("status"), want)
		}
		if f.state().SessionID != q.Get("sessionId") {
			f.t.Error("T2: session not saved before polling")
		}
		x := f.runners[name]
		if x == nil {
			return brokerError(404, "RunnerNotFound")
		}
		if x.session == "" || x.session != q.Get("sessionId") {
			return brokerError(400, "RunnerSessionInvalid")
		}
		x.polling++
		defer func() { x.polling--; x.lastSeen = time.Now() }()
		f.wait(r, idlePoll, func() bool {
			return len(f.messages) > 0 || f.job != "" && f.acquiredBy == 0 || f.over || x.session == ""
		})
		switch {
		case f.over || x.session == "":
			x.session = ""
			return brokerError(400, "RunnerSessionInvalid")
		case len(f.messages) > 0:
			m := f.messages[0]
			f.messages = f.messages[1:]
			return 200, m
		case f.job != "" && f.acquiredBy == 0:
			body, _ := json.Marshal(map[string]any{"runner_request_id": f.job, "run_service_url": "http://run.test/7/",
				"billing_owner_id": "B_1", "should_acknowledge": true})
			return reply(200, map[string]any{
				"messageId": 7836648324249592202, "messageType": "RunnerJobRequest", "body": string(body),
			})
		}
		return 202, ""
	})
}

func jwt(expires time.Time) string {
	part := base64.RawURLEncoding.EncodeToString
	claims := fmt.Appendf(nil, `{"exp":%d}`, expires.Unix())
	return part([]byte(`{"alg":"RS256","typ":"JWT"}`)) + "." + part(claims) + "." + mark
}

var (
	jobExpires = time.Date(2000, 1, 2, 0, 0, 0, 0, time.UTC)
	jobToken   = jwt(jobExpires)
	jobMessage = `{ "plan":{"planId":"p1"},"jobId":"` + jobID + `","jobDisplayName":"build (a)","billingOwnerId":"B_1",
		"contextData":{"github":{"t":2,"d":[{"k":"repository","v":"octo/demo"},{"k":"run_id","v":"42"}]},
		"job":{"t":2,"d":[{"k":"workflow_ref","v":"octo/demo/.github/workflows/ci.yaml@refs/heads/main"}]}},
		"resources":{"endpoints":[{"name":"SystemVssConnection","url":"http://run.test/7/",
		"authorization":{"parameters":{"AccessToken":"` + jobToken + `"}}}]}}`
)

var errKube = errors.New("the API server is away")

func repeat[T any](n int, v T) []T { return slices.Repeat([]T{v}, n) }

func broken(code int, kind string) answer {
	code, body := brokerError(code, kind)
	return answer{code: code, body: body}
}

func refusal(code int) answer {
	code, body := runError(code)
	return answer{code: code, body: body}
}

func (f *fake) failures() string { return fmt.Sprint(slices.Sorted(maps.Keys(f.failed))) }
