package sizing

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zebradil/brigada/internal/core"
)

var (
	ciCheck = core.Key{Repository: "Octo/App", Workflow: "Octo/ci/.github/workflows/ci.yaml@refs/heads/main",
		Job: "CI / Check"}
	defaultSize = core.Size{CPU: 1, MemoryRequest: 6 * gib, MemoryLimit: 6 * gib, Reason: byDefault}
)

const labels = `{repo="octo/app",workflow="octo/ci/.github/workflows/ci.yaml",job="ci / check"}`

var measured = core.Measurement{EndedAt: time.Date(2026, 12, 21, 2, 33, 4, 0, time.UTC), Duration: 33,
	WorkingSetMax: 2147483648, MemoryPeak: 2684354560, CPU: 20.5, MemoryPressureFull: 0.1, CPUPressureSome: 0.3}

// newSizer returns a sizer that talks to handler, and its log. Create it inside the synctest bubble, if there is one.
func newSizer(t *testing.T, c Config, handler http.HandlerFunc) (*Sizer, *syncBuffer) {
	t.Helper()
	if c.DefaultMemory == 0 {
		c.DefaultCPU, c.DefaultMemory = defaultSize.CPU, defaultSize.MemoryLimit
	}
	logs := &syncBuffer{}
	s, err := New(c, slog.New(slog.NewJSONHandler(logs, nil)), httptest.NewTestServer(t, handler).Client())
	if err != nil {
		t.Fatal(err)
	}
	return s, logs
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

// history is a query result with one run of ci / check per working set value.
func history(ws ...string) string {
	var values, ones []string
	for i, v := range ws {
		values = append(values, fmt.Sprintf(`[%d,%q]`, 1766280000+i*3600, v))
		ones = append(ones, fmt.Sprintf(`[%d,"1"]`, 1766280000+i*3600))
	}
	return fmt.Sprintf(`{"status":"success","data":{"resultType":"matrix","result":[`+
		`{"metric":{"__name__":"ci_job_memory_working_set_max_bytes","job":"ci / check"},"values":[%s]},`+
		`{"metric":{"__name__":"ci_job_record_complete","job":"ci / check"},"values":[%s]}]}}`,
		strings.Join(values, ","), strings.Join(ones, ","))
}

func TestS2_SizeFromHistory(t *testing.T) {
	var got *http.Request
	c := Config{HistoryURL: "http://history/prometheus/"}
	s, logs := newSizer(t, c, func(w http.ResponseWriter, r *http.Request) {
		got = r
		io.WriteString(w, history("1073741824", "536870912", "805306368"))
	})
	want := core.Size{CPU: 1, MemoryRequest: 1.25 * gib, MemoryLimit: 1.25 * gib, Reason: byHistory}
	if size := s.Size(t.Context(), ciCheck); size != want {
		t.Errorf("size %+v, want %+v", size, want)
	}
	if got.URL.Path != "/prometheus/api/v1/query" {
		t.Errorf("path %s", got.URL.Path)
	}
	const query = `{__name__=~"ci_job_(memory_working_set_max_bytes|memory_limit_bytes|cpu_seconds|duration_seconds|` +
		`oom_killed|record_complete)",repo="octo/app",workflow="octo/ci/.github/workflows/ci.yaml",` +
		`job=~"ci / check( \\(.*\\))?"}[30d]`
	if q := got.URL.Query().Get("query"); q != query {
		t.Errorf("query %s\nwant  %s", q, query)
	}
	var line map[string]any
	if err := json.Unmarshal([]byte(logs.String()), &line); err != nil {
		t.Fatalf("want one JSON line: %v\n%s", err, logs)
	}
	if line["repo"] != "octo/app" || line["job"] != "ci / check" || line["reason"] != byHistory || line["runs"] != 3.0 ||
		line["memory_limit_bytes"] != 1.25*gib {
		t.Errorf("log %v", line)
	}
}

// matrix is a query result with all six series of runs; an incomplete run has only those that need no measurement.
func matrix(t *testing.T, runs []run) string {
	t.Helper()
	var result []map[string]any
	for _, r := range runs {
		samples := map[string]float64{"memory_limit_bytes": r.limit, "oom_killed": b2f(r.oom),
			"record_complete": b2f(r.complete)}
		if r.complete {
			samples["memory_working_set_max_bytes"], samples["cpu_seconds"], samples["duration_seconds"] = r.ws, r.cpu, r.dur
		}
		for name, v := range samples {
			result = append(result, map[string]any{
				"metric": map[string]string{"__name__": "ci_job_" + name, "job": r.job},
				"values": [][2]any{{float64(r.at.UnixMilli()) / 1000, fmt.Sprint(v)}},
			})
		}
	}
	b, err := json.Marshal(map[string]any{"status": "success", "data": map[string]any{"result": result}})
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// S2: the whole way from six series to a size. Leg a has 27 runs, one per hour: 5 old ones that used more memory, 15 of
// 1 GiB, an OOM kill as the sixth newest finished run, 5 more of 1 GiB, and an incomplete one. Leg b has 2 newer runs.
func TestS2_SizeFromAllSeries(t *testing.T) {
	var all []run
	add := func(r run) {
		r.at = t0.Add(time.Duration(len(all))*time.Hour + 123*time.Millisecond)
		all = append(all, r)
	}
	normal := run{job: "test (a)", ws: gib, limit: 3 * gib, cpu: 90, dur: 60, complete: true}
	heavy, oom, other := normal, normal, normal
	heavy.ws = 2 * gib
	oom.ws, oom.oom = 2.9*gib, true
	other.job, other.ws = "test (b)", 4*gib
	for i := range 26 {
		switch {
		case i < 5:
			add(heavy)
		case i == 20:
			add(oom)
		default:
			add(normal)
		}
	}
	add(run{job: "test (a)", limit: 3 * gib})
	add(other)
	add(other)
	s, logs := newSizer(t, Config{HistoryURL: "http://history"}, func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, matrix(t, all))
	})
	for job, want := range map[string]core.Size{
		"test (a)": {CPU: 1.5, MemoryRequest: 6 * gib, MemoryLimit: 6 * gib, Reason: byOOM},
		"test (b)": {CPU: 1.5, MemoryRequest: 5 * gib, MemoryLimit: 5 * gib, Reason: byMatrix},
	} {
		if got := s.Size(t.Context(), core.Key{Repository: "octo/app", Workflow: "w", Job: job}); got != want {
			t.Errorf("%s: size %+v, want %+v", job, got, want)
		}
	}
	// The bump hides leg a's figure from history: 20 runs without the heavy ones.
	if l := logs.String(); strings.Count(l, `"runs":20`) != 2 ||
		!strings.Contains(l, `"history_ws_max_bytes":1073741824,`) {
		t.Errorf("log %s", l)
	}
	exact, legs, err := s.runs(t.Context(), key{job: "test (b)"})
	if err != nil || len(legs) != len(all) || len(exact) != 2 {
		t.Fatalf("%d legs, %d exact, %v", len(legs), len(exact), err)
	}
	if got := newestFirst(exact)[0]; !got.at.Equal(all[len(all)-1].at) {
		t.Errorf("time %v, want %v", got.at, all[len(all)-1].at)
	}
}

func TestS2_MemoryCap(t *testing.T) {
	c := Config{HistoryURL: "http://history", MemoryCap: gib}
	s, _ := newSizer(t, c, func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, history("1073741824", "1073741824", "1073741824"))
	})
	if got := s.Size(t.Context(), ciCheck); got.MemoryLimit != gib {
		t.Errorf("limit %d, want the cap", got.MemoryLimit)
	}
}

func TestS2_Factors(t *testing.T) {
	killed := run{job: "ci / check", at: t0.Add(3 * time.Hour), limit: 2 * gib, oom: true}
	for name, tc := range map[string]struct {
		runs []run
		want core.Size
	}{
		"history": {runs("ci / check", 1, 1, 1),
			core.Size{CPU: 1, MemoryRequest: 1.5 * gib, MemoryLimit: 1.5 * gib, Reason: byHistory}},
		"OOM kill": {append(runs("ci / check", 1, 1, 1), killed),
			core.Size{CPU: 1, MemoryRequest: 6 * gib, MemoryLimit: 6 * gib, Reason: byOOM}},
	} {
		c := Config{HistoryURL: "http://history", MemoryFactor: 1.5, OOMFactor: 3}
		s, _ := newSizer(t, c, func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, matrix(t, tc.runs)) })
		if got := s.Size(t.Context(), ciCheck); got != tc.want {
			t.Errorf("%s: size %+v, want %+v", name, got, tc.want)
		}
	}
}

// S2: the repository's limit replaces the default's, and request = limit.
func TestS2_Default(t *testing.T) {
	s, _ := newSizer(t, Config{
		DefaultCPU:              0.0701,
		DefaultMemory:           6 * gib,
		MemoryLimitByRepository: map[string]int64{"Octo/Small": 2 * gib, "octo/big": 10 * gib},
	}, func(http.ResponseWriter, *http.Request) { t.Error("a query without a history URL") })
	for repo, want := range map[string]int64{"octo/app": 6 * gib, "octo/SMALL": 2 * gib, "Octo/Big": 10 * gib} {
		got := s.Size(t.Context(), core.Key{Repository: repo, Workflow: "w", Job: "j"})
		if got != (core.Size{CPU: 0.071, MemoryRequest: want, MemoryLimit: want, Reason: byDefault}) {
			t.Errorf("%s: %+v", repo, got)
		}
	}
}

// S3: whatever the database answers, the job gets a size.
func TestS3_BadHistoryGivesDefault(t *testing.T) {
	// The repository's limit, to see that it survives too.
	def := core.Size{CPU: 1, MemoryRequest: 5 * gib, MemoryLimit: 5 * gib, Reason: byDefault}
	good := history("1073741824", "1073741824", "1073741824")
	for name, tc := range map[string]struct {
		status  int
		body    string
		want    core.Size
		wantErr bool
	}{
		"5xx with a good body": {502, good, def, true},
		"error status":         {200, `{"status":"error","error":"boom"}`, def, true},
		"malformed":            {200, good[:len(good)-9], def, true},
		"not JSON":             {200, "<html>", def, true},
		"wrong types": {200, `{"status":"success","data":{"result":[{"values":[[null,7],["x"]]}]}}`,
			def, false},
		"empty":            {200, `{"status":"success","data":{"result":[]}}`, def, false},
		"only NaN and Inf": {200, history("NaN", "NaN", "+Inf"), def, false},
		"one NaN": {200, history("NaN", "1073741824", "1073741824"),
			core.Size{CPU: 1, MemoryRequest: 1.25 * gib, MemoryLimit: 1.25 * gib, Reason: byHistory}, false},
		"two runs above the default": {200, history("6442450944", "1073741824"),
			core.Size{CPU: 1, MemoryRequest: 7.5 * gib, MemoryLimit: 7.5 * gib, Reason: byDefault}, false},
	} {
		t.Run(name, func(t *testing.T) {
			c := Config{HistoryURL: "http://history", MemoryLimitByRepository: map[string]int64{"octo/app": 5 * gib}}
			s, logs := newSizer(t, c, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				io.WriteString(w, tc.body)
			})
			if got := s.Size(t.Context(), ciCheck); got != tc.want {
				t.Errorf("size %+v, want %+v", got, tc.want)
			}
			if got := strings.Contains(logs.String(), "history_error"); got != tc.wantErr {
				t.Errorf("history_error logged: %v\n%s", got, logs)
			}
		})
	}
}

// S3 and C4: a slow answer costs 2 seconds, also when only its body is slow, and the log holds no URL.
func TestS3_SlowHistory(t *testing.T) {
	for name, start := range map[string]string{"no answer": "", "slow body": `{"status":`} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, logs := newSizer(t, Config{HistoryURL: "http://user:secret@history"},
					func(w http.ResponseWriter, r *http.Request) {
						if start != "" {
							io.WriteString(w, start)
							_ = http.NewResponseController(w).Flush()
						}
						<-r.Context().Done()
					})
				begin := time.Now()
				if got := s.Size(t.Context(), ciCheck); got != defaultSize {
					t.Errorf("size %+v", got)
				}
				if d := time.Since(begin); d != 2*time.Second {
					t.Errorf("took %v", d)
				}
				if l := logs.String(); !strings.Contains(l, "history_error") || strings.Contains(l, "query=") ||
					strings.Contains(l, "user") {
					t.Errorf("log %s", l)
				}
			})
		})
	}
}

// C4: http.Client quotes a Location header that it cannot parse.
func TestC4_BadRedirect(t *testing.T) {
	s, logs := newSizer(t, Config{HistoryURL: "http://history"}, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Location", "http://user:secret@[bad?token=secret")
		w.WriteHeader(http.StatusFound)
	})
	if got := s.Size(t.Context(), ciCheck); got != defaultSize {
		t.Errorf("size %+v", got)
	}
	if l := logs.String(); !strings.Contains(l, `"history_error":"query: no valid answer"`) ||
		strings.Contains(l, "secret") {
		t.Errorf("log %s", l)
	}
}

// importer answers with the statuses in turn, then with 204, and keeps what it accepted.
type importer struct {
	mu       sync.Mutex
	statuses []int
	attempts []time.Time
	accepted []string
}

func (i *importer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	i.mu.Lock()
	defer i.mu.Unlock()
	i.attempts = append(i.attempts, time.Now())
	status := http.StatusNoContent
	if len(i.statuses) > 0 {
		status, i.statuses = i.statuses[0], i.statuses[1:]
	}
	if status == http.StatusNoContent {
		i.accepted = append(i.accepted, string(body))
	}
	w.WriteHeader(status)
}

func (i *importer) tried() []time.Time {
	i.mu.Lock()
	defer i.mu.Unlock()
	return slices.Clone(i.attempts)
}

func failures(n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = http.StatusServiceUnavailable
	}
	return out
}

// start runs s until the returned function is called, which returns after Run did.
func start(t *testing.T, s *Sizer) (stop func()) {
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.Run(ctx)
	}()
	return func() {
		cancel()
		<-done
	}
}

// S4 and S5: the samples of a run, measured or not.
func TestS4_Samples(t *testing.T) {
	ended := time.Date(2026, 12, 21, 2, 33, 10, 0, time.UTC)
	size := core.Size{CPU: 1.5, MemoryRequest: gib, MemoryLimit: 4 * gib, Reason: byHistory}
	const jobEnd, podEnd = " 1797820384000", " 1797820390000"
	unmeasured := []string{
		"ci_job_memory_limit_bytes" + labels + " 4294967296" + podEnd,
		"ci_job_oom_killed" + labels + " 0" + podEnd,
		"ci_job_record_complete" + labels + " 0" + podEnd,
		"ci_job_recommended_memory_limit_bytes" + labels + " 4294967296" + podEnd,
		"ci_job_recommended_cpu_request" + labels + " 1.5" + podEnd,
	}
	for name, tc := range map[string]struct {
		usage core.Usage
		want  []string
	}{
		"complete": {core.Usage{EndedAt: ended, Size: size, MemoryLimit: 5 * gib, Measured: measured}, []string{
			"ci_job_memory_limit_bytes" + labels + " 5368709120" + jobEnd,
			"ci_job_oom_killed" + labels + " 0" + jobEnd,
			"ci_job_record_complete" + labels + " 1" + jobEnd,
			"ci_job_memory_working_set_max_bytes" + labels + " 2147483648" + jobEnd,
			"ci_job_memory_peak_bytes" + labels + " 2684354560" + jobEnd,
			"ci_job_cpu_seconds" + labels + " 20.5" + jobEnd,
			"ci_job_duration_seconds" + labels + " 33" + jobEnd,
			"ci_job_memory_pressure_full_seconds" + labels + " 0.1" + jobEnd,
			"ci_job_cpu_pressure_some_seconds" + labels + " 0.3" + jobEnd,
			"ci_job_recommended_memory_limit_bytes" + labels + " 4294967296" + jobEnd,
			"ci_job_recommended_cpu_request" + labels + " 1.5" + jobEnd,
			"ci_job_recommendation_exceeded" + labels + " 0" + jobEnd,
		}},
		"not measured":          {core.Usage{EndedAt: ended, Size: size, MemoryLimit: 4 * gib}, unmeasured},
		"unknown applied limit": {core.Usage{EndedAt: ended, Size: size}, unmeasured},
		"OOM kill, not measured": {core.Usage{EndedAt: ended, Size: size, MemoryLimit: 4 * gib, OOMKilled: true}, []string{
			"ci_job_memory_limit_bytes" + labels + " 4294967296" + podEnd,
			"ci_job_oom_killed" + labels + " 1" + podEnd,
			"ci_job_record_complete" + labels + " 0" + podEnd,
			"ci_job_recommended_memory_limit_bytes" + labels + " 4294967296" + podEnd,
			"ci_job_recommended_cpu_request" + labels + " 1.5" + podEnd,
			"ci_job_recommendation_exceeded" + labels + " 1" + podEnd,
		}},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				im := &importer{}
				s, _ := newSizer(t, Config{ImportURL: "http://import"}, im.ServeHTTP)
				stop := start(t, s)
				s.Record(ciCheck, tc.usage)
				synctest.Wait()
				if len(im.accepted) != 1 {
					t.Fatalf("%d imports before the end, want 1", len(im.accepted))
				}
				stop()
				for _, line := range tc.want {
					if !strings.Contains(im.accepted[0], line+"\n") {
						t.Errorf("import lacks %q", line)
					}
				}
				if n := strings.Count(im.accepted[0], "\n"); n != len(tc.want) {
					t.Errorf("%d samples, want %d:\n%s", n, len(tc.want), im.accepted[0])
				}
			})
		})
	}
}

func TestExceeded(t *testing.T) {
	for _, tc := range []struct {
		ws, rec, applied float64
		oom, want        bool
	}{
		{1 * gib, 2 * gib, 6 * gib, false, false},
		{3 * gib, 2 * gib, 6 * gib, false, true},
		{5.9 * gib, 6 * gib, 6 * gib, true, true},  // killed at the recommended size
		{3.9 * gib, 8 * gib, 4 * gib, true, false}, // killed below a bigger recommendation
	} {
		if got := exceeded(tc.ws, tc.rec, tc.applied, tc.oom); got != tc.want {
			t.Errorf("exceeded(%+v) = %v", tc, got)
		}
	}
}

func TestExpositionEscapesLabels(t *testing.T) {
	got := string(exposition(key{"r", "w", "a\"b\\c\nd"}, time.UnixMilli(5), map[string]float64{"m": 1}))
	if want := `m{repo="r",workflow="w",job="a\"b\\c\nd"} 1 5` + "\n"; got != want {
		t.Errorf("got %s, want %s", got, want)
	}
}

func TestS4_LogsOnlyWithoutImportURL(t *testing.T) {
	s, logs := newSizer(t, Config{}, func(http.ResponseWriter, *http.Request) { t.Error("a write") })
	s.Record(ciCheck, core.Usage{Measured: measured})
	if len(s.waiting()) != 0 || strings.Count(logs.String(), "\n") != 1 ||
		!strings.Contains(logs.String(), `"ci_job_record_complete":1`) {
		t.Errorf("%d waiting, log %s", len(s.waiting()), logs)
	}
}

func TestS4_RetryKeepsTimestamp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		im := &importer{statuses: failures(3)}
		s, _ := newSizer(t, Config{ImportURL: "http://import"}, im.ServeHTTP)
		defer start(t, s)()
		begin := time.Now()
		s.Record(ciCheck, core.Usage{Measured: measured})
		time.Sleep(10 * time.Minute)
		synctest.Wait()
		for i, at := range im.attempts {
			if want := time.Duration(i) * retryEvery; at.Sub(begin) != want {
				t.Errorf("attempt %d after %v, want %v", i, at.Sub(begin), want)
			}
		}
		if len(im.attempts) != 4 || len(im.accepted) != 1 || !strings.Contains(im.accepted[0], " 1797820384000\n") {
			t.Errorf("%d attempts, accepted %q", len(im.attempts), im.accepted)
		}
	})
}

func TestS4_GivesUpAfter20Retries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		im := &importer{statuses: failures(100)}
		s, logs := newSizer(t, Config{ImportURL: "http://import"}, im.ServeHTTP)
		defer start(t, s)()
		s.Record(ciCheck, core.Usage{})
		time.Sleep(time.Hour)
		synctest.Wait()
		if len(im.attempts) != 21 || len(s.waiting()) != 0 || !strings.Contains(logs.String(), "job usage dropped") {
			t.Errorf("%d attempts, %d waiting", len(im.attempts), len(s.waiting()))
		}
	})
}

// S4: while the endpoint hangs, one attempt per tick; more would use up the time between the ticks.
func TestS4_NoAnswerEndsThePass(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		im := &importer{}
		s, _ := newSizer(t, Config{ImportURL: "http://import"}, func(w http.ResponseWriter, r *http.Request) {
			im.ServeHTTP(httptest.NewRecorder(), r)
			<-r.Context().Done()
		})
		for range 3 {
			s.Record(ciCheck, core.Usage{})
		}
		begin := time.Now()
		stop := start(t, s)
		time.Sleep(2*retryEvery + writeTimeout + time.Second)
		stop()
		var got []time.Duration
		for _, at := range im.tried() {
			got = append(got, at.Sub(begin))
		}
		// The last one is the attempt at the end.
		if want := []time.Duration{0, retryEvery, 2 * retryEvery, 71 * time.Second}; !slices.Equal(got, want) {
			t.Errorf("attempts at %v, want %v", got, want)
		}
	})
}

// S4: a record that the endpoint always rejects does not hold up the others, neither at a tick nor at the end.
func TestS4_RejectionDoesNotBlock(t *testing.T) {
	for name, atEnd := range map[string]bool{"tick": false, "end": true} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				bad, good := &importer{statuses: failures(100)}, &importer{statuses: failures(1)}
				if atEnd {
					good.statuses = nil
				}
				s, _ := newSizer(t, Config{ImportURL: "http://import"}, func(w http.ResponseWriter, r *http.Request) {
					body, _ := io.ReadAll(r.Body)
					r.Body = io.NopCloser(bytes.NewReader(body))
					if strings.HasSuffix(string(body), " 1\n") {
						bad.ServeHTTP(w, r)
					} else {
						good.ServeHTTP(w, r)
					}
				})
				for i := range 2 {
					s.Record(ciCheck, core.Usage{EndedAt: time.UnixMilli(int64(i + 1))})
				}
				ctx, cancel := context.WithCancel(t.Context())
				if atEnd {
					cancel()
				} else {
					time.AfterFunc(retryEvery+time.Second, cancel)
				}
				begin := time.Now()
				s.Run(ctx)
				if len(good.accepted) != 1 || len(s.waiting()) != 1 {
					t.Fatalf("%d accepted, %d waiting; want 1 and 1", len(good.accepted), len(s.waiting()))
				}
				if at := good.attempts[len(good.attempts)-1].Sub(begin); !atEnd && at != retryEvery {
					t.Errorf("accepted after %v, want the first tick", at)
				}
			})
		})
	}
}

func TestS4_NewRecordRetriesNoOther(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		im := &importer{statuses: failures(2)}
		s, _ := newSizer(t, Config{ImportURL: "http://import"}, im.ServeHTTP)
		defer start(t, s)()
		for want := range 2 {
			s.Record(ciCheck, core.Usage{})
			synctest.Wait()
			if n := len(im.tried()); n != want+1 {
				t.Errorf("%d attempts after %d records", n, want+1)
			}
		}
	})
}

func TestS4_RedirectIsNoSuccess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, logs := newSizer(t, Config{ImportURL: "http://import/write"}, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/write" {
				http.Redirect(w, r, "/login", http.StatusFound)
			}
		})
		s.Record(ciCheck, core.Usage{})
		start(t, s)()
		if len(s.waiting()) != 1 || !strings.Contains(logs.String(), "import: HTTP 302") {
			t.Errorf("%d waiting, log %s", len(s.waiting()), logs)
		}
		if s.http.CheckRedirect != nil {
			t.Error("the caller's client was changed")
		}
	})
}

// S4: the attempt that shutdown cuts off is not the last of the 20 retries; the one after it is.
func TestS4_CutOffAttemptDoesNotCount(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		im := &importer{statuses: failures(maxRetries)}
		var hung atomic.Bool
		s, _ := newSizer(t, Config{ImportURL: "http://import"}, func(w http.ResponseWriter, r *http.Request) {
			if len(im.tried()) == maxRetries && !hung.Swap(true) {
				_, _ = io.Copy(io.Discard, r.Body)
				<-r.Context().Done()
				return
			}
			im.ServeHTTP(w, r)
		})
		stop := start(t, s)
		s.Record(ciCheck, core.Usage{})
		time.Sleep(maxRetries*retryEvery + time.Second)
		stop()
		if !hung.Load() || len(im.accepted) != 1 {
			t.Errorf("hung %v, %d accepted; want true and 1", hung.Load(), len(im.accepted))
		}
	})
}

func TestS4_UnknownEndIsNow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, _ := newSizer(t, Config{ImportURL: "http://import"}, nil)
		s.Record(ciCheck, core.Usage{})
		if at := s.waiting()[0].at; !at.Equal(time.Now()) {
			t.Errorf("recorded at %v, want now", at)
		}
	})
}

func TestS4_OverflowDropsOldest(t *testing.T) {
	s, logs := newSizer(t, Config{ImportURL: "http://import"}, nil)
	for i := range maxUnsent + 2 {
		s.Record(ciCheck, core.Usage{EndedAt: time.UnixMilli(int64(i + 1))})
	}
	w := s.waiting()
	if len(w) != maxUnsent || w[0].at.UnixMilli() != 3 || w[maxUnsent-1].at.UnixMilli() != maxUnsent+2 {
		t.Errorf("%d waiting, from %v to %v", len(w), w[0].at, w[len(w)-1].at)
	}
	if n := strings.Count(logs.String(), "dropped the oldest"); n != 2 {
		t.Errorf("%d warnings, want 2", n)
	}
}

// Record returns at once while the endpoint hangs, and the end of ctx starts the last attempt.
func TestS4_LastAttempt(t *testing.T) {
	for name, recovers := range map[string]bool{"endpoint is back": true, "endpoint hangs": false} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				im := &importer{}
				up := make(chan struct{})
				c := Config{ImportURL: "http://import/?token=secret"}
				s, logs := newSizer(t, c, func(w http.ResponseWriter, r *http.Request) {
					select {
					case <-up:
						im.ServeHTTP(w, r)
					default:
						_, _ = io.Copy(io.Discard, r.Body) // the server notices a lost client only after the body
						<-r.Context().Done()
					}
				})
				stop := start(t, s)
				begin := time.Now()
				for range 3 {
					s.Record(ciCheck, core.Usage{EndedAt: t0})
				}
				if d := time.Since(begin); d != 0 {
					t.Errorf("Record blocked for %v", d)
				}
				time.Sleep(writeTimeout / 2) // the first write is under way
				if recovers {
					close(up)
				}
				begin = time.Now()
				stop()
				want, took := 3, time.Duration(0)
				if !recovers {
					want, took = 0, lastTimeout
				}
				if d := time.Since(begin); len(im.accepted) != want || d != took {
					t.Errorf("%d accepted after %v, want %d after %v", len(im.accepted), d, want, took)
				}
				if lost := strings.Contains(logs.String(), `"count":3`); lost == recovers {
					t.Errorf("loss logged: %v", lost)
				}
				if strings.Contains(logs.String(), "secret") {
					t.Errorf("log holds the URL: %s", logs)
				}
			})
		})
	}
}

func TestNewRejectsBadConfig(t *testing.T) {
	limits := func(m map[string]int64) Config {
		return Config{DefaultCPU: 1, DefaultMemory: 1, MemoryLimitByRepository: m}
	}
	for name, c := range map[string]Config{
		"no CPU":          {DefaultMemory: 1},
		"CPU is NaN":      {DefaultCPU: math.NaN(), DefaultMemory: 1},
		"CPU is infinite": {DefaultCPU: math.Inf(1), DefaultMemory: 1},
		"no memory":       {DefaultCPU: 1},
		"negative memory": {DefaultCPU: 1, DefaultMemory: -1},
		"negative cap":    {DefaultCPU: 1, DefaultMemory: 1, MemoryCap: -1},
		"factor below 1":  {DefaultCPU: 1, DefaultMemory: 1, MemoryFactor: 0.9},
		"factor is NaN":   {DefaultCPU: 1, DefaultMemory: 1, MemoryFactor: math.NaN()},
		"OOM factor of 1": {DefaultCPU: 1, DefaultMemory: 1, OOMFactor: 1},
		"no owner":        limits(map[string]int64{"app": 1}),
		"empty owner":     limits(map[string]int64{"/app": 1}),
		"empty name":      limits(map[string]int64{"octo/": 1}),
		"extra part":      limits(map[string]int64{"octo/app/x": 1}),
		"zero limit":      limits(map[string]int64{"octo/app": 0}),
		"same repository": limits(map[string]int64{"octo/app": 1, "Octo/App": 2}),
	} {
		if _, err := New(c, slog.New(slog.DiscardHandler), http.DefaultClient); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}
