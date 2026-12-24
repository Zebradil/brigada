package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
)

// These tests run the whole program with its real packages between a fake API server and a fake GitHub.

type logBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

type world struct {
	t       *testing.T
	hub     *gitHub
	server  *httptest.Server
	client  *fake.Clientset
	created atomic.Int64 // pods

	// Of the running program.
	listener *memoryListener
	logs     *logBuffer
	stop     context.CancelFunc
	ended    chan error
}

func play(t *testing.T, test func(t *testing.T, w *world)) {
	testKey()
	synctest.Test(t, func(t *testing.T) {
		hub := newGitHub(t)
		w := &world{t: t, hub: hub, server: httptest.NewTestServer(t, hub), client: fake.NewClientset(ownPod())}
		w.client.PrependReactor("create", "pods", func(clienttesting.Action) (bool, runtime.Object, error) {
			w.created.Add(1)
			return false, nil, nil
		})
		test(t, w)
	})
}

// sleep also waits until the program is idle again.
func sleep(d time.Duration) {
	time.Sleep(d)
	synctest.Wait()
}

func (w *world) start() {
	w.t.Helper()
	config, err := parseConfig([]byte(example(w.t)))
	if err != nil {
		w.t.Fatal(err)
	}
	config.sizing.HistoryURL, config.sizing.ImportURL = "", ""
	config.core.Repositories = []string{repository}
	w.listener = &memoryListener{conns: make(chan net.Conn), closed: make(chan struct{})}
	w.logs, w.ended = &logBuffer{}, make(chan error, 1)
	ctx, stop := context.WithCancel(w.t.Context())
	w.stop = stop
	in := inputs{settings: config, credentials: credentials{"1", 2, pemKey()}, client: w.client,
		namespace: "ci", pod: "brigada-0", listener: w.listener, transport: w.server.Client().Transport,
		log: slog.New(slog.NewJSONHandler(w.logs, nil))}
	go func() { w.ended <- run(ctx, in) }()
}

func (w *world) end() {
	w.t.Helper()
	stopping := time.Now()
	w.stop()
	if err := <-w.ended; err != nil {
		w.t.Error(err)
	}
	if d := time.Since(stopping); d > 10*time.Second {
		w.t.Errorf("R2: stopping took %s", d)
	}
	if w.hub.owner {
		w.t.Error("R2: message session not closed")
	}
	if strings.Contains(w.logs.String(), secret) {
		w.t.Errorf("C4: secret in the logs: %s", w.logs)
	}
}

func (w *world) wantMetrics(lines ...string) {
	w.t.Helper()
	_, all := w.listener.get(w.t, "/metrics")
	for _, line := range lines {
		if !strings.Contains(all, "\n"+line) {
			w.t.Errorf("/metrics lacks %s", line)
		}
	}
}

func (w *world) jobPods() []corev1.Pod {
	w.t.Helper()
	l, err := w.client.CoreV1().Pods("ci").List(w.t.Context(),
		metav1.ListOptions{LabelSelector: "brigada.zebradil.dev/kind=job"})
	if err != nil {
		w.t.Fatal(err)
	}
	return l.Items
}

func (w *world) secrets() int {
	w.t.Helper()
	l, err := w.client.CoreV1().Secrets("ci").List(w.t.Context(), metav1.ListOptions{})
	if err != nil {
		w.t.Fatal(err)
	}
	return len(l.Items)
}

// setRunner sets the state of the container runner in the only job pod.
func (w *world) setRunner(phase corev1.PodPhase, state corev1.ContainerState) {
	w.t.Helper()
	pods := w.jobPods()
	if len(pods) != 1 {
		w.t.Fatalf("%d job pods\n%s", len(pods), w.logs)
	}
	pods[0].Status = corev1.PodStatus{Phase: phase,
		ContainerStatuses: []corev1.ContainerStatus{{Name: "runner", State: state}}}
	if _, err := w.client.CoreV1().Pods("ci").UpdateStatus(w.t.Context(), &pods[0], metav1.UpdateOptions{}); err != nil {
		w.t.Fatal(err)
	}
}

// runJob offers a job and lets its container start.
func (w *world) runJob() {
	w.t.Helper()
	w.hub.change(func() { w.hub.offered, w.hub.demand = true, 1 })
	sleep(20 * time.Second)
	w.setRunner(corev1.PodRunning,
		corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}})
	sleep(90 * time.Second)
}

// endJob lets the Worker complete the job and its container exit.
func (w *world) endJob(code int32, version string) {
	w.t.Helper()
	w.hub.change(func() { w.hub.over, w.hub.demand = true, 0 })
	w.setRunner(corev1.PodFailed, corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: code,
		StartedAt: metav1.NewTime(time.Now().Add(-time.Minute)), FinishedAt: metav1.Now(),
		Message: `{"v":1,"worker_exit":` + encode(code) + `,"worker_version":"` + version + `"}`}})
	sleep(time.Minute)
}

// wantClean checks that the one job left nothing behind but an idle taker, and that brigada did not report its end.
func (w *world) wantClean() {
	w.t.Helper()
	w.hub.mu.Lock()
	defer w.hub.mu.Unlock()
	if pods, secrets := len(w.jobPods()), w.secrets(); pods != 0 || secrets != 1 || len(w.hub.runners) != 1 {
		w.t.Errorf("%d job pods, %d Secrets and %d runners are left", pods, secrets, len(w.hub.runners))
	}
	if n := w.created.Load(); n != 1 {
		w.t.Errorf("%d pods created", n)
	}
	if w.hub.capacity != "10" {
		w.t.Errorf("D6: capacity %q", w.hub.capacity)
	}
	if w.hub.reported != "" {
		w.t.Errorf("E1: brigada completed the job: %s", w.hub.reported)
	}
}

const completed = `brigada_jobs_completed_total{job="build",repository="octo/app",result="`

func TestProgram_Success(t *testing.T) {
	play(t, func(t *testing.T, w *world) {
		w.start()
		w.runJob()
		pod := w.jobPods()[0]
		if got := pod.Spec.InitContainers[0].Image; got != image {
			t.Errorf("agent from %s", got)
		}
		if got := pod.Spec.Containers[0].Resources.Limits.Memory().String(); got != "4Gi" {
			t.Errorf("memory limit %s", got)
		}
		if code, body := w.listener.get(t, "/healthz"); code != 200 {
			t.Errorf("/healthz: %d %s", code, body)
		}
		w.endJob(100, "2.330.0")
		w.wantClean()
		w.wantMetrics(completed+"succeeded", "brigada_runner_version_mismatch 0", "go_goroutines ")
		w.end()
	})
}

func TestProgram_Cancel(t *testing.T) {
	play(t, func(t *testing.T, w *world) {
		w.start()
		w.runJob()
		w.hub.change(func() { w.hub.cancel = true })
		sleep(5 * time.Second)
		if got := w.jobPods()[0].Annotations["brigada.zebradil.dev/cancel"]; got != "5m0s" {
			t.Errorf("E6: cancel annotation %q", got)
		}
		w.endJob(103, "2.330.0")
		w.wantClean()
		w.wantMetrics(completed + "canceled")
		w.end()
	})
}

func TestProgram_Restart(t *testing.T) {
	play(t, func(t *testing.T, w *world) {
		w.start()
		w.runJob()
		w.end()
		w.setRunner(corev1.PodRunning, // it still runs
			corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}})
		sleep(20 * time.Second)
		w.start()
		sleep(5 * time.Minute)
		w.wantMetrics(`brigada_jobs{phase="running",repository="octo/app"} 1`)
		w.endJob(100, "2.331.0")
		w.wantClean()
		w.wantMetrics(completed+"succeeded", "brigada_runner_version_mismatch 1")
		w.end()
		if w.hub.acquired != 1 {
			t.Errorf("job acquired %d times", w.hub.acquired)
		}
	})
}

func TestT10_VersionTooOld(t *testing.T) {
	play(t, func(t *testing.T, w *world) {
		w.hub.tooOld = true
		w.start()
		sleep(30 * time.Second)
		w.wantMetrics("brigada_runner_version_mismatch 1")
		w.end()
	})
}

func TestD8_RegistrationRefused(t *testing.T) {
	play(t, func(t *testing.T, w *world) {
		w.hub.refuse, w.hub.demand = true, 9
		w.start()
		sleep(10 * time.Minute)
		w.wantMetrics(`brigada_takers{repository="octo/app",state="idle"} 10`,
			`brigada_forge_errors_total{operation="register",repository="octo/app"} `)
		w.end()
		total := 0
		for _, n := range w.hub.calls {
			total += n
		}
		// The repository's pauses grow to a minute, and each taker makes two calls after a pause.
		if rounds := w.hub.calls["POST actions.test generatejitconfig"] / 10; rounds < 8 || rounds > 25 || total > 600 {
			t.Errorf("%d rounds, %d calls: %v", rounds, total, w.hub.calls)
		}
	})
}

func TestOutageAtStart(t *testing.T) {
	play(t, func(t *testing.T, w *world) {
		begin := time.Now()
		w.client.PrependReactor("*", "*", func(clienttesting.Action) (bool, runtime.Object, error) {
			switch d := time.Since(begin); {
			case d < time.Minute:
				return true, nil, errors.New("connection refused")
			case d < 2*time.Minute:
				return true, nil, errors.New("connection reset")
			}
			return false, nil, nil
		})
		w.start()
		sleep(100 * time.Second)
		if code, _ := w.listener.get(t, "/healthz"); code != 503 {
			t.Errorf("/healthz during the outage: %d", code)
		}
		if n := strings.Count(w.logs.String(), "cannot read own pod"); n != 2 {
			t.Errorf("want one warning for each error, got %d", n)
		}
		sleep(time.Minute)
		if code, _ := w.listener.get(t, "/healthz"); code != 200 {
			t.Errorf("/healthz after the outage: %d", code)
		}
		w.end()

		begin = time.Now()
		w.start()
		sleep(5 * time.Second)
		w.end()
	})
}
