package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	stdlog "log"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/klog/v2"
)

const (
	secret = "s3cret"
	image  = "example/brigada:v1"
)

// memoryListener connects clients within the process, which works in a synctest bubble.
type memoryListener struct {
	conns  chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func (l *memoryListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}
func (l *memoryListener) Close() error   { l.once.Do(func() { close(l.closed) }); return nil }
func (l *memoryListener) Addr() net.Addr { return &net.TCPAddr{} }

func (l *memoryListener) get(t *testing.T, path string) (int, string) {
	t.Helper()
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true,
		DialContext: func(context.Context, string, string) (net.Conn, error) {
			ours, theirs := net.Pipe()
			l.conns <- theirs
			return ours, nil
		}}}
	resp, err := client.Get("http://brigada.test" + path)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, string(body)
}

func ownPod() *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ci", Name: "brigada-0"},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "controller", Image: image}, {Image: "sidecar"}}}}
}

func TestOwnImage_Fatal(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	_, err := ownImage(t.Context(), log, fake.NewClientset(), "ci", "brigada-0")
	if err == nil || !strings.Contains(err.Error(), "ci/brigada-0") {
		t.Errorf("missing pod: %v", err)
	}
}

func TestC2_BadKeyIsNotQuoted(t *testing.T) {
	config, err := parseConfig([]byte(minimal))
	if err != nil {
		t.Fatal(err)
	}
	err = run(t.Context(), inputs{settings: config, credentials: credentials{"1", 2, secret},
		client: fake.NewClientset(), namespace: "ci", pod: "brigada-0", log: slog.New(slog.DiscardHandler)})
	if err == nil || !strings.Contains(err.Error(), privateKeyFile) || strings.Contains(err.Error(), secret) {
		t.Errorf("got %v", err)
	}
}

func TestC3_NotReady(t *testing.T) {
	w := httptest.NewRecorder()
	handler(prometheus.NewRegistry(), func() bool { return false }).
		ServeHTTP(w, httptest.NewRequest("GET", "/healthz", nil))
	if w.Code != http.StatusServiceUnavailable {
		t.Errorf("got %d", w.Code)
	}
}

func TestSupervise(t *testing.T) {
	const limit = 20 * time.Second
	failure := errors.New("failure")
	for _, test := range []struct {
		name string
		last func(ctx context.Context) error // of three parts, ends or gets stopped first
		stop bool
		want string
		took time.Duration
	}{
		{"stopped", func(ctx context.Context) error { <-ctx.Done(); return nil }, true, "<nil>", 4 * time.Second},
		{"failed", func(context.Context) error { return failure }, false, "c: failure", 2 * time.Second},
		{"ended", func(context.Context) error { return nil }, false, "c: ended unexpectedly", 2 * time.Second},
		{"stuck", func(context.Context) error { time.Sleep(time.Hour); return nil }, true, "c: did not stop in time",
			2*time.Second + limit},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, stop := context.WithCancel(t.Context())
				defer stop()
				if test.stop {
					time.AfterFunc(2*time.Second, stop)
				}
				var mu sync.Mutex
				var stopped []string
				slow := func(name string) part {
					return part{name, func(ctx context.Context) error {
						<-ctx.Done()
						time.Sleep(time.Second)
						mu.Lock()
						defer mu.Unlock()
						stopped = append(stopped, name)
						return nil
					}}
				}
				start := time.Now()
				err := supervise(ctx, limit, slow("a"), slow("b"), part{"c", test.last})
				if fmt.Sprint(err) != test.want || time.Since(start) != test.took {
					t.Errorf("got %v after %s", err, time.Since(start))
				}
				time.Sleep(time.Hour)
				if test.name != "stuck" && !slices.Equal(stopped, []string{"b", "a"}) {
					t.Errorf("stopped %v", stopped)
				}
			})
		})
	}
}

func TestC4_LibrariesLogJSON(t *testing.T) {
	old := slog.Default()
	defer slog.SetDefault(old)
	defer klog.ClearLogger()
	var out bytes.Buffer
	setUpLogs(&out)
	stdlog.Printf("Unsolicited response received on idle HTTP channel starting with %q; err=%v", secret, nil)
	klog.Error("from klog")
	klog.V(1).Info("too detailed")
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 2 || !strings.Contains(lines[0], "Unsolicited response") || !strings.Contains(lines[1], "from klog") {
		t.Errorf("got %q", lines)
	}
	for _, line := range lines {
		if !json.Valid([]byte(line)) || strings.Contains(line, secret) {
			t.Errorf("line %s", line)
		}
	}
}
