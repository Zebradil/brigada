package kube

import (
	"context"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	clienttesting "k8s.io/client-go/testing"

	"github.com/zebradil/brigada/internal/core"
)

// TestJ4_RefusedOrUnclear uses a real client: whether a failed Start may be repeated depends on how it reports errors.
func TestJ4_RefusedOrUnclear(t *testing.T) {
	start := func(ctx context.Context, config *rest.Config) error {
		client, err := kubernetes.NewForConfig(config)
		if err != nil {
			t.Fatal(err)
		}
		tmpl, err := ParseTemplate([]byte(templateYAML))
		if err != nil {
			t.Fatal(err)
		}
		c, err := New(client, "ci", "set-a", "agent-image", tmpl, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatal(err)
		}
		return c.Start(ctx, job("app-1"), size)
	}

	for _, http2 := range []bool{false, true} {
		var answer http.HandlerFunc
		server := httptest.NewUnstartedServer(
			http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { answer(w, r) }))
		server.EnableHTTP2 = http2
		server.StartTLS()
		defer server.Close()
		config := &rest.Config{Host: server.URL, TLSClientConfig: rest.TLSClientConfig{
			CAData: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})}}

		for _, test := range []struct {
			code    int
			reason  metav1.StatusReason
			refused bool
		}{
			{401, metav1.StatusReasonUnauthorized, true},
			{403, metav1.StatusReasonForbidden, true},
			{404, metav1.StatusReasonNotFound, true},
			{408, metav1.StatusReasonTimeout, false},
			{409, metav1.StatusReasonConflict, true},
			{422, metav1.StatusReasonInvalid, true},
			{429, metav1.StatusReasonTooManyRequests, true},
		} {
			answer = func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(test.code)
				_, _ = fmt.Fprintf(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":%q,"code":%d}`,
					test.reason, test.code)
			}
			if err := start(t.Context(), config); err == nil || errors.Is(err, core.ErrRefused) != test.refused {
				t.Errorf("HTTP %d: %v, want refused: %t", test.code, err, test.refused)
			}
		}

		var calls atomic.Int32
		answer = func(http.ResponseWriter, *http.Request) { calls.Add(1); panic(http.ErrAbortHandler) }
		if err := start(t.Context(), config); err == nil || errors.Is(err, core.ErrRefused) || calls.Load() != 1 {
			t.Errorf("connection lost after the request: %v, %d calls", err, calls.Load())
		}
		ctx, cancel := context.WithCancel(t.Context())
		answer = func(_ http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			_, _ = io.Copy(io.Discard, r.Body) // Only then the server notices that the client goes.
			cancel()
			<-r.Context().Done()
		}
		if err := start(ctx, config); err == nil || errors.Is(err, core.ErrRefused) || calls.Load() != 2 {
			t.Errorf("no answer in time: %v, %d calls", err, calls.Load())
		}
	}

	for _, cause := range []error{
		os.NewSyscallError("connect", syscall.ECONNREFUSED),
		&net.DNSError{Err: "no such host", IsNotFound: true},
		os.ErrDeadlineExceeded,
	} {
		err := start(t.Context(), &rest.Config{Host: "http://api.invalid",
			Dial: func(context.Context, string, string) (net.Conn, error) {
				return nil, &net.OpError{Op: "dial", Net: "tcp", Err: cause}
			}})
		if !errors.Is(err, core.ErrRefused) || !errors.Is(err, cause) {
			t.Errorf("dial failed with %v: %v", cause, err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	err := start(ctx, &rest.Config{Host: "http://api.invalid",
		Dial: func(context.Context, string, string) (net.Conn, error) {
			cancel()
			<-t.Context().Done()
			return nil, t.Context().Err()
		}})
	if !errors.Is(err, core.ErrRefused) {
		t.Errorf("no connection in time: %v", err)
	}
}

// TestJ4_ServerErrorOnCreate: the call is repeated, because the API server may or may not have created the pod.
func TestJ4_ServerErrorOnCreate(t *testing.T) {
	internal := apierrors.NewInternalError(errors.New("etcd timed out"))
	quota := apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "app-1", errors.New("exceeded quota"))
	lost := errors.New("connection reset by peer")
	for name, test := range map[string]struct {
		created bool    // by the first call
		answers []error // the last one repeats; nil lets the call through
		calls   int
		fails   bool
	}{
		"not created":       {false, []error{internal, nil}, 2, false},
		"created":           {true, []error{internal, nil}, 2, false},
		"then no answer":    {false, []error{internal, lost}, 2, true},
		"for ever":          {false, []error{internal}, 8, true},
		"then a full quota": {true, []error{internal, quota}, 8, true}, // It may be this pod that fills it.
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client := fake.NewClientset()
				calls := 0
				client.PrependReactor("create", "pods", func(a clienttesting.Action) (bool, runtime.Object, error) {
					calls++
					if calls == 1 && test.created {
						if err := client.Tracker().Add(a.(clienttesting.CreateAction).GetObject()); err != nil {
							t.Error(err)
						}
					}
					err := test.answers[min(calls, len(test.answers))-1]
					return err != nil, nil, err
				})
				begin := time.Now()
				err := cluster(t, client).Start(t.Context(), job("app-1"), size)
				if (err != nil) != test.fails || errors.Is(err, core.ErrRefused) || calls != test.calls {
					t.Errorf("%v after %d calls, want an error: %t, after %d", err, calls, test.fails, test.calls)
				}
				if d := time.Since(begin); d > 10*time.Second {
					t.Errorf("Start took %s", d)
				}
			})
		})
	}
}

// TestJ4_ServerErrorDoesNotFailTheJob is the same through core, which never creates a pod again after an unclear error.
func TestJ4_ServerErrorDoesNotFailTheJob(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := fake.NewClientset()
		var calls atomic.Int32
		client.PrependReactor("create", "pods", func(clienttesting.Action) (bool, runtime.Object, error) {
			if calls.Add(1) == 1 {
				return true, nil, apierrors.NewInternalError(errors.New("etcd timed out"))
			}
			return false, nil, nil
		})
		c := cluster(t, client)
		ctx, cancel := context.WithCancel(t.Context())
		go c.Run(ctx)
		forge := &oneJob{}
		cfg := core.Config{Repositories: []string{"acme/app"}, MaxJobs: 1, PodStartTimeout: 10 * time.Minute}
		controller := core.New(cfg, forge, c, c, forge, prometheus.NewRegistry(), slog.New(slog.DiscardHandler))
		done := make(chan struct{})
		go func() { defer close(done); _ = controller.Run(ctx) }()

		time.Sleep(5 * time.Minute)
		pods, err := client.CoreV1().Pods("ci").List(ctx, metav1.ListOptions{})
		if err != nil || len(pods.Items) != 1 || forge.completed.Load() {
			t.Errorf("pods %v, error %v, failed %t", pods, err, forge.completed.Load())
		}
		cancel()
		<-done
	})
}
