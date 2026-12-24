package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/zebradil/brigada/internal/core"
	"github.com/zebradil/brigada/internal/github"
	"github.com/zebradil/brigada/internal/kube"
	"github.com/zebradil/brigada/internal/sizing"
)

const (
	// stopLimit is for the whole process (R2). Core needs up to 9 seconds of it, the sizer 5 and the HTTP server 3. The
	// pod's grace period is 30.
	stopLimit     = 25 * time.Second
	httpStopLimit = 3 * time.Second
)

// inputs is everything that comes from outside the process.
type inputs struct {
	settings       settings
	credentials    credentials
	client         kubernetes.Interface
	namespace, pod string            // brigada's own
	transport      http.RoundTripper // to GitHub; nil means the default
	listener       net.Listener
	log            *slog.Logger
}

// run connects the packages and works until ctx ends.
func run(ctx context.Context, in inputs) error {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	forgeErrors := promauto.With(reg).NewCounterVec(prometheus.CounterOpts{Name: "brigada_forge_errors_total",
		Help: "Failed calls to the forge."}, []string{"repository", "operation"})
	var controller atomic.Pointer[core.Controller] // nil until this pod's image is known
	forge, err := github.New(github.Config{
		AppID: in.credentials.appID, InstallationID: in.credentials.installationID,
		PrivateKey: in.credentials.privateKey,
		ScaleSet:   in.settings.core.ScaleSet, RunnerVersion: in.settings.core.RunnerVersion,
		Transport: in.transport, Log: in.log,
		Failed: func(repository, operation string) { forgeErrors.WithLabelValues(repository, operation).Inc() },
		TooOld: func(string) { controller.Load().RunnerVersionRejected() }, // only the controller calls the forge
	})
	if err != nil {
		return fmt.Errorf("credentials: file %s: %w", privateKeyFile, err)
	}
	sizer, err := sizing.New(in.settings.sizing, in.log, &http.Client{})
	if err != nil {
		return fmt.Errorf("configuration: sizing: %w", err)
	}

	work := func(ctx context.Context) error {
		image, err := ownImage(ctx, in.log, in.client, in.namespace, in.pod)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			return err
		}
		in.log.Info("job pods get the agent from this pod's image", "image", image)
		cluster, err := kube.New(in.client, in.namespace, in.settings.core.ScaleSet, image, in.settings.template, in.log)
		if err != nil {
			return fmt.Errorf("configuration: podTemplate: %w", err)
		}
		c := core.New(in.settings.core, forge, cluster, cluster, sizer, reg, in.log)
		controller.Store(c)
		// The controller needs the other two until its end.
		return supervise(ctx, stopLimit-httpStopLimit,
			part{"pod watch", func(ctx context.Context) error { cluster.Run(ctx); return nil }},
			part{"sizer", func(ctx context.Context) error { sizer.Run(ctx); return nil }},
			part{"controller", c.Run},
		)
	}
	ready := func() bool { c := controller.Load(); return c != nil && c.Ready() }
	return supervise(ctx, stopLimit,
		part{"HTTP server", func(ctx context.Context) error { return serve(ctx, in.listener, handler(reg, ready)) }},
		part{"brigada", work},
	)
}

// ownImage returns the image of this pod. It also holds the agent, which has to be of the same version. While the API
// server cannot tell, it goes on asking until ctx ends.
func ownImage(ctx context.Context, log *slog.Logger, client kubernetes.Interface, namespace, name string) (
	string, error) {
	read := func() (*corev1.Pod, error) {
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		return client.CoreV1().Pods(namespace).Get(ctx, name, metav1.GetOptions{})
	}
	warned := ""
	for wait := time.Second; ; wait = min(2*wait, 30*time.Second) {
		pod, err := read()
		switch {
		case ctx.Err() != nil:
			return "", ctx.Err()
		case apierrors.IsNotFound(err):
			return "", fmt.Errorf("read own pod %s/%s: %w", namespace, name, err)
		case err == nil && (len(pod.Spec.Containers) == 0 || pod.Spec.Containers[0].Image == ""):
			return "", fmt.Errorf("own pod %s/%s has no image", namespace, name)
		case err == nil:
			return pod.Spec.Containers[0].Image, nil
		}
		if err.Error() != warned {
			warned = err.Error()
			log.Warn("cannot read own pod, trying again", "error", err)
		}
		select {
		case <-ctx.Done():
		case <-time.After(wait):
		}
	}
}

func handler(reg *prometheus.Registry, ready func() bool) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		if !ready() {
			http.Error(w, "the saved state is not listed yet", http.StatusServiceUnavailable)
			return
		}
		io.WriteString(w, "ok\n")
	})
	return mux
}

// serve answers requests until ctx ends.
func serve(ctx context.Context, l net.Listener, h http.Handler) error {
	s := &http.Server{Handler: h, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second,
		WriteTimeout: 30 * time.Second, IdleTimeout: 2 * time.Minute}
	failed := make(chan error, 1)
	go func() { failed <- s.Serve(l) }()
	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}
	last, cancel := context.WithTimeout(context.WithoutCancel(ctx), httpStopLimit)
	defer cancel()
	if s.Shutdown(last) != nil {
		_ = s.Close() // a slow client is no reason to fail
	}
	return nil
}

// part is something that runs until its context ends.
type part struct {
	name string
	run  func(context.Context) error
}

// supervise starts parts and stops them when ctx ends or when one of them ends by itself, which is an error. It stops
// the last one first, and each only after the one before has ended. All together may take as long as limit.
func supervise(ctx context.Context, limit time.Duration, parts ...part) error {
	stops, done := make([]context.CancelFunc, len(parts)), make([]chan error, len(parts))
	ended := make(chan struct{}, len(parts))
	for i, p := range parts {
		partCtx, stop := context.WithCancel(context.WithoutCancel(ctx))
		defer stop()
		stops[i], done[i] = stop, make(chan error, 1)
		go func() {
			err := p.run(partCtx)
			if err == nil && partCtx.Err() == nil {
				err = errors.New("ended unexpectedly")
			}
			done[i] <- err
			ended <- struct{}{}
		}()
	}
	select {
	case <-ctx.Done():
	case <-ended:
	}
	late := time.After(limit)
	var errs []error
	for i, p := range slices.Backward(parts) {
		stops[i]()
		select {
		case err := <-done[i]:
			if err != nil {
				errs = append(errs, fmt.Errorf("%s: %w", p.name, err))
			}
		case <-late:
			return errors.Join(append(errs, fmt.Errorf("%s: did not stop in time", p.name))...)
		}
	}
	return errors.Join(errs...)
}
