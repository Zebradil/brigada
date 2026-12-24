package kube

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/zebradil/brigada/internal/core"
)

// oneJob is a forge with a single job. It is its own only taker, and a sizer too.
type oneJob struct{ taken, completed atomic.Bool }

func (*oneJob) WatchDemand(ctx context.Context, _ string, _ int, fn func(int)) { fn(1); <-ctx.Done() }

func (f *oneJob) Taker(_, name string, _ []byte) (core.Taker, error) { return &oneTaker{f, name}, nil }

func (*oneJob) Size(context.Context, core.Key) core.Size { return size }
func (*oneJob) Record(core.Key, core.Usage)              {}

type oneTaker struct {
	forge *oneJob
	name  string
}

func (t *oneTaker) Take(ctx context.Context, save core.SaveFunc) (*core.Job, error) {
	if err := save(ctx, []byte("state")); err != nil {
		return nil, err
	}
	if t.forge.taken.Swap(true) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return job(t.name), nil
}

func (*oneTaker) WaitCancel(ctx context.Context, _ core.SaveFunc) (time.Duration, error) {
	<-ctx.Done()
	return 0, ctx.Err()
}

func (t *oneTaker) Complete(context.Context, *core.Job, core.Conclusion, string) error {
	t.forge.completed.Store(true)
	return nil
}
func (*oneTaker) Renew(context.Context, *core.Job) error { return nil }
func (*oneTaker) Close(context.Context) error            { return nil }

// TestHealthyPodSurvivesAnOutage lets core work with this package while the API server is away. The pod starts
// meanwhile, unseen. Outages of many lengths let core ask at different moments before the informer is back.
func TestHealthyPodSurvivesAnOutage(t *testing.T) {
	gvr := schema.GroupVersionResource{Version: "v1", Resource: "pods"}
	outage := func(t *testing.T, begin, length time.Duration) {
		synctest.Test(t, func(t *testing.T) {
			client := fake.NewClientset()
			var down, deleted atomic.Bool
			var stream watch.Interface
			breakDown := func() { down.Store(true); stream.Stop() }
			client.PrependReactor("*", "*", func(a clienttesting.Action) (bool, runtime.Object, error) {
				if down.Load() {
					return true, nil, apierrors.NewServiceUnavailable("restarting")
				}
				switch {
				case a.Matches("create", "pods") && begin == 0:
					breakDown() // The informer does not hear of the pod, which this call still creates.
				case a.Matches("create", "pods"):
					time.AfterFunc(begin, breakDown)
				case a.Matches("delete", "pods"):
					deleted.Store(true)
				}
				return false, nil, nil
			})
			client.PrependWatchReactor("pods", func(clienttesting.Action) (bool, watch.Interface, error) {
				if down.Load() {
					return true, nil, errors.New("connection refused")
				}
				var err error
				stream, err = client.Tracker().Watch(gvr, "ci")
				return true, stream, err
			})
			c := cluster(t, client)
			ctx, cancel := context.WithCancel(t.Context())
			go c.Run(ctx)
			synctest.Wait()

			forge := &oneJob{}
			cfg := core.Config{Repositories: []string{"acme/app"}, MaxJobs: 1, PodStartTimeout: 10 * time.Minute}
			controller := core.New(cfg, forge, c, c, forge, prometheus.NewRegistry(), slog.New(slog.DiscardHandler))
			done := make(chan struct{})
			go func() { defer close(done); _ = controller.Run(ctx) }()

			time.Sleep(begin + length/2)
			pods, err := client.Tracker().List(gvr, schema.GroupVersionKind{Version: "v1", Kind: "Pod"}, "ci")
			if err != nil || len(pods.(*corev1.PodList).Items) != 1 {
				t.Fatalf("pods %v, error %v", pods, err)
			}
			pod := pods.(*corev1.PodList).Items[0]
			runnerIs(corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}})(&pod)
			if err := client.Tracker().Update(gvr, &pod, "ci"); err != nil {
				t.Fatal(err)
			}
			time.Sleep(length - length/2)
			down.Store(false)
			time.Sleep(5 * time.Minute)
			if deleted.Load() {
				t.Errorf("outage of %s, %s after the pod's creation: a healthy pod was deleted", length, begin)
			}
			cancel()
			<-done
		})
	}
	for i := range 20 {
		outage(t, 0, time.Duration(3+i)*time.Second)
		outage(t, 5*time.Second, 11*time.Minute+time.Duration(3*i)*time.Second)
	}
}
