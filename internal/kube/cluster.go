// Package kube runs jobs in pods and keeps brigada's state in Secrets. It implements core.Executor and core.Store.
package kube

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	coreinformers "k8s.io/client-go/informers/core/v1"
	"k8s.io/client-go/kubernetes"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/tools/cache"

	"github.com/zebradil/brigada/internal/core"
)

const (
	callTimeout = 30 * time.Second
	recheck     = 5 * time.Second
	// lostAfter is how long after its grace period a deleted pod may still exist before its node counts as lost.
	lostAfter = 30 * time.Second

	prefix = "brigada.zebradil.dev/"

	labelManagedBy = "app.kubernetes.io/managed-by"
	labelKind      = prefix + "kind"
	labelScaleSet  = prefix + "scale-set"

	kindTaker = "taker"
	kindJob   = "job"
)

var (
	_ core.Executor = (*Cluster)(nil)
	_ core.Store    = (*Cluster)(nil)
)

// Cluster holds the pods and Secrets of one scale set in one namespace.
type Cluster struct {
	pods       typedcorev1.PodInterface
	secrets    typedcorev1.SecretInterface
	namespace  string
	scaleSet   string
	selector   string
	agentImage string
	template   corev1.PodTemplateSpec
	log        *slog.Logger
	informer   cache.SharedIndexInformer

	mu       sync.Mutex
	watchers map[*watcher]struct{}
}

// watcher is one Watch call's view of the informer's events.
type watcher struct {
	name    string
	wake    chan struct{}
	deleted *corev1.Pod // last state of the pod, once it is gone; guarded by Cluster.mu
}

// New checks the template and connects nothing. Watch reports only while Run is running.
func New(client kubernetes.Interface, namespace, scaleSet, agentImage string, template corev1.PodTemplateSpec,
	log *slog.Logger) (*Cluster, error) {
	if err := checkTemplate(&template); err != nil {
		return nil, fmt.Errorf("pod template: %w", err)
	}
	selector, err := labels.ValidatedSelectorFromSet(labels.Set{labelManagedBy: "brigada", labelScaleSet: scaleSet})
	if err != nil {
		return nil, fmt.Errorf("scale set name: %w", err)
	}
	c := &Cluster{
		pods: client.CoreV1().Pods(namespace), secrets: client.CoreV1().Secrets(namespace),
		namespace: namespace, scaleSet: scaleSet, selector: selector.String(),
		agentImage: agentImage, template: template, log: log,
		watchers: map[*watcher]struct{}{},
	}
	c.informer = coreinformers.NewFilteredPodInformer(client, namespace, 0, nil,
		func(o *metav1.ListOptions) { o.LabelSelector = c.selector })
	_, err = c.informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj any) { c.notify(obj, false) },
		UpdateFunc: func(_, obj any) { c.notify(obj, false) },
		DeleteFunc: func(obj any) { c.notify(obj, true) },
	})
	if err != nil {
		return nil, err
	}
	return c, c.informer.SetWatchErrorHandlerWithContext(func(ctx context.Context, _ *cache.Reflector, err error) {
		if ctx.Err() == nil && !errors.Is(err, io.EOF) {
			log.Warn("pod watch interrupted", "error", apiError("watch pods", err))
		}
	})
}

// Run keeps the one watch on this scale set's pods until ctx ends. Call it once.
func (c *Cluster) Run(ctx context.Context) { c.informer.RunWithContext(ctx) }

// Start implements core.Executor.
func (c *Cluster) Start(ctx context.Context, job *core.Job, size core.Size) error {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	_, err := c.pods.Create(ctx, c.pod(job, size), metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return apiError("create pod", err)
}

// Cancel implements core.Executor (E6). The annotation holds the timeout in Go's duration syntax, such as "5m0s".
func (c *Cluster) Cancel(ctx context.Context, name string, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{"annotations": map[string]string{annCancel: timeout.String()}},
	})
	if err != nil {
		return err
	}
	_, err = c.pods.Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{})
	return apiError("annotate pod", err)
}

// Delete implements core.Executor.
func (c *Cluster) Delete(ctx context.Context, name string) error {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	err := c.pods.Delete(ctx, name, metav1.DeleteOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return apiError("delete pod", err)
}

// Watch implements core.Executor. It stays silent until Run has listed the pods. The status of a missing pod keeps
// everything last seen of it.
func (c *Cluster) Watch(ctx context.Context, name string) <-chan core.Status {
	out := make(chan core.Status, 1)
	go func() {
		defer close(out)
		c.watch(ctx, name, func(st core.Status) {
			select {
			case <-out:
			default:
			}
			out <- st
		})
	}()
	return out
}

func (c *Cluster) watch(ctx context.Context, name string, send func(core.Status)) {
	w := &watcher{name: name, wake: make(chan struct{}, 1)}
	c.mu.Lock()
	c.watchers[w] = struct{}{}
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.watchers, w)
		c.mu.Unlock()
	}()
	select {
	case <-c.informer.HasSyncedChecker().Done():
	case <-ctx.Done():
		return
	}

	var (
		last     *corev1.Pod // newest state seen
		gone     bool
		informed bool // the informer has had the pod, so it will also tell of its end
		sent     *core.Status
	)
	for ctx.Err() == nil {
		var retry, overdue <-chan time.Time
		known := true
		if pod := c.cached(name); pod != nil {
			informed = true
			// A lagging informer may still show a pod that the API server has already reported missing.
			if !gone || last == nil || pod.UID != last.UID {
				last, gone = newer(last, pod), false
			}
		} else if pod := c.lastOfDeleted(w); pod != nil {
			last, gone = newer(last, pod), true
		} else if informed {
			known = false // the delete event with the last state is on its way
		} else {
			// The informer may lag behind Start, or have missed the pod's whole life in a gap.
			retry = time.After(recheck)
			pod, err := c.get(ctx, name)
			switch {
			case apierrors.IsNotFound(err):
				gone = true
			case err != nil:
				known = false
				if ctx.Err() == nil {
					c.log.Warn("cannot read pod", "pod", name, "error", apiError("get pod", err))
				}
			default:
				last, gone = newer(last, pod), false
			}
		}
		if known {
			if st := status(last, gone, time.Now()); sent == nil || st != *sent {
				send(st)
				sent = &st
			}
		}
		if last != nil && last.DeletionTimestamp != nil && !gone {
			if d := time.Until(last.DeletionTimestamp.Add(lostAfter)); d > 0 {
				overdue = time.After(d)
			}
		}
		select {
		case <-ctx.Done():
		case <-w.wake:
		case <-retry:
		case <-overdue:
		}
	}
}

// newer returns next, unless current is a later version of the pod: direct reads can be ahead of the informer.
func newer(current, next *corev1.Pod) *corev1.Pod {
	if current == nil {
		return next
	}
	a, errA := strconv.ParseUint(current.ResourceVersion, 10, 64)
	b, errB := strconv.ParseUint(next.ResourceVersion, 10, 64)
	if errA == nil && errB == nil && a > b {
		return current
	}
	return next
}

func (c *Cluster) get(ctx context.Context, name string) (*corev1.Pod, error) {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	return c.pods.Get(ctx, name, metav1.GetOptions{})
}

func (c *Cluster) cached(name string) *corev1.Pod {
	obj, _, _ := c.informer.GetStore().GetByKey(c.namespace + "/" + name)
	pod, _ := obj.(*corev1.Pod)
	return pod
}

func (c *Cluster) lastOfDeleted(w *watcher) *corev1.Pod {
	c.mu.Lock()
	defer c.mu.Unlock()
	return w.deleted
}

func (c *Cluster) notify(obj any, deleted bool) {
	if t, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = t.Obj
	}
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for w := range c.watchers {
		if w.name != pod.Name {
			continue
		}
		if deleted {
			w.deleted = pod
		}
		select {
		case w.wake <- struct{}{}:
		default:
		}
	}
}

// apiError keeps the code and reason of an API server's refusal and drops its message, which may quote the rejected
// object. It also drops the URL that a network error carries.
func apiError(op string, err error) error {
	if err == nil {
		return nil
	}
	if e, ok := errors.AsType[*apierrors.StatusError](err); ok {
		return errors.New(strings.TrimSpace(fmt.Sprintf("%s: HTTP %d %s", op, e.ErrStatus.Code, e.ErrStatus.Reason)))
	}
	if e, ok := errors.AsType[*url.Error](err); ok {
		err = e.Err
	}
	return fmt.Errorf("%s: %w", op, err)
}
