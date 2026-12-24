package kube

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/zebradil/brigada/internal/core"
)

const (
	takerSuffix = "-taker"
	jobSuffix   = "-job"

	stateKey = "state"

	annExpires       = prefix + "expires"
	annAcquired      = prefix + "acquired"
	annSize          = prefix + "size"
	annStarted       = prefix + "started"
	annCanceled      = prefix + "canceled"
	annCancelTimeout = prefix + "cancel-timeout"
	annVerdict       = prefix + "verdict"
)

// SaveTaker implements core.Store.
func (c *Cluster) SaveTaker(ctx context.Context, r core.TakerRecord) error {
	s := &corev1.Secret{ObjectMeta: c.meta(r.Name+takerSuffix, kindTaker), Data: map[string][]byte{stateKey: r.State}}
	s.Annotations[annRepository] = r.Repository
	return c.save(ctx, s)
}

// SaveJob implements core.Store. Times keep their nanoseconds and come back in UTC.
func (c *Cluster) SaveJob(ctx context.Context, r core.JobRecord) error {
	s := &corev1.Secret{ObjectMeta: c.meta(r.Name+jobSuffix, kindJob), Data: r.Files}
	a := s.Annotations
	describe(a, &r.Job)
	size, err := json.Marshal(r.Size)
	if err != nil {
		return err
	}
	verdict, err := json.Marshal(r.Verdict)
	if err != nil {
		return err
	}
	a[annSize] = string(size)
	a[annVerdict] = string(verdict)
	a[annStarted] = strconv.FormatBool(r.Started)
	a[annCancelTimeout] = r.CancelTimeout.String()
	for key, t := range map[string]time.Time{annExpires: r.Expires, annAcquired: r.Acquired, annCanceled: r.Canceled} {
		if !t.IsZero() {
			a[key] = t.UTC().Format(time.RFC3339Nano)
		}
	}
	return c.save(ctx, s)
}

func jobRecord(s *corev1.Secret) (core.JobRecord, error) {
	a := s.Annotations
	r := core.JobRecord{
		Job: core.Job{
			Name:  strings.TrimSuffix(s.Name, jobSuffix),
			Key:   core.Key{Repository: a[annRepository], Workflow: a[annWorkflow], Job: a[annJob]},
			RunID: a[annRunID],
			Files: s.Data,
		},
	}
	var errs [7]error
	r.Expires, errs[0] = parseTime(a[annExpires])
	r.Acquired, errs[1] = parseTime(a[annAcquired])
	r.Canceled, errs[2] = parseTime(a[annCanceled])
	r.CancelTimeout, errs[3] = time.ParseDuration(a[annCancelTimeout])
	r.Started, errs[4] = strconv.ParseBool(a[annStarted])
	errs[5] = json.Unmarshal([]byte(a[annSize]), &r.Size)
	errs[6] = json.Unmarshal([]byte(a[annVerdict]), &r.Verdict)
	if err := errors.Join(errs[:]...); err != nil {
		return r, fmt.Errorf("unreadable annotations on Secret %s: %w", s.Name, err)
	}
	return r, nil
}

func parseTime(s string) (time.Time, error) {
	if s == "" {
		return time.Time{}, nil
	}
	return time.Parse(time.RFC3339Nano, s)
}

// save replaces the Secret or creates it. Without a resource version the last writer wins.
func (c *Cluster) save(ctx context.Context, s *corev1.Secret) error {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	_, err := c.secrets.Update(ctx, s, metav1.UpdateOptions{})
	if apierrors.IsNotFound(err) {
		_, err = c.secrets.Create(ctx, s, metav1.CreateOptions{})
	}
	return apiError("save Secret", err)
}

// DeleteTaker implements core.Store.
func (c *Cluster) DeleteTaker(ctx context.Context, name string) error {
	return c.deleteSecret(ctx, name+takerSuffix)
}

// DeleteJob implements core.Store.
func (c *Cluster) DeleteJob(ctx context.Context, name string) error {
	return c.deleteSecret(ctx, name+jobSuffix)
}

func (c *Cluster) deleteSecret(ctx context.Context, name string) error {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	err := c.secrets.Delete(ctx, name, metav1.DeleteOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return apiError("delete Secret", err)
}

// List implements core.Store. A job Secret it cannot read fails the whole listing: without its "started" mark the job
// could run twice (J4).
func (c *Cluster) List(ctx context.Context) (core.Listing, error) {
	var l core.Listing
	opts := metav1.ListOptions{LabelSelector: c.selector}
	secretsCtx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	secrets, err := c.secrets.List(secretsCtx, opts)
	if err != nil {
		return l, apiError("list Secrets", err)
	}
	podsCtx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	pods, err := c.pods.List(podsCtx, opts)
	if err != nil {
		return l, apiError("list pods", err)
	}
	for i := range secrets.Items {
		s := &secrets.Items[i]
		switch s.Labels[labelKind] {
		case kindTaker:
			r := core.TakerRecord{
				Name:       strings.TrimSuffix(s.Name, takerSuffix),
				Repository: s.Annotations[annRepository],
				State:      s.Data[stateKey],
			}
			if len(r.State) == 0 {
				r.State = nil // which means a new taker
			}
			l.Takers = append(l.Takers, r)
		case kindJob:
			r, err := jobRecord(s)
			if err != nil {
				return core.Listing{}, err
			}
			l.Jobs = append(l.Jobs, r)
		}
	}
	for _, p := range pods.Items {
		l.Pods = append(l.Pods, p.Name)
	}
	return l, nil
}
