package kube

import (
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/zebradil/brigada/internal/core"
)

// status reduces a pod to what core decides on. gone means that the pod object no longer exists and pod, which may be
// nil, is what was last seen of it.
func status(pod *corev1.Pod, gone bool, now time.Time) core.Status {
	if pod == nil {
		return core.Status{Phase: core.Missing, Reason: "the job's pod does not exist", ExitCode: -1, MeterDone: true}
	}
	cs := container(pod.Status.ContainerStatuses, runner)
	ended := cs.State.Terminated
	over := pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded

	st := core.Status{Phase: core.Waiting, ExitCode: -1, Size: appliedSize(pod, cs), MeterDone: true}
	if run := cs.State.Running; run != nil {
		st.Phase, st.StartedAt = core.Running, run.StartedAt.Time
	}
	if ended != nil {
		st.ExitCode = int(ended.ExitCode)
		st.OOMKilled = ended.Reason == "OOMKilled"
		st.EndedAt = ended.FinishedAt.Time
		// Container runtimes report 1970 for a container that never ran.
		if !startFailed(ended) && !ended.StartedAt.Time.Before(pod.CreationTimestamp.Time) {
			st.StartedAt = ended.StartedAt.Time
		}
		var r core.Report
		if json.Unmarshal([]byte(ended.Message), &r) == nil {
			st.Report = r
		}
	}
	// The deletion timestamp includes the grace period.
	lost := ended == nil && !over && !gone && pod.DeletionTimestamp != nil &&
		!now.Before(pod.DeletionTimestamp.Add(lostAfter))
	if ended != nil || over || lost {
		st.Phase = core.Ended
	}
	if hasMeter(pod) {
		m := container(pod.Status.InitContainerStatuses, meter).State.Terminated
		if m != nil {
			st.Meter = m.Message
		}
		// Before the runner has ended, the sidecar would be restarted and leave another message.
		st.MeterDone = gone || over || st.Phase == core.Ended && (ended == nil || m != nil)
	}
	if lost {
		st.Reason = "the job's pod was deleted, and its node did not confirm the end"
	} else {
		st.Reason = oneLine(pod, reason(pod, &st, ended, gone))
	}
	if gone {
		st.Phase = core.Missing
	}
	return st
}

func startFailed(t *corev1.ContainerStateTerminated) bool {
	return t.Reason == "StartError" || t.Reason == "ContainerCannotRun"
}

func container(all []corev1.ContainerStatus, name string) corev1.ContainerStatus {
	for _, c := range all {
		if c.Name == name {
			return c
		}
	}
	return corev1.ContainerStatus{}
}

func hasMeter(pod *corev1.Pod) bool {
	return slices.ContainsFunc(pod.Spec.InitContainers, func(c corev1.Container) bool {
		return c.Name == meter && c.RestartPolicy != nil && *c.RestartPolicy == corev1.ContainerRestartPolicyAlways
	})
}

func appliedSize(pod *corev1.Pod, cs corev1.ContainerStatus) core.Size {
	r := cs.Resources
	if r == nil {
		i := slices.IndexFunc(pod.Spec.Containers, func(c corev1.Container) bool { return c.Name == runner })
		if i < 0 {
			return core.Size{}
		}
		r = &pod.Spec.Containers[i].Resources
	}
	return core.Size{
		CPU:           r.Requests.Cpu().AsApproximateFloat64(),
		MemoryRequest: r.Requests.Memory().Value(),
		MemoryLimit:   r.Limits.Memory().Value(),
	}
}

// reason says why the pod waits or how it ended (J6, E2). It is empty while the pod simply starts or runs.
func reason(pod *corev1.Pod, st *core.Status, ended *corev1.ContainerStateTerminated, gone bool) string {
	deleted := gone || pod.DeletionTimestamp != nil
	// byItself tells an end that came before the deletion from one that the deletion caused.
	byItself := func(t *corev1.ContainerStateTerminated) bool {
		if t == nil || pod.DeletionTimestamp == nil {
			return t != nil
		}
		grace := time.Duration(0)
		if s := pod.DeletionGracePeriodSeconds; s != nil {
			grace = time.Duration(*s) * time.Second
		}
		return !t.FinishedAt.IsZero() && t.FinishedAt.Time.Before(pod.DeletionTimestamp.Add(-grace))
	}
	own, failed := byItself(ended), pod.Status.Phase == corev1.PodFailed

	switch {
	case st.OOMKilled && st.Size.MemoryLimit > 0:
		return "out of memory: the job's pod was limited to " + bytes(st.Size.MemoryLimit)
	case st.OOMKilled:
		return "out of memory"
	case pod.Status.Reason == "Evicted":
		return "the job's pod was evicted" + suffix(pod.Status.Message)
	}
	// The condition is also set when an eviction was refused later, so it counts only for a pod that did go away.
	if deleted && !own || failed && pod.DeletionTimestamp == nil {
		for _, c := range pod.Status.Conditions {
			if c.Type == corev1.DisruptionTarget && c.Status == corev1.ConditionTrue {
				return "the job's pod was evicted" + suffix(c.Message)
			}
		}
	}
	if failed && pod.Status.Reason != "" {
		return "the job's pod failed: " + pod.Status.Reason + suffix(pod.Status.Message)
	}
	if own {
		return exitReason(st, ended)
	}
	started := !st.StartedAt.IsZero()
	if !started {
		for _, c := range pod.Status.InitContainerStatuses {
			if t := c.State.Terminated; byItself(t) && t.ExitCode != 0 && c.Name != meter {
				return fmt.Sprintf("the job's pod could not start: init container %s ended with exit code %d%s",
					c.Name, t.ExitCode, suffix(t.Reason))
			}
		}
	}
	switch {
	case deleted:
		return "the job's pod was deleted"
	case st.Phase == core.Waiting:
		return waitReason(pod)
	case st.Phase == core.Running:
		return ""
	case started:
		return "the job's pod ended without an exit code"
	}
	return "the job's pod could not start"
}

func exitReason(st *core.Status, ended *corev1.ContainerStateTerminated) string {
	switch {
	case st.Report.Reason != "":
		return "the job's agent failed: " + st.Report.Reason
	case ended.Reason == "ContainerStatusUnknown":
		return "the job's node restarted or lost the job's container"
	case startFailed(ended):
		// Here the message is the container runtime's, not the agent's.
		return "the job's pod could not start" + suffix(ended.Message)
	}
	return fmt.Sprintf("the container %s ended with exit code %d", runner, ended.ExitCode)
}

func waitReason(pod *corev1.Pod) string {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse {
			return "the job's pod is not scheduled" + suffix(c.Message)
		}
	}
	for _, c := range slices.Concat(pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses) {
		w := c.State.Waiting
		if w != nil && !slices.Contains([]string{"", "PodInitializing", "ContainerCreating"}, w.Reason) {
			return "container " + c.Name + ": " + w.Reason + suffix(w.Message)
		}
	}
	return ""
}

func suffix(detail string) string {
	if detail == "" {
		return ""
	}
	return ": " + detail
}

// bytes writes a size for people: "6 GiB", "1.5 GiB", "512 MiB".
func bytes(n int64) string {
	if n < 1<<30 {
		return fmt.Sprintf("%d MiB", n>>20)
	}
	return fmt.Sprintf("%v GiB", math.Round(float64(n)/(1<<30)*10)/10)
}

// oneLine makes s fit for a public annotation: no line breaks, no node name, at most 300 characters.
func oneLine(pod *corev1.Pod, s string) string {
	if n := pod.Spec.NodeName; n != "" {
		s = regexp.MustCompile(`\b`+regexp.QuoteMeta(n)+`\b`).ReplaceAllLiteralString(s, "<node>")
	}
	r := []rune(strings.Join(strings.Fields(s), " "))
	if len(r) > 300 {
		return string(r[:300]) + "…"
	}
	return string(r)
}
