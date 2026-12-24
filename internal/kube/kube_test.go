package kube

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	clienttesting "k8s.io/client-go/testing"

	"github.com/zebradil/brigada/internal/core"
)

const templateYAML = `
metadata:
  labels: {team: ci, brigada.zebradil.dev/kind: overridden}
  annotations: {note: kept}
spec:
  securityContext: {runAsUser: 1001, fsGroup: 1001, runAsNonRoot: true, seccompProfile: {type: RuntimeDefault}}
  automountServiceAccountToken: true
  restartPolicy: Always
  initContainers:
  - {name: prepare, image: tools}
  - {name: job-meter, image: tools, restartPolicy: Always}
  containers:
  - name: runner
    image: runner-image
    restartPolicy: OnFailure
    restartPolicyRules: [{action: Restart, exitCodes: {operator: In, values: [1]}}]
    terminationMessagePath: /tmp/x
    terminationMessagePolicy: FallbackToLogsOnError
    command: [sleep]
    args: [infinity]
    env: [{name: RUNNER_ROOT, value: /opt/runner}]
    volumeMounts: [{name: work, mountPath: /work}]
    securityContext: {allowPrivilegeEscalation: false, capabilities: {drop: [ALL]}}
    resources:
      requests: {cpu: 1, ephemeral-storage: 1Gi}
      limits: {cpu: 1, example.com/device: 1}
  volumes:
  - {name: work, emptyDir: {}}
`

var size = core.Size{CPU: 1.5, MemoryRequest: 4 << 30, MemoryLimit: 6 << 30, Reason: "history"}

func job(name string) *core.Job {
	return &core.Job{
		Name: name,
		Key: core.Key{Repository: "acme/app", Workflow: "acme/app/.github/workflows/ci.yaml",
			Job: "test (a, 1) — тест 🧪"},
		RunID: "42",
	}
}

func cluster(t *testing.T, client *fake.Clientset) *Cluster {
	t.Helper()
	tmpl, err := ParseTemplate([]byte(templateYAML))
	if err != nil {
		t.Fatal(err)
	}
	c, err := New(client, "ci", "set-a", "agent-image", tmpl, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestTemplateErrors(t *testing.T) {
	if _, err := ParseTemplate([]byte("spec: {containerz: []}")); err == nil {
		t.Error("an unknown field was accepted")
	}
	for name, spec := range map[string]string{
		"no runner":               `{containers: [{name: main}]}`,
		"two runners":             `{containers: [{name: runner}, {name: runner}]}`,
		"reserved container":      `{containers: [{name: runner}, {name: brigada-agent}]}`,
		"reserved init container": `{containers: [{name: runner}], initContainers: [{name: brigada-agent}]}`,
		"runner as init":          `{containers: [{name: runner}], initContainers: [{name: runner}]}`,
		"service account token": `{containers: [{name: runner}],
			volumes: [{name: t, projected: {sources: [{serviceAccountToken: {path: t}}]}}]}`,
		"reserved Secret volume": `{containers: [{name: runner}], volumes: [{name: brigada-secret}]}`,
		"reserved volume":        `{containers: [{name: runner}], volumes: [{name: brigada-job}]}`,
	} {
		tmpl, err := ParseTemplate([]byte("spec: " + spec))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := New(fake.NewClientset(), "ci", "set-a", "i", tmpl, slog.Default()); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestJ3_Pod(t *testing.T) {
	client := fake.NewClientset()
	c := cluster(t, client)
	for range 2 { // the second Start finds the pod and is a success
		if err := c.Start(t.Context(), job("app-1"), size); err != nil {
			t.Fatal(err)
		}
	}
	pod, err := client.CoreV1().Pods("ci").Get(t.Context(), "app-1", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	equal(t, "labels", pod.Labels, map[string]string{"team": "ci", labelManagedBy: "brigada", labelKind: "job",
		labelScaleSet: "set-a"})
	equal(t, "annotations", pod.Annotations, map[string]string{"note": "kept", annRepository: "acme/app",
		annWorkflow: "acme/app/.github/workflows/ci.yaml", annJob: "test (a, 1) — тест 🧪", annRunID: "42"})

	s := pod.Spec
	equal(t, "restartPolicy", s.RestartPolicy, corev1.RestartPolicyNever)
	equal(t, "automountServiceAccountToken", *s.AutomountServiceAccountToken, false)
	equal(t, "enableServiceLinks", *s.EnableServiceLinks, false)
	equal(t, "grace period", *s.TerminationGracePeriodSeconds, 60)
	equal(t, "fsGroup", *s.SecurityContext.FSGroup, 1001)
	var inits []string
	for _, i := range s.InitContainers {
		inits = append(inits, i.Name)
	}
	equal(t, "init containers", inits, []string{"brigada-agent", "prepare", "job-meter"})
	equal(t, "install", s.InitContainers[0].Command, []string{"/brigada-agent", "install", "/brigada/bin",
		"/brigada/secret", "/brigada/job/files"})
	equal(t, "init mounts", s.InitContainers[0].VolumeMounts, []corev1.VolumeMount{
		{Name: "brigada-bin", MountPath: "/brigada/bin"},
		{Name: "brigada-secret", MountPath: "/brigada/secret", ReadOnly: true},
		{Name: "brigada-job", MountPath: "/brigada/job"},
	})
	equal(t, "agent image", s.InitContainers[0].Image, "agent-image")

	r := s.Containers[0]
	equal(t, "command", r.Command, []string{"/brigada/bin/brigada-agent", "run"})
	equal(t, "args", len(r.Args), 0)
	equal(t, "env", len(r.Env), 1)
	if r.RestartPolicy != nil || r.RestartPolicyRules != nil {
		t.Error("the runner may restart")
	}
	equal(t, "termination message", r.TerminationMessagePath+string(r.TerminationMessagePolicy), "")
	equal(t, "mounts", r.VolumeMounts, []corev1.VolumeMount{
		{Name: "work", MountPath: "/work"},
		{Name: "brigada-bin", MountPath: "/brigada/bin", ReadOnly: true},
		{Name: "brigada-job", MountPath: "/brigada/job"},
		{Name: "brigada-control", MountPath: "/brigada/control", ReadOnly: true},
	})
	equal(t, "requests", quantities(r.Resources.Requests),
		map[string]string{"cpu": "1500m", "memory": "4Gi", "ephemeral-storage": "1Gi"})
	equal(t, "limits", quantities(r.Resources.Limits), map[string]string{"memory": "6Gi", "example.com/device": "1"})

	secret := s.Volumes[2].Secret
	equal(t, "Secret", secret.SecretName, "app-1-job")
	equal(t, "Secret mode", *secret.DefaultMode, 0o444)
	equal(t, "memory volume", *s.Volumes[3].EmptyDir, corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory})
	// J1: steps run in the other containers and must not reach the job message.
	mounts := map[string][]string{}
	for _, c := range slices.Concat(s.InitContainers, s.Containers) {
		for _, m := range c.VolumeMounts {
			mounts[m.Name] = append(mounts[m.Name], c.Name)
		}
	}
	equal(t, "containers with the Secret", mounts[s.Volumes[2].Name], []string{"brigada-agent"})
	equal(t, "containers with the memory volume", mounts[s.Volumes[3].Name], []string{"brigada-agent", "runner"})
	equal(t, "control file", s.Volumes[4].DownwardAPI.Items, []corev1.DownwardAPIVolumeFile{{
		Path:     "cancel",
		FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.annotations['brigada.zebradil.dev/cancel']"},
	}})
	equal(t, "template", len(c.template.Spec.Volumes), 1)
}

func quantities(l corev1.ResourceList) map[string]string {
	out := map[string]string{}
	for k, v := range l {
		out[string(k)] = v.String()
	}
	return out
}

// TestJ3_RestrictedPodSecurity checks what the restricted profile demands. The template satisfies it for its own
// containers; brigada's additions must not break that, whatever the pod's own security context says.
func TestJ3_RestrictedPodSecurity(t *testing.T) {
	c := cluster(t, fake.NewClientset())
	pod := c.pod(job("app-1"), size)
	if pod.Spec.HostNetwork || pod.Spec.HostPID || pod.Spec.HostIPC {
		t.Error("the pod shares a host namespace")
	}
	for _, v := range pod.Spec.Volumes {
		if v.EmptyDir == nil && v.Secret == nil && v.DownwardAPI == nil {
			t.Errorf("volume %s has a type the profile may forbid", v.Name)
		}
	}
	agent := pod.Spec.InitContainers[0]
	sc := agent.SecurityContext
	if !*sc.RunAsNonRoot || *sc.RunAsUser == 0 || *sc.AllowPrivilegeEscalation || sc.Privileged != nil ||
		sc.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault ||
		!slices.Equal(sc.Capabilities.Drop, []corev1.Capability{"ALL"}) || len(sc.Capabilities.Add) != 0 {
		t.Errorf("security context of %s: %+v", agent.Name, sc)
	}
	// brigada fills the restricted baseline the runner container is missing (seccomp here) and keeps what the
	// template set (drop ALL, no escalation). It must not force a read-only root filesystem: the Worker writes its
	// work tree, so a step still reads a sibling step's secret — that channel is out of this container's reach.
	run := pod.Spec.Containers[0].SecurityContext
	if *run.AllowPrivilegeEscalation || !slices.Equal(run.Capabilities.Drop, []corev1.Capability{"ALL"}) ||
		run.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault || run.ReadOnlyRootFilesystem != nil {
		t.Errorf("security context of %s: %+v", pod.Spec.Containers[0].Name, run)
	}
	equal(t, "pod's security context", pod.Spec.SecurityContext, c.template.Spec.SecurityContext)
}

func TestE6_CancelAnnotation(t *testing.T) {
	client := fake.NewClientset()
	c := cluster(t, client)
	if err := c.Start(t.Context(), job("app-1"), size); err != nil {
		t.Fatal(err)
	}
	if err := c.Cancel(t.Context(), "app-1", 5*time.Minute); err != nil {
		t.Fatal(err)
	}
	pod, err := client.CoreV1().Pods("ci").Get(t.Context(), "app-1", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	equal(t, "cancel", pod.Annotations["brigada.zebradil.dev/cancel"], "5m0s")
	equal(t, "other annotations", pod.Annotations[annRunID], "42")
}

func TestR1_RecordsRoundTrip(t *testing.T) {
	client := fake.NewClientset()
	c := cluster(t, client)
	at := time.Date(2026, 12, 24, 10, 11, 12, 123456789, time.UTC)
	full := core.JobRecord{
		Job: *job("app-1"), Acquired: at, Started: true, Canceled: at.Add(time.Nanosecond),
		CancelTimeout: 5*time.Minute + 1,
		Size:          core.Size{CPU: 0.1 + 0.2, MemoryRequest: 1<<53 + 1, MemoryLimit: 7, Reason: "oom"},
		Verdict:       core.Verdict{Failure: "start_timeout", Text: " \"<node>\" & \\n\n\t\u2028тест 🧪… ", Reported: true},
	}
	full.Expires = at.Add(time.Hour)
	full.Files = map[string][]byte{"message.json": {0, 0xff, '\n'}, "runner.json": []byte("{}")}
	bare := core.JobRecord{Job: core.Job{Name: "app-2"}}
	taker := core.TakerRecord{Name: "app-1", Repository: "acme/app", State: []byte("second")}

	first := full
	first.Files = map[string][]byte{"dropped": nil}
	first.Started = false
	for _, err := range []error{
		c.SaveJob(t.Context(), first), c.SaveJob(t.Context(), full), c.SaveJob(t.Context(), bare),
		c.SaveTaker(t.Context(), core.TakerRecord{Name: "app-1", State: []byte("first")}),
		c.SaveTaker(t.Context(), taker),
		c.SaveTaker(t.Context(), core.TakerRecord{Name: "app-2"}),
		c.Start(t.Context(), job("app-3"), size),
		// Another scale set's and other people's objects are not listed.
		client.Tracker().Add(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "x", Namespace: "ci",
			Labels: map[string]string{labelManagedBy: "brigada", labelScaleSet: "set-b"}}}),
		client.Tracker().Add(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "x-job", Namespace: "ci"}}),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	got, err := c.List(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	equal(t, "listing", got, core.Listing{
		Takers: []core.TakerRecord{taker, {Name: "app-2"}},
		Jobs:   []core.JobRecord{full, bare},
		Pods:   []string{"app-3"},
	})

	secret, err := client.CoreV1().Secrets("ci").Get(t.Context(), "app-1-job", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	equal(t, "labels", secret.Labels, map[string]string{labelManagedBy: "brigada", labelKind: "job",
		labelScaleSet: "set-a"})
	equal(t, "files for the agent", secret.Data, full.Files)

	for range 2 { // deleting what is gone already is a success
		for _, err := range []error{
			c.DeleteJob(t.Context(), "app-1"), c.DeleteTaker(t.Context(), "app-1"), c.Delete(t.Context(), "app-3"),
		} {
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	got, err = c.List(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	equal(t, "listing after deletion", got, core.Listing{Takers: []core.TakerRecord{{Name: "app-2"}},
		Jobs: []core.JobRecord{bare}})
}

// TestJ4_UnreadableJobFailsListing: a lost "started" mark could run a job twice.
func TestJ4_UnreadableJobFailsListing(t *testing.T) {
	client := fake.NewClientset()
	c := cluster(t, client)
	s := &corev1.Secret{ObjectMeta: c.meta("app-1-job", kindJob)}
	s.Namespace = "ci"
	if err := client.Tracker().Add(s); err != nil {
		t.Fatal(err)
	}
	if _, err := c.List(t.Context()); err == nil || !strings.Contains(err.Error(), "app-1-job") {
		t.Errorf("error %v", err)
	}
}

func TestAPIErrorsDoNotQuote(t *testing.T) {
	client := fake.NewClientset()
	var answer error
	client.PrependReactor("*", "*", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil,
			answer
	})
	c := cluster(t, client)
	calls := map[string]func() error{
		"start":  func() error { return c.Start(t.Context(), job("app-1"), size) },
		"cancel": func() error { return c.Cancel(t.Context(), "app-1", time.Minute) },
		"delete": func() error { return c.Delete(t.Context(), "app-1") },
		"save":   func() error { return c.SaveJob(t.Context(), core.JobRecord{Job: *job("app-1")}) },
		"remove": func() error { return c.DeleteTaker(t.Context(), "app-1") },
		"list":   func() error { _, err := c.List(t.Context()); return err },
	}
	for name, call := range calls {
		answer = &apierrors.StatusError{ErrStatus: metav1.Status{Code: 422, Reason: "Invalid",
			Message: "value hunter2"}}
		if err := call(); err == nil || !strings.HasSuffix(err.Error(), ": HTTP 422 Invalid") {
			t.Errorf("%s: %v", name, err)
		}
		answer = &url.Error{Op: "Get", URL: "https://api.example/?labelSelector=hunter2", Err: context.DeadlineExceeded}
		if err := call(); !errors.Is(err, context.DeadlineExceeded) || strings.Contains(err.Error(), "hunter2") {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// podWith returns a pod as Start makes it, changed by the given functions.
func podWith(t *testing.T, change ...func(*corev1.Pod)) *corev1.Pod {
	pod := cluster(t, fake.NewClientset()).pod(job("app-1"), size)
	pod.Spec.NodeName = "node-7"
	pod.Status.Phase = corev1.PodPending
	for _, f := range change {
		f(pod)
	}
	return pod
}

var t0 = time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)

func at(d time.Duration) metav1.Time { return metav1.NewTime(t0.Add(d)) }

func terminated(code int32, reason, message string) corev1.ContainerState {
	return corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
		ExitCode: code, Reason: reason, Message: message, StartedAt: at(0), FinishedAt: at(time.Minute)}}
}

func waiting(reason, message string) corev1.ContainerState {
	return corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason, Message: message}}
}

func runnerIs(s corev1.ContainerState) func(*corev1.Pod) {
	return func(p *corev1.Pod) {
		p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "other"}, {Name: "runner", State: s}}
	}
}

func initial(name string, s corev1.ContainerState) func(*corev1.Pod) {
	return func(p *corev1.Pod) {
		p.Status.InitContainerStatuses = append(p.Status.InitContainerStatuses,
			corev1.ContainerStatus{Name: name, State: s})
	}
}

func phase(phase corev1.PodPhase, reason, message string) func(*corev1.Pod) {
	return func(p *corev1.Pod) { p.Status.Phase, p.Status.Reason, p.Status.Message = phase, reason, message }
}

func condition(typ corev1.PodConditionType, status corev1.ConditionStatus, message string) func(*corev1.Pod) {
	return func(p *corev1.Pod) {
		p.Status.Conditions = append(p.Status.Conditions, corev1.PodCondition{Type: typ, Status: status,
			Message: message})
	}
}

// deletedAt sets the marks of a deletion asked for at t0+d with a grace period of 60 s.
func deletedAt(d time.Duration) func(*corev1.Pod) {
	return func(p *corev1.Pod) {
		p.DeletionTimestamp, p.DeletionGracePeriodSeconds = new(at(d+time.Minute)), new(int64(60))
	}
}

// TestE2J6_PhaseAndReason covers the phases of core.Status and the texts that reach GitHub.
func TestE2J6_PhaseAndReason(t *testing.T) {
	running := corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: at(0)}}
	type change = []func(*corev1.Pod)
	for _, tc := range []struct {
		name   string
		change change
		gone   bool
		phase  core.Phase
		exit   int
		reason string
	}{
		{"new", nil, false, core.Waiting, -1, ""},
		{"unschedulable", change{
			condition(corev1.PodScheduled, corev1.ConditionFalse, "0/3 nodes are available:\n3 Insufficient memory."),
		}, false, core.Waiting, -1, "the job's pod is not scheduled: 0/3 nodes are available: 3 Insufficient memory."},
		{"starting", change{runnerIs(waiting("PodInitializing", ""))},
			false, core.Waiting, -1, ""},
		{"image pull", change{runnerIs(waiting("ImagePullBackOff", `Back-off pulling image "x" on node-7`))},
			false, core.Waiting, -1, `container runner: ImagePullBackOff: Back-off pulling image "x" on <node>`},
		{"agent image pull", change{
			initial("brigada-agent", waiting("ErrImagePull", "")),
			runnerIs(waiting("PodInitializing", "")),
		}, false, core.Waiting, -1, "container brigada-agent: ErrImagePull"},
		{"running", change{phase(corev1.PodRunning, "", ""), runnerIs(running)},
			false, core.Running, -1, ""},
		{"running, sidecar crashed", change{runnerIs(running), initial("proxy", terminated(1, "Error", ""))},
			false, core.Running, -1, ""},
		{"sidecar out of memory", change{runnerIs(running), initial("job-meter", terminated(137, "OOMKilled", ""))},
			false, core.Running, -1, ""},
		{"completed", change{runnerIs(terminated(100, "Error", `{"v":1,"worker_exit":100}`))},
			false, core.Ended, 100, "the container runner ended with exit code 100"},
		{"agent failure", change{runnerIs(terminated(1, "Error", `{"v":1,"reason":"no lock"}`))},
			false, core.Ended, 1, "the job's agent failed: no lock"},
		{"agent not found", change{runnerIs(terminated(128, "StartError", "no such file"))},
			false, core.Ended, 128, "the job's pod could not start: no such file"},
		{"out of memory", change{runnerIs(terminated(137, "OOMKilled", "")), deletedAt(0)},
			false, core.Ended, 137, "out of memory: the job's pod was limited to 6 GiB"},
		{"evicted by the kubelet", change{
			phase(corev1.PodFailed, "Evicted", "The node was low on resource: memory."),
			runnerIs(terminated(137, "Error", "")),
		}, false, core.Ended, 137, "the job's pod was evicted: The node was low on resource: memory."},
		{"evicted through the API", change{
			runnerIs(running),
			deletedAt(0),
			condition(corev1.DisruptionTarget, corev1.ConditionTrue, "Eviction API: evicting"),
		}, false, core.Running, -1, "the job's pod was evicted: Eviction API: evicting"},
		{"node shuts down", change{
			phase(corev1.PodFailed, "Terminated", "x"),
			runnerIs(terminated(1, "Error", "")),
			condition(corev1.DisruptionTarget, corev1.ConditionTrue, "node shutdown"),
		}, false, core.Ended, 1, "the job's pod was evicted: node shutdown"},
		{"rejected by the kubelet", change{phase(corev1.PodFailed, "OutOfmemory", "Pod was rejected")},
			false, core.Ended, -1, "the job's pod failed: OutOfmemory: Pod was rejected"},
		{"init container failed", change{
			phase(corev1.PodFailed, "", ""),
			initial("prepare", terminated(3, "Error", "")),
			runnerIs(waiting("PodInitializing", "")),
		}, false, core.Ended, -1, "the job's pod could not start: init container prepare ended with exit code 3: Error"},
		{"succeeded without running", change{phase(corev1.PodSucceeded, "", "")},
			false, core.Ended, -1, "the job's pod could not start"},
		{"node lost", change{phase(corev1.PodFailed, "", ""), runnerIs(running)},
			false, core.Ended, -1, "the job's pod ended without an exit code"},
		{"deleted while running", change{runnerIs(running), deletedAt(0)},
			false, core.Running, -1, "the job's pod was deleted"},
		{"deleted before it ran", change{runnerIs(waiting("ContainerCreating", "")), deletedAt(0)},
			false, core.Waiting, -1, "the job's pod was deleted"},
		{"node lost while running", change{runnerIs(running), deletedAt(-10 * time.Second)},
			false, core.Ended, -1, "the job's pod was deleted, and its node did not confirm the end"},
		{"node lost before it ran", change{deletedAt(-10 * time.Second)},
			false, core.Ended, -1, "the job's pod was deleted, and its node did not confirm the end"},
		{"ended on a node lost later", change{runnerIs(terminated(100, "Error", "")), deletedAt(-10 * time.Second)},
			false, core.Ended, 100, "the job's pod was deleted"},
		{"container unknown after a restart", change{runnerIs(corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{ExitCode: 137, Reason: "ContainerStatusUnknown"}})},
			false, core.Ended, 137, "the job's node restarted or lost the job's container"},
		{"stopped by the deletion", change{
			runnerIs(terminated(1, "Error", `{"v":1,"reason":"x"}`)),
			deletedAt(30 * time.Second),
		}, false, core.Ended, 1, "the job's pod was deleted"},
		{"deleted after its end", change{
			runnerIs(terminated(1, "Error", `{"v":1,"reason":"x"}`)),
			deletedAt(2 * time.Minute),
		}, false, core.Ended, 1, "the job's agent failed: x"},
		{"gone while running", change{runnerIs(running)},
			true, core.Missing, -1, "the job's pod was deleted"},
		{"gone after its end", change{runnerIs(terminated(100, "Error", "")), deletedAt(2 * time.Minute)},
			true, core.Missing, 100, "the container runner ended with exit code 100"},
	} {
		st := status(podWith(t, tc.change...), tc.gone, t0.Add(80*time.Second))
		equal(t, tc.name+": phase", st.Phase, tc.phase)
		equal(t, tc.name+": exit code", st.ExitCode, tc.exit)
		equal(t, tc.name+": reason", st.Reason, tc.reason)
		equal(t, tc.name+": out of memory", st.OOMKilled, tc.name == "out of memory")
	}
	equal(t, "never seen", status(nil, true, t0),
		core.Status{Phase: core.Missing, Reason: "the job's pod does not exist", ExitCode: -1, MeterDone: true})
}

func TestReasonIsShort(t *testing.T) {
	long := podWith(t, runnerIs(waiting("ErrImagePull", strings.Repeat("й", 500))))
	if n := len([]rune(status(long, false, t0).Reason)); n != 301 {
		t.Errorf("%d characters", n)
	}
	equal(t, "small", bytes(512<<20), "512 MiB")
	equal(t, "fraction", bytes(3<<29), "1.5 GiB")
}

func TestReportTimesAndSize(t *testing.T) {
	st := status(podWith(t, runnerIs(terminated(102, "Error",
		`{"v":1,"worker_exit":102,"worker_version":"2.0"}`))), false, t0)
	equal(t, "report", st.Report, core.Report{V: 1, WorkerExit: 102, WorkerVersion: "2.0"})
	equal(t, "started", st.StartedAt, t0)
	equal(t, "ended", st.EndedAt, t0.Add(time.Minute))
	equal(t, "size from the spec", st.Size, core.Size{CPU: 1.5, MemoryRequest: 4 << 30, MemoryLimit: 6 << 30})

	for _, message := range []string{"", "text", `{"v":1,"worker_exit":"x"}`} {
		equal(t, message, status(podWith(t, runnerIs(terminated(1, "Error", message))), false, t0).Report, core.Report{})
	}

	resized := podWith(t, runnerIs(terminated(137, "OOMKilled", "")))
	other := resized.Spec.Containers[0].Resources.DeepCopy()
	other.Limits[corev1.ResourceMemory] = *other.Requests.Memory()
	resized.Status.ContainerStatuses[1].Resources = other
	st = status(resized, false, t0)
	equal(t, "size from the status", st.Size.MemoryLimit, 4<<30)
	equal(t, "reason", st.Reason, "out of memory: the job's pod was limited to 4 GiB")
}

func TestNeverRanHasNoStart(t *testing.T) {
	created := func(p *corev1.Pod) { p.CreationTimestamp = at(0) }
	epoch := terminated(128, "Error", "")
	epoch.Terminated.StartedAt = metav1.Unix(0, 0)
	for _, s := range []corev1.ContainerState{
		terminated(128, "StartError", ""), terminated(127, "ContainerCannotRun", ""), epoch,
	} {
		st := status(podWith(t, created, runnerIs(s)), false, t0)
		equal(t, s.Terminated.Reason, st.StartedAt, time.Time{})
		equal(t, s.Terminated.Reason+": ended", st.EndedAt, t0.Add(time.Minute))
	}
}

func TestS5_Meter(t *testing.T) {
	running := corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
	ended, message := runnerIs(terminated(100, "Error", "")), initial(meter, terminated(0, "Completed", "usage"))
	for _, tc := range []struct {
		name string
		pod  *corev1.Pod
		gone bool
		want string
		done bool
	}{
		{"both run", podWith(t, runnerIs(running), initial(meter, running)), false, "", false},
		{"meter restarts", podWith(t, runnerIs(running), message), false, "usage", false},
		{"runner ended", podWith(t, ended, initial(meter, running)), false, "", false},
		{"both ended", podWith(t, ended, message), false, "usage", true},
		{"pod failed", podWith(t, phase(corev1.PodFailed, "", "")), false, "", true},
		{"node lost", podWith(t, deletedAt(-time.Hour)), false, "", true},
		{"gone", podWith(t, ended, initial(meter, running)), true, "", true},
		{"no meter", podWith(t, runnerIs(running),
			func(p *corev1.Pod) { p.Spec.InitContainers = p.Spec.InitContainers[:2] }),
			false, "", true},
	} {
		st := status(tc.pod, tc.gone, t0)
		equal(t, tc.name+": message", st.Meter, tc.want)
		equal(t, tc.name+": done", st.MeterDone, tc.done)
	}
}

func equal[T any](t *testing.T, what string, got, want T) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s:\n got %+v\nwant %+v", what, got, want)
	}
}

// next returns the status that waits in the channel once everything has settled.
func next(t *testing.T, ch <-chan core.Status) core.Status {
	t.Helper()
	synctest.Wait()
	select {
	case st, ok := <-ch:
		if !ok {
			t.Fatal("the channel is closed")
		}
		return st
	default:
		t.Fatal("no status")
		return core.Status{}
	}
}

func silent(t *testing.T, ch <-chan core.Status) {
	t.Helper()
	synctest.Wait()
	select {
	case st, ok := <-ch:
		t.Fatalf("unexpected status %+v (open: %v)", st, ok)
	default:
	}
}

func setStatus(t *testing.T, client *fake.Clientset, change ...func(*corev1.Pod)) {
	t.Helper()
	pod, err := client.CoreV1().Pods("ci").Get(t.Context(), "app-1", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range change {
		f(pod)
	}
	if _, err := client.CoreV1().Pods("ci").Update(t.Context(), pod, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func TestWatchFollowsThePod(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := fake.NewClientset()
		c := cluster(t, client)
		ctx, cancel := context.WithCancel(t.Context())
		ch, second := c.Watch(ctx, "app-1"), c.Watch(ctx, "app-2")
		silent(t, ch) // nothing is known before the listing
		stopped := make(chan struct{})
		go func() {
			defer close(stopped)
			c.Run(ctx)
		}()
		equal(t, "before Start", next(t, ch).Phase, core.Missing)
		equal(t, "other pod", next(t, second).Phase, core.Missing)

		if err := c.Start(ctx, job("app-1"), size); err != nil {
			t.Fatal(err)
		}
		equal(t, "after Start", next(t, ch).Phase, core.Waiting)
		setStatus(t, client, func(p *corev1.Pod) { p.Labels["irrelevant"] = "change" })
		silent(t, ch)
		silent(t, second)

		running := corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: at(0)}}
		setStatus(t, client, runnerIs(running))
		equal(t, "running", next(t, ch).Phase, core.Running)

		// A slow reader finds only the latest status, and the last state survives the pod.
		setStatus(t, client, deletedAt(0))
		synctest.Wait()
		setStatus(t, client, runnerIs(terminated(137, "OOMKilled", "")))
		if err := c.Delete(ctx, "app-1"); err != nil {
			t.Fatal(err)
		}
		st := next(t, ch)
		equal(t, "gone", st.Phase, core.Missing)
		equal(t, "last reason", st.Reason, "out of memory: the job's pod was limited to 6 GiB")
		equal(t, "last exit code", st.ExitCode, 137)
		silent(t, ch)

		watches := 0
		for _, a := range client.Actions() {
			if a.Matches("watch", "pods") {
				watches++
			}
		}
		equal(t, "watches", watches, 1)
		cancel()
		synctest.Wait()
		for _, ch := range []<-chan core.Status{ch, second} {
			if _, ok := <-ch; ok {
				t.Error("the channel is open after the context ended")
			}
		}
		<-stopped // synctest also fails the test when a goroutine stays
		equal(t, "watchers left", len(c.watchers), 0)
	})
}

// TestWatchGap: the informer's watch breaks, and the pod vanishes before the next listing.
func TestWatchGap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := fake.NewClientset()
		stream := watch.NewFake()
		client.PrependWatchReactor("pods", func(clienttesting.Action) (bool, watch.Interface, error) {
			defer func() { stream = nil }()
			if stream == nil {
				return true, nil, io.ErrUnexpectedEOF
			}
			return true, stream, nil
		})
		c := cluster(t, client)
		if err := c.Start(t.Context(), job("app-1"), size); err != nil {
			t.Fatal(err)
		}
		first := stream
		go c.Run(t.Context())
		ch := c.Watch(t.Context(), "app-1")
		equal(t, "listed", next(t, ch).Phase, core.Waiting)

		// The informer hears nothing of this pod: neither its start nor its end.
		if err := c.Start(t.Context(), job("app-2"), size); err != nil {
			t.Fatal(err)
		}
		unheard := c.Watch(t.Context(), "app-2")
		equal(t, "ahead of the informer", next(t, unheard).Phase, core.Waiting)

		for _, name := range []string{"app-1", "app-2"} {
			if err := c.Delete(t.Context(), name); err != nil {
				t.Fatal(err)
			}
		}
		silent(t, ch)
		time.Sleep(recheck)
		st := next(t, unheard)
		equal(t, "never heard of", st.Phase, core.Missing)
		equal(t, "reason", st.Reason, "the job's pod was deleted")

		first.Error(&apierrors.NewResourceExpired("too old").ErrStatus)
		time.Sleep(time.Minute)
		st = next(t, ch)
		equal(t, "after the gap", st.Phase, core.Missing)
		equal(t, "reason", st.Reason, "the job's pod was deleted")
	})
}

// silentInformer returns a cluster whose informer has listed the pods and then hears only what the test sends.
func silentInformer(t *testing.T) (*Cluster, *fake.Clientset, *watch.FakeWatcher) {
	client, stream := fake.NewClientset(), watch.NewFake()
	client.PrependWatchReactor("pods", func(clienttesting.Action) (bool, watch.Interface, error) {
		return true, stream, nil
	})
	c := cluster(t, client)
	go c.Run(t.Context())
	synctest.Wait()
	return c, client, stream
}

// TestJ4_StartDuringGap: a pod created after Watch said Missing is found without the informer.
func TestJ4_StartDuringGap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, _ := silentInformer(t)
		ch := c.Watch(t.Context(), "app-1")
		equal(t, "before Start", next(t, ch).Phase, core.Missing)
		time.Sleep(time.Minute)
		silent(t, ch)
		if err := c.Start(t.Context(), job("app-1"), size); err != nil {
			t.Fatal(err)
		}
		time.Sleep(recheck)
		equal(t, "after Start", next(t, ch).Phase, core.Waiting)
	})
}

// TestWatchNeverGoesBack: the informer's events arrive after a direct read has seen later states.
func TestWatchNeverGoesBack(t *testing.T) {
	running := corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: at(0)}}
	version := func(v string) func(*corev1.Pod) {
		return func(p *corev1.Pod) { p.Namespace, p.ResourceVersion = "ci", v }
	}
	// Compared as text, "9" would be later than "20".
	early, late := podWith(t, version("9")), podWith(t, version("20"), runnerIs(running))
	later := podWith(t, version("30"), runnerIs(terminated(100, "Error", "")))
	synctest.Test(t, func(t *testing.T) {
		c, client, stream := silentInformer(t)
		pods := client.CoreV1().Pods("ci")
		if _, err := pods.Create(t.Context(), late, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		ch := c.Watch(t.Context(), "app-1")
		equal(t, "direct", next(t, ch).Phase, core.Running)
		stream.Add(early)
		silent(t, ch)
		stream.Modify(later)
		equal(t, "caught up", next(t, ch).Phase, core.Ended)
	})
	synctest.Test(t, func(t *testing.T) {
		c, client, stream := silentInformer(t)
		pods := client.CoreV1().Pods("ci")
		if _, err := pods.Create(t.Context(), early, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		ch := c.Watch(t.Context(), "app-1")
		equal(t, "direct", next(t, ch).Phase, core.Waiting)
		if err := c.Delete(t.Context(), "app-1"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(recheck)
		equal(t, "direct", next(t, ch).Phase, core.Missing)
		stream.Add(late)
		silent(t, ch)
		stream.Delete(later)
		st := next(t, ch)
		equal(t, "final phase", st.Phase, core.Missing)
		equal(t, "final exit code", st.ExitCode, 100)
	})
}

// TestE2_LostNode: no event tells that a node is lost, so Watch must notice the overdue deletion by itself.
func TestE2_LostNode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := fake.NewClientset()
		c := cluster(t, client)
		go c.Run(t.Context())
		if err := c.Start(t.Context(), job("app-1"), size); err != nil {
			t.Fatal(err)
		}
		ch := c.Watch(t.Context(), "app-1")
		next(t, ch)
		setStatus(t, client, func(p *corev1.Pod) {
			p.DeletionTimestamp = new(metav1.NewTime(time.Now().Add(time.Minute)))
		})
		equal(t, "deleted", next(t, ch).Phase, core.Waiting)
		time.Sleep(90*time.Second - time.Nanosecond)
		silent(t, ch)
		time.Sleep(time.Nanosecond)
		equal(t, "overdue", next(t, ch).Phase, core.Ended)
	})
}

// TestWatchRetriesReading: an API server that does not answer never makes a pod look missing.
func TestWatchRetriesReading(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := fake.NewClientset()
		var up atomic.Bool
		client.PrependReactor("get", "pods", func(clienttesting.Action) (bool, runtime.Object, error) {
			return !up.Load(), nil, apierrors.NewInternalError(errors.New("down"))
		})
		c := cluster(t, client)
		go c.Run(t.Context())
		ch := c.Watch(t.Context(), "app-1")
		silent(t, ch)
		up.Store(true)
		time.Sleep(recheck)
		equal(t, "after the retry", next(t, ch).Phase, core.Missing)
	})
}

// TestWatchStartsFresh: the informer still shows a waiting pod, as after an outage of the API server.
func TestWatchStartsFresh(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, stream := fake.NewClientset(), watch.NewFake()
		client.PrependWatchReactor("pods", func(clienttesting.Action) (bool, watch.Interface, error) {
			return true, stream, nil
		})
		var down atomic.Bool
		client.PrependReactor("get", "pods", func(clienttesting.Action) (bool, runtime.Object, error) {
			return down.Load(), nil, apierrors.NewServiceUnavailable("restarting")
		})
		c := cluster(t, client)
		if err := c.Start(t.Context(), job("app-1"), size); err != nil {
			t.Fatal(err)
		}
		go c.Run(t.Context())
		synctest.Wait()
		equal(t, "in the cache", c.cached("app-1") != nil, true)

		setStatus(t, client, runnerIs(corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: at(0)}}))
		down.Store(true)
		ch := c.Watch(t.Context(), "app-1")
		time.Sleep(time.Minute)
		silent(t, ch)
		down.Store(false)
		time.Sleep(recheck)
		equal(t, "after the outage", next(t, ch).Phase, core.Running)

		if err := c.Delete(t.Context(), "app-1"); err != nil {
			t.Fatal(err)
		}
		ch = c.Watch(t.Context(), "app-1")
		st := next(t, ch)
		equal(t, "deleted", st.Phase, core.Missing)
		equal(t, "reason", st.Reason, "the job's pod was deleted")
		time.Sleep(time.Minute)
		silent(t, ch) // The cache must not bring the pod back.
	})
}

type hangingPods struct{ typedcorev1.PodInterface }

func (hangingPods) Create(ctx context.Context, _ *corev1.Pod, _ metav1.CreateOptions) (*corev1.Pod, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// TestCallTimeout: an API server that hangs costs 30 seconds, not the unit.
func TestCallTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := cluster(t, fake.NewClientset())
		c.pods = hangingPods{c.pods}
		begin := time.Now()
		if err := c.Start(t.Context(), job("app-1"), size); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("error %v", err)
		}
		equal(t, "waited", time.Since(begin), 30*time.Second)
	})
}
