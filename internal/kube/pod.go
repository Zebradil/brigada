package kube

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"

	"github.com/zebradil/brigada/internal/core"
)

const (
	runner = "runner"    // the template's main container
	meter  = "job-meter" // the template's optional usage sidecar

	// brigada's init container and volumes. The job's files go from the Secret into memory, where the agent can delete
	// them before a step runs.
	agentContainer = "brigada-agent"
	binVolume      = "brigada-bin"
	secretVolume   = "brigada-secret"
	jobVolume      = "brigada-job"
	controlVolume  = "brigada-control"

	binDir     = "/brigada/bin"
	secretDir  = "/brigada/secret"
	jobDir     = "/brigada/job"
	controlDir = "/brigada/control"

	annRepository = prefix + "repository"
	annWorkflow   = prefix + "workflow"
	annJob        = prefix + "job"
	annRunID      = prefix + "run-id"
	annCancel     = prefix + "cancel"
)

// ParseTemplate reads a pod template from YAML or JSON. Unknown and repeated fields are errors.
func ParseTemplate(b []byte) (corev1.PodTemplateSpec, error) {
	var t corev1.PodTemplateSpec
	err := yaml.UnmarshalStrict(b, &t)
	return t, err
}

func checkTemplate(t *corev1.PodTemplateSpec) error {
	runners := 0
	for _, c := range t.Spec.Containers {
		switch c.Name {
		case runner:
			runners++
		case agentContainer:
			return fmt.Errorf("container name %s is reserved", c.Name)
		}
	}
	if runners != 1 {
		return errors.New("needs exactly one container named " + runner)
	}
	for _, c := range t.Spec.InitContainers {
		if c.Name == runner || c.Name == agentContainer {
			return fmt.Errorf("init container name %s is reserved", c.Name)
		}
	}
	for _, v := range t.Spec.Volumes {
		if slices.Contains([]string{binVolume, secretVolume, jobVolume, controlVolume}, v.Name) {
			return fmt.Errorf("volume name %s is reserved", v.Name)
		}
		if v.Projected != nil && slices.ContainsFunc(v.Projected.Sources,
			func(p corev1.VolumeProjection) bool { return p.ServiceAccountToken != nil }) {
			return fmt.Errorf("volume %s holds a service account token, which jobs must not get", v.Name)
		}
	}
	return nil
}

func (c *Cluster) meta(name, kind string) metav1.ObjectMeta {
	return metav1.ObjectMeta{
		Name:        name,
		Labels:      map[string]string{labelManagedBy: "brigada", labelKind: kind, labelScaleSet: c.scaleSet},
		Annotations: map[string]string{},
	}
}

func describe(annotations map[string]string, job *core.Job) {
	annotations[annRepository] = job.Key.Repository
	annotations[annWorkflow] = job.Key.Workflow
	annotations[annJob] = job.Key.Job
	annotations[annRunID] = job.RunID
}

// pod is the template with everything J3 adds to it.
func (c *Cluster) pod(job *core.Job, size core.Size) *corev1.Pod {
	t := c.template.DeepCopy()
	pod := &corev1.Pod{ObjectMeta: c.meta(job.Name, kindJob), Spec: t.Spec}
	describe(pod.Annotations, job)
	pod.Labels = merged(t.Labels, pod.Labels)
	pod.Annotations = merged(t.Annotations, pod.Annotations)

	s := &pod.Spec
	s.RestartPolicy = corev1.RestartPolicyNever
	s.AutomountServiceAccountToken = new(false)
	s.EnableServiceLinks = new(false)
	if s.TerminationGracePeriodSeconds == nil {
		s.TerminationGracePeriodSeconds = new(int64(60))
	}
	s.Volumes = append(s.Volumes,
		corev1.Volume{Name: binVolume, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		// Readable by everyone, since the template may lack an fsGroup. Only the init container mounts it.
		corev1.Volume{Name: secretVolume, VolumeSource: corev1.VolumeSource{
			Secret: &corev1.SecretVolumeSource{SecretName: job.Name + jobSuffix, DefaultMode: new(int32(0o444))}}},
		corev1.Volume{Name: jobVolume, VolumeSource: corev1.VolumeSource{
			EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory}}},
		corev1.Volume{Name: controlVolume, VolumeSource: corev1.VolumeSource{
			DownwardAPI: &corev1.DownwardAPIVolumeSource{Items: []corev1.DownwardAPIVolumeFile{{
				Path:     "cancel",
				FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.annotations['" + annCancel + "']"},
			}}}}},
	)
	s.InitContainers = slices.Insert(s.InitContainers, 0, corev1.Container{
		Name:    agentContainer,
		Image:   c.agentImage,
		Command: []string{"/brigada-agent", "install", binDir, secretDir, jobDir + "/files"},
		VolumeMounts: []corev1.VolumeMount{
			{Name: binVolume, MountPath: binDir},
			{Name: secretVolume, MountPath: secretDir, ReadOnly: true},
			{Name: jobVolume, MountPath: jobDir},
		},
		// The job's files count against the memory limit. A Secret holds at most 1 MiB.
		Resources: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("10m"), corev1.ResourceMemory: resource.MustParse("16Mi")},
			Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("64Mi")},
		},
		SecurityContext: &corev1.SecurityContext{
			RunAsNonRoot: new(true),
			// Set here, so that a template whose pod runs as root does not stop this container.
			RunAsUser:                new(int64(65532)),
			AllowPrivilegeEscalation: new(false),
			ReadOnlyRootFilesystem:   new(true),
			Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
			SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
		},
	})

	r := &s.Containers[slices.IndexFunc(s.Containers, func(c corev1.Container) bool { return c.Name == runner })]
	r.Command, r.Args = []string{binDir + "/brigada-agent", "run"}, nil
	r.SecurityContext = hardenRunner(r.SecurityContext)
	// The job runs once, and the agent's report is read from the default place.
	r.RestartPolicy, r.RestartPolicyRules = nil, nil
	r.TerminationMessagePath, r.TerminationMessagePolicy = "", ""
	r.VolumeMounts = append(r.VolumeMounts,
		corev1.VolumeMount{Name: binVolume, MountPath: binDir, ReadOnly: true},
		corev1.VolumeMount{Name: jobVolume, MountPath: jobDir},
		corev1.VolumeMount{Name: controlVolume, MountPath: controlDir, ReadOnly: true},
	)
	// Other resources of the template, such as devices, stay.
	r.Resources.Requests = merged(r.Resources.Requests, corev1.ResourceList{
		corev1.ResourceCPU:    *resource.NewMilliQuantity(int64(math.Round(size.CPU*1000)), resource.DecimalSI),
		corev1.ResourceMemory: *resource.NewQuantity(size.MemoryRequest, resource.BinarySI),
	})
	r.Resources.Limits = merged(r.Resources.Limits, corev1.ResourceList{
		corev1.ResourceMemory: *resource.NewQuantity(size.MemoryLimit, resource.BinarySI),
	})
	delete(r.Resources.Limits, corev1.ResourceCPU)
	return pod
}

// hardenRunner adds the restricted-profile baseline the runner container is missing, without overriding what the
// template set. ReadOnlyRootFilesystem is left off on purpose: the Worker writes its work tree and RUNNER_TEMP. This is
// defense in depth against privilege escalation and container breakout; it does not stop a step reading another step's
// secret, which is an ordinary same-user read the OS allows.
func hardenRunner(sc *corev1.SecurityContext) *corev1.SecurityContext {
	if sc == nil {
		sc = &corev1.SecurityContext{}
	}
	if sc.AllowPrivilegeEscalation == nil {
		sc.AllowPrivilegeEscalation = new(false)
	}
	if sc.Capabilities == nil {
		sc.Capabilities = &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}}
	}
	if sc.SeccompProfile == nil {
		sc.SeccompProfile = &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault}
	}
	return sc
}

// merged returns base with over's entries put on top.
func merged[M ~map[K]V, K comparable, V any](base, over M) M {
	out := M{}
	maps.Copy(out, base)
	maps.Copy(out, over)
	return out
}
