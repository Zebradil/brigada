# Configuration

`brigada --config <file>` reads one YAML file. An unknown field, a missing required field or a value out of range stops
the start with a message that names the field. A change needs a restart: jobs go on meanwhile. `brigada --version` prints
the version.

## Fields

| Field | Type | Default | Meaning |
| --- | --- | --- | --- |
| `scaleSet` | string | required | Name and label of the scale set in each repository, which is what `runs-on` names. Also a label value on brigada's objects |
| `repositories` | list of `owner/name` | required | Repositories to take jobs from |
| `maxJobs` | integer, at least 1 | required | Most takers and jobs per repository at a time |
| `warm` | integer, at least 0 | `1` | Idle takers per repository beyond the demand. A taker is a registration, not a pod |
| `runnerVersion` | version | required | Runner version reported to GitHub: the version of the Worker in the job image |
| `podStartTimeout` | duration, such as `30m` | `30m` | A job fails when its container has not started within this time |
| `credentialsDir` | path | `/etc/brigada/app` | Directory with the App's credentials |
| `listen` | `host:port` | `:8080` | Address of `/metrics` and `/healthz` |
| `sizing.historyURL` | URL | none | Base URL of a Prometheus-compatible API that holds the usage of past jobs. Without it every job gets the default size |
| `sizing.importURL` | URL | none | Endpoint that takes the usage of finished jobs in the Prometheus text format, such as VictoriaMetrics' `/api/v1/import/prometheus`. Without it usage is only logged |
| `sizing.default.cpu` | quantity | required | CPU request of a job without history. There is no CPU limit |
| `sizing.default.memory` | quantity | required | Memory request and limit of a job without history |
| `sizing.memoryByRepository` | map of `owner/name` to quantity | none | Replaces `sizing.default.memory` for a repository, which must be in `repositories` |
| `sizing.memoryCap` | quantity | `9Gi` | Highest memory limit that history can lead to |
| `sizing.memoryFactor` | number, at least 1 | `1.25` | A job's memory limit is this times the highest working set of its past runs |
| `sizing.oomFactor` | number, above 1 | `2` | After an OOM kill the limit is at least this times the limit that killed the job |
| `podTemplate` | pod template | required | Labels, annotations and spec of the job pods |

Quantities are Kubernetes quantities, such as `500m` or `4Gi`.

## Example

```yaml
scaleSet: my-runners
repositories:
  - octo/app
  - octo/website
maxJobs: 10
warm: 1
runnerVersion: 2.330.0
podStartTimeout: 30m
credentialsDir: /etc/brigada/app
listen: :8080
sizing:
  historyURL: http://metrics.example.com:8428
  importURL: http://metrics.example.com:8428/api/v1/import/prometheus
  default:
    cpu: 500m
    memory: 2Gi
  memoryByRepository:
    octo/app: 4Gi
  memoryCap: 9Gi
  memoryFactor: 1.25
  oomFactor: 2
podTemplate:
  metadata:
    labels:
      app: ci-job
  spec:
    securityContext:
      runAsNonRoot: true
      runAsUser: 1001
      fsGroup: 1001
    containers:
      - name: runner
        image: ghcr.io/actions/actions-runner:2.330.0
```

## Pod template

The template needs exactly one container named `runner`. brigada sets its command and its CPU and memory, adds an init
container with the agent, and forces `restartPolicy: Never`, no service account token and no service links. The names
`brigada-agent` (containers) and `brigada-bin`, `brigada-secret`, `brigada-job` and `brigada-control` (volumes) are
reserved.

The agent measures the job's usage itself, which needs nodes with cgroup v2. On others every job gets the default size.
Without pressure information in the kernel (`psi=1`), the pressure samples are 0.

The image of the container `runner` needs:

- GitHub's `Runner.Worker`. Its version belongs into `runnerVersion`. When they differ, brigada logs a warning and sets
  the metric `brigada_runner_version_mismatch`. GitHub rejects versions that are too old.
- The Worker at `/home/runner/bin/Runner.Worker`, or its path in the container's environment variable `BRIGADA_WORKER`.
- The runner's root at `/home/runner`, or its path in `RUNNER_ROOT`. The job's user must be able to write to it. The
  unpatched Worker always uses the parent of its `bin` directory, so `RUNNER_ROOT` has to name that one.

The agent replaces the file `.setup_info` in the runner's root. The Worker prints it at the top of each job's log, in the
group "Runner": runner, brigada version, system, CPU request and memory limit.

The agent sets `DOTNET_EnableDiagnostics=0`, which keeps job steps away from the Worker's memory
([ADR 5](adr/0005-two-secrets-per-job.md)). A step that needs .NET debuggers or profilers sets it to 1 in its own `env`.

Jobs run code from the repositories. brigada does not restrict where they can connect to: an egress policy for the job
pods is your duty. They need to reach GitHub.

## GitHub App

Create a GitHub App with the repository permission _Administration: read and write_ and install it on every configured
repository. `credentialsDir` holds three files, usually a mounted Secret:

| File | Content |
| --- | --- |
| `github_app_id` | The App's ID |
| `github_app_installation_id` | The ID of its installation |
| `github_app_private_key` | A private key of the App in PEM format |

brigada reads them once at the start. All repositories have to belong to the same installation.

## Deployment

- One replica with the strategy `Recreate`: only one controller may run at a time.
- `terminationGracePeriodSeconds` of 30, the default. brigada stops within 25 seconds and leaves running jobs alone.
- The environment variables `POD_NAMESPACE` and `POD_NAME` from the downward API (`metadata.namespace`, `metadata.name`).
- brigada as the first container of its pod. Job pods get the agent from that container's image, so use a tag that never
  moves, or a digest.
- A readiness probe on `/healthz`. It fails until the saved state is listed. While the API server is away at the start,
  brigada waits for it, and a liveness probe on `/healthz` would restart it for nothing.
- A read-only root filesystem and any user are fine.

brigada keeps its state in Secrets and creates the job pods in its own namespace. Give it a namespace of its own: this
Role reads every Secret there.

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: brigada
rules:
  - apiGroups: [""]
    resources: [pods]
    verbs: [get, list, watch, create, patch, delete]
  - apiGroups: [""]
    resources: [secrets]
    verbs: [create, get, list, update, delete]
```
