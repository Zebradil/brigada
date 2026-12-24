# brigada

One small controller that runs GitHub Actions jobs on Kubernetes. It takes jobs for a list of repositories itself and
creates one pod per job, sized for that job. There are no listener pods, no idle runner pods and no custom resources.

**Status:** early, one user.

The name is Russian _бригада_, a work crew.

## How it works

1. brigada keeps one scale set per repository and learns from GitHub how many jobs wait for it.
2. For each job, and a few ahead, it registers a just-in-time runner. That is a registration, not a pod.
3. When GitHub gives such a runner a job, brigada chooses a size from the usage of past runs and creates a pod.
4. An agent in the pod feeds the job to GitHub's stock `Runner.Worker` and keeps the job alive on GitHub.
5. All state is in Secrets and pods, so a restarted controller continues every job.

## Documents

- [Configuration](docs/configuration.md): fields, example, permissions, job image
- [Architecture](docs/architecture.md)
- [Specification](docs/spec.md)
- [Decisions](docs/adr/)

The image is `ghcr.io/zebradil/brigada`, for linux/amd64 and linux/arm64.

## Licence

[MIT](LICENSE)
