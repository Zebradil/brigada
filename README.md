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

## Job sizes

brigada keeps the usage history of a job under three things: the repository, the workflow file that defines the job, and
the job's display name. For a job of a reusable workflow, that file is the reusable one. Inputs, the event and the
calling workflow are not part of the key, so runs that do different work under one name share one history. The largest
recent run sets the size of the next one, and a run that needs much more than that can be killed for its memory.

If an input decides how much work a job does, put it in the job's name:

```yaml
on:
  workflow_call:
    inputs:
      set:
        type: string
        required: true

jobs:
  build:
    name: build (${{ inputs.set }})
```

- Keep the value in parentheses at the end of the name. brigada then treats the variants like the legs of a matrix: one
  with fewer than three measured runs is sized from all of them together, if they have three.
- Use a few fixed values without parentheses of their own. A commit or a version makes every run a new job without
  history.
- A new name is a new status check, so update branch protection that requires the old one.

If the reusable workflow is not yours, set `name` on the job that calls it. GitHub puts that name in front of the names
of the called jobs, so each variant has its own history but starts from the default size.

## Compared with ARC

[Actions Runner Controller](https://github.com/actions/actions-runner-controller) (ARC) is GitHub's own controller for
the same task. brigada exists because of two things in it: chained jobs wait for their runner, and every scale set needs
its own Helm release and listener pod, which adds up on a personal account, where runners belong to single repositories.

### Speed

Time from the moment GitHub creates a job until its first step runs, with the same job, image and nodes for both:

| | ARC 0.15.0 | brigada 0.1.1 |
| --- | --- | --- |
| First job of a chain | 8 s | 4 s |
| Jobs that wait for the one before, 7 jobs | 7 s or 58 s, median 57 s | 3 to 4 s |
| Three jobs at once, two rounds | 7 to 8 s, one job 93 s | 3 to 5 s |
| Whole chain of eight 24-second jobs | 7 min 55 s | 4 min 2 s |
| The work itself | 24.0 s | 23.6 s |

The long waits come from ARC, not from GitHub: after a runner finishes, ARC can miss the next job until its listener's
next update, about 50 seconds later ([issue](https://github.com/actions/actions-runner-controller/issues/4704), with an
open [fix](https://github.com/actions/actions-runner-controller/pull/4783)). brigada does not make jobs run faster.

### Resources

Measured with eleven repositories, one scale set each:

| | ARC | brigada |
| --- | --- | --- |
| Pods that always run | 12: the controller and a listener per scale set | 1 |
| Their memory | about 260 MiB: 63 MiB and 18 MiB per listener | about 20 MiB |
| Their CPU | about 9 millicores | about 3 millicores |
| Size of a job's pod | fixed per scale set | chosen per job from its past runs |

### What ARC does better

- It is GitHub's product, with many users. brigada is new and speaks a runner protocol that GitHub does not document and
  can change at any time ([ADR 1](docs/adr/0001-speak-the-runner-protocol.md)).
- It serves whole organizations and enterprises. brigada takes a list of repositories.
- It has ready-made modes for container jobs and Docker. brigada has none.
- Its `minRunners` setting keeps idle runners ready, which should hide most of the wait at the price of idle pods. The
  measurement used the default, 0.

### How this was measured

One run on 2026-12-24 on a k3s cluster whose three workers have laptop CPUs, with `minRunners: 0` and enough free room
for every pod: a chain of eight jobs on each side at the same time, then bursts of three in turn. Each job hashes 6 GB
of zeros. Both sides had the runner image on the nodes already, and ARC's runner pods carried a small metrics sidecar.
The workflow is in [`test/benchmark`](test/benchmark/arc-vs-brigada.yaml). Expect other numbers on other clusters, and
other versions of ARC were not tested.

## Documents

- [Configuration](docs/configuration.md): fields, example, permissions, job image
- [Architecture](docs/architecture.md)
- [Specification](docs/spec.md)
- [Decisions](docs/adr/)

The image is `ghcr.io/zebradil/brigada`, for linux/amd64 and linux/arm64.

## Licence

[MIT](LICENSE)
