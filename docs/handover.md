# Hand-over

## Where things stand

2026-12-24. v1 is built, accepted and running for one test repository.

- All milestones of the [roadmap](roadmap.md) are done; results with links are in [acceptance.md](acceptance.md).
- The controller runs from `main`'s image and serves the label `homelab-brigada`. An hourly soak workflow
  (`brigada-soak`) in the test repository covers success, outputs, a matrix and a `needs:` chain.
- The deployment is in the owner's GitOps repository since
  [1368](https://github.com/Zebradil/myks-homelab/pull/1368). The draft
  [1369](https://github.com/Zebradil/myks-homelab/pull/1369) moves all repositories to brigada and removes ARC; it waits
  for the end of the soak, about 2027-01-07. Its description has the switch order and the rollback.
- Releases: push a tag `v*`; the workflow tests, publishes the image and creates the GitHub release.

## Decided alone

The [ADRs](adr/) hold the reasons. Beyond them:

- The memory request always equals the limit, also for jobs without history (S2).
- When brigada cannot tell whether a pod was created, it fails the job instead of risking a second run (R3).
- On shutdown of a job pod, the agent completes the job before the Worker does, so that the cause becomes an annotation
  (A5).
- Histograms carry no `job` label, because job names are free text. The counters keep it.
- `maxJobs` is one value that counts per repository.

## Questions for the owner

1. After the two-week soak: go ahead with 1369 or drop it?
2. Shall the agent close the Worker's .NET diagnostic socket ([ADR 5](adr/0005-two-secrets-per-job.md))?

## Known gaps

- Nix and image builds that need a remote builder have not run on brigada; the test repository has no credentials for
  them in the new namespace.
- Only one repository has run at a time. Memory use and API load with ten are estimates.
- brigada cannot delete its scale sets, and a changed `scaleSet` leaves the old one's pods and Secrets behind.
- `runner.version` is set by hand next to the image. A mismatch raises `brigada_runner_version_mismatch`.
- A pod deleted by force loses the log of the running step.
- A job without history asks for the default size, so a burst of new jobs can wait for free memory.

## How to resume

Branch and worktree from `main`; implementation; gate (format, `go vet`, `golangci-lint run`, `go test -race ./...`);
independent review; fixes; one squash commit on `main` after green CI on the branch. CI builds the image and runs it the
way a job pod does. After a change to `internal/github`, `internal/agent` or the image, repeat the
[acceptance workflows](../test/acceptance/README.md) on a real repository: fakes did not find either of the two bugs
listed in [acceptance.md](acceptance.md).
