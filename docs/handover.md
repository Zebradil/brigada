# Hand-over

## Where things stand

2026-12-24, one unattended session builds v1.

- M0, M1, M4a (`internal/kube`) and M5 (`internal/sizing`) are on `main`; M2 (`internal/github`) is reviewed, fixed and
  landing. The others have one worktree each under `.worktrees/`, branches `wt/261224-041539-<milestone>`:
  - M3 (`internal/agent`): fix round running. It also changes `internal/kube`: the job message reaches the agent through
    a memory volume and is deleted before the Worker starts.
  - M4b (`internal/core`): fix round running (stale statuses, refused pods, double runs, counters). It touches recovery,
    so the same reviewer verifies it before it lands.
- Idle probe of M0 runs on scale sets `homelab-brigada-idle-a` and `-b` in the test repository; the first gets its job
  after 06:25 CET, the second as late as possible.
- Next: land each milestone after gate, review and fixes, then M6.

For M6:

- `kube.Cluster.Run` must run before anything watches a pod. client-go logs through klog: send that to slog (C4).
- The sizer's `Run` ends only after the core's last `Record`.
- `github.Config` needs both hooks, `Failed` and `TooOld`; nil panics.
- The image must also contain `/brigada-agent`.

## How a milestone runs

Branch and worktree from `main`; implementation; gate (format, `go vet`, `golangci-lint run`, `go test -race ./...`, image
build); independent review; fixes; one squash commit on `main` after green CI on the branch.

## Decided alone

See [ADRs](adr/).

## Questions for the owner

None yet.
