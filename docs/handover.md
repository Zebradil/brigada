# Hand-over

## Where things stand

2026-12-24, one unattended session builds v1.

- M0 to M3, M4a and M5 are on `main`.
- M4b (`internal/core`, and changes to `internal/kube`), worktree `.worktrees/wt-261224-041539-m4b-core`, commit 783bdad:
  reviewed, fixed, gate passed. The reviewer verifies the fixes, since they touch recovery; then it lands.
- Idle probe of M0 runs on scale sets `homelab-brigada-idle-a` and `-b` in the test repository; the first gets its job
  after 06:25 CET, the second as late as possible.
- Next: land M4b, then M6.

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
