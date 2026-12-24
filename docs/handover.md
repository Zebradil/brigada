# Hand-over

## Where things stand

2026-12-24, one unattended session builds v1.

- M0 and M1 are done. M2, M3, M4a, M4b and M5 run in parallel, one worktree each under `.worktrees/`, branches
  `wt/261224-041539-<milestone>`, one implementing agent each. Their commits stay local until the gate.
- Idle probe of M0 runs on scale sets `homelab-brigada-idle-a` and `-b` in the test repository.
- Next: gate and review each milestone, squash into `main`, then M6.

## How a milestone runs

Branch and worktree from `main`; implementation; gate (format, `go vet`, `golangci-lint run`, `go test -race ./...`, image
build); independent review; fixes; one squash commit on `main` after green CI on the branch.

## Decided alone

See [ADRs](adr/).

## Questions for the owner

None yet.
