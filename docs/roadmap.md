# Roadmap

| | Scope | Spec | Depends on | Status |
| --- | --- | --- | --- | --- |
| M0 | Protocol proof against real GitHub | | | done, go ([ADR 1](adr/0001-speak-the-runner-protocol.md)) |
| M1 | Documents, ports, run service client | all | M0 | done |
| M2 | `internal/github` | 1 (D1, D2, D6, D7), 2, E4 | M1 | in progress |
| M3 | `internal/agent`, `cmd/brigada-agent` | 4 | M1 | in progress |
| M4a | `internal/kube` | J2 to J4, E6, state | M1 | in progress |
| M4b | `internal/core` | 1, 3, 5, 6 | M1 | in progress |
| M5 | `internal/sizing` | 7 | M1 | in progress |
| M6 | `cmd/brigada`: configuration, metrics, wiring; image, release | 8 | M2 to M5 | |
| M7 | Acceptance on a real repository | all | M6 | |
| M8 | Hand-over to GitOps, soak | | M7 | |

M2 to M5 run in parallel: each owns its packages and meets the others only in `internal/core/ports.go`.

## Log

- 2026-12-24: M0 done. M1 done.
