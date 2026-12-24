# Roadmap

| | Scope | Spec | Depends on | Status |
| --- | --- | --- | --- | --- |
| M0 | Protocol proof against real GitHub | | | done, go ([ADR 1](adr/0001-speak-the-runner-protocol.md)) |
| M1 | Documents, ports, run service client | all | M0 | done |
| M2 | `internal/github` | 1 (D1, D2, D6, D7), 2, E4 | M1 | done |
| M3 | `internal/agent`, `cmd/brigada-agent` | 4 | M1 | done |
| M4a | `internal/kube` | J2 to J4, E6, state | M1 | done |
| M4b | `internal/core` | 1, 3, 5, 6 | M1 | done |
| M5 | `internal/sizing` | 7 | M1 | done |
| M6 | `cmd/brigada`: configuration, metrics, wiring; image, release | 8 | M2 to M5 | done |
| M7 | Acceptance on a real repository | all | M6 | done ([results](acceptance.md)) |
| M8 | Hand-over to GitOps, soak | | M7 | done, pull requests wait for the owner |

M2 to M5 run in parallel: each owns its packages and meets the others only in `internal/core/ports.go`.

## Log

- 2026-12-24: v1 done (M0 to M8). The soak runs.
