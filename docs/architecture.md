# Architecture

brigada is one controller process and one agent binary, shipped in one image.

## Terms

| Term | Meaning |
| --- | --- |
| Taker | A just-in-time runner registration plus its broker session. Takes one job. No pod |
| Demand | Jobs GitHub has assigned to a repository's scale set and that are not over |
| Job | One acquired job. It has the name of the taker that acquired it |
| Job pod | The pod that runs one job. Its main container is called `runner` |
| Agent | brigada's program in the job pod. Starts the Worker, keeps the job's lock and measures the usage |
| Worker | GitHub's stock `Runner.Worker`, unchanged |
| Unit | The goroutine that carries one taker, its job and its pod from creation to clean-up |

## Packages

| Package | Owns | Must not import |
| --- | --- | --- |
| `cmd/brigada` | Flags, configuration, wiring, HTTP server | |
| `cmd/brigada-agent` | `install <bin dir> <secret dir> <job dir>` and `run` | `internal/core`, `internal/kube`, client-go |
| `internal/core` | Units, demand, recovery, decisions of spec chapters 1, 3, 5, 6 | GitHub or Kubernetes types |
| `internal/github` | Scale sets, takers (chapter 2), completing and renewing for the controller | Kubernetes |
| `internal/runservice` | Job message fields, `renewjob`, `completejob`. Shared by controller and agent | |
| `internal/kube` | Pods and state Secrets | GitHub |
| `internal/agent` | Chapter 4, S5 | client-go |
| `internal/sizing` | Size rule, history query, usage records | |

`internal/core/ports.go` holds the interfaces between them. Core gets everything through these, so all of core is
tested with fakes and a fake clock (`testing/synctest`).

Would another forge or executor fit? A Forgejo side returns `Files` its own agent understands; a virtual-machine side
implements `Executor`. Neither changes core.

## Flow

```text
GitHub scale set ──demand──▶ core ──creates──▶ unit
unit: Taker.Take ─▶ Store.SaveJob ─▶ Sizer.Size ─▶ Executor.Start ─▶ Executor events ─▶ finish ─▶ clean up
            │                                              ▲
            └── Taker.WaitCancel ── cancel ────────────────┘
job pod:  init container copies agent and files ─▶ agent: take files, renew, start Worker, feed message ─▶ exit code
```

A unit is written as one straight function over saved state: each step first checks whether it is already done.
Recovery is starting that function with what the listing returned; there is no second code path.

## State

| Object | Name | Holds |
| --- | --- | --- |
| Secret, kind `taker` | `<name>-taker` | The forge's opaque state: registration credentials, session ID, job reference |
| Secret, kind `job` | `<name>-job` | Files for the agent, mounted only in the init container; annotations: job key, run, times, "started" mark, cancel |
| Pod, kind `job` | `<name>` | The job |

Labels: `app.kubernetes.io/managed-by: brigada`, `brigada.zebradil.dev/kind`, `brigada.zebradil.dev/scale-set`.
`<name>` is `<repository, shortened>-<10 random characters>`, at most 50 characters.

## Errors

- A unit handles its own errors and never ends the process.
- Forge errors that mean something are sentinel errors in `internal/core`: `ErrJobGone`, `ErrTakerGone`, `ErrTakerBusy`.
- Everything else is retried where it happens, with backoff, until the unit's context ends or the spec names a limit.

## Testing

- `internal/github`: an `httptest` server plays scale set service, broker and run service, and misbehaves on request.
- `internal/agent`: a small test binary plays the Worker. CI also starts GitHub's Worker in its official image (A3).
- `internal/kube`: client-go's fake clientset; a test sets pod status by hand.
- `internal/core`: in-memory fakes. Recovery is tested by stopping the controller after every single step.
- Real GitHub and a real cluster: the acceptance run, [acceptance.md](acceptance.md).
