# Specification

Numbered rules; tests name the rule they cover. "Must" is meant literally. Terms are in [architecture.md](architecture.md#terms).

## 1. Demand

- **D1** Each configured repository has one scale set, named and labelled with the configured `scaleSet`. brigada creates it when it is missing and corrects its labels.
- **D2** Each repository has one open message session. Its `TotalAssignedJobs` is the demand.
- **D3** Wanted takers = min(`maxJobs`, demand + `warm`). Takers are counted until their job is over and cleaned up.
- **D4** Below the wanted number, brigada creates the missing takers at once, in parallel. A change of demand and the end of a taker both trigger the count.
- **D5** Idle takers above the wanted number for 5 minutes are closed. A taker that got a job meanwhile is kept.
- **D6** The capacity reported to GitHub is `maxJobs`.
- **D7** A session conflict (409) at start is retried every 5 seconds without limit; existing takers and jobs go on meanwhile. On SIGTERM brigada closes the session, so the next start does not wait.
- **D8** Failures to create a taker back off per repository from 1 second to 1 minute. One failing repository does not affect the others.

## 2. Taking a job

- **T1** A taker is one just-in-time registration plus one broker session, and takes at most one job.
- **T2** The taker's state is saved before every step that cannot be repeated without it: its name before registration, its credentials before the session, the session ID before polling, the job reference before `acquirejob`.
- **T3** A taker loaded from saved state continues at the first step not done. A name without credentials: brigada removes a registration of that name and registers anew. A job reference: brigada acquires the same job again, which GitHub allows for the same runner.
- **T4** The runner token is renewed 5 minutes before it expires, and at once after `ForceTokenRefresh` or a 401.
- **T5** Polling reports `Online` while idle and `Busy` once a job is acquired.
- **T6** GitHub repeats a job message until the job is acquired. Repeats of the job being acquired are ignored. `should_acknowledge` is answered best-effort with a 5-second limit; a job-not-found answer drops the message.
- **T7** `acquirejob` answers 404, 409 and 422 with `"source":"actions-run-service"` in the body mean "skip this job": the taker forgets the reference and polls on, after a delay that grows from 1 second to 1 minute. Other failures, also a 404 that a gateway gives, are retried with T11's backoff for 10 minutes, the life of a lock, then treated the same way: the job may have been acquired although the answer was lost.
- **T8** `RunnerSessionInvalid`: open a new session. A 409 on that is retried every 10 seconds for 4 minutes, then the taker is discarded.
- **T9** `RunnerNotFound` or `invalid_client`: the registration is gone, the taker is discarded and D4 replaces it.
- **T10** `RunnerVersionTooOld`: logged as an error, counted in a metric, and the taker backs off for 1 minute.
- **T11** Network errors, 429 and 5xx: retry with jittered backoff from 1 to 30 seconds, `Retry-After` honoured.
- **T12** Runner update and configuration messages are logged and ignored. Unknown message types too.

## 3. Running a job

- **J1** After `acquirejob`, brigada saves the job Secret before anything else, then creates the pod. The Secret holds the job message as received and the runner's `.runner` file; never `.credentials`, `.credentials_rsaparams`, the session ID or the App key. Only the init container mounts it: job steps must not find the message, which holds the job token and all secrets.
- **J2** One name identifies the runner registration, the pod and, with a suffix, both Secrets.
- **J3** The pod is the configured template with: an init container that installs the agent and copies the job Secret's files into a memory volume, the agent as the command of the container `runner`, the memory volume (writable) and the control file mounted there, resources from sizing, these resources and their reason as `BRIGADA_` variables, `restartPolicy: Never`, no service account token, no service links.
- **J4** Before creating the pod, brigada marks the job Secret as started. A marked job whose pod is missing is never started again: its pod was lost. Exception: the create call itself failed and the pod does not exist.
- **J5** brigada renews the lock every 60 seconds from acquire until the container `runner` has started. A failed renewal is retried every 10 seconds. "Job not found" means the job is over on GitHub: brigada deletes the pod and reports nothing.
- **J6** The job fails when the container `runner` has not started within `podStartTimeout`, or 2 minutes before the job token expires, whichever is earlier. The annotation carries the last scheduling or waiting reason.
- **J7** Several processes may renew the same lock; the hand-over in J5 needs no coordination.

## 4. The agent

- **A1** The agent reads the job's files and deletes them; if it cannot, it does not start the Worker. It renews the lock once before it starts the Worker, with up to 5 tries 10 seconds apart; then every 60 seconds, a failure being retried every 10 seconds.
- **A2** It writes `.runner` into `RUNNER_ROOT` (default `/home/runner`, the root of the official image; the unpatched Worker ignores the variable and uses the parent of its `bin`), starts the Worker with `spawnclient <in> <out>` and sends the job message as frame 1 (UTF-16LE) within 30 seconds.
- **A3** The Worker gets the container's environment plus `GITHUB_ACTIONS=true`, `CI=true` and `DOTNET_EnableDiagnostics=0` unless set, without variables that start with `BRIGADA_`.
- **A4** Cancel: when the control file holds a cancel timeout, the agent sends frame 2 once. After max(timeout, 60 s) - 15 s it kills the Worker's process group.
- **A5** SIGTERM or SIGINT without a cancel, while the Worker runs: the agent completes the job as `failed` with one annotation that says that the pod was shut down, because the Worker's own completion carries none. It tries twice, 5 seconds in total at most. Then, whatever came of it, it sends frame 3, so that the Worker ends its steps and uploads its log. If the agent completed the job, it stops renewing, ignores a later cancel and exits with 102 whatever the Worker's exit code. If not, the Worker completes the job. A Worker that completed the job by itself before that wins. SIGTERM after a cancel changes nothing.
- **A6** Renewal says "job not found": the agent sends frame 2 and kills the Worker after 30 seconds.
- **A7** Exit code: 102 after a completion under A5, else the Worker's own if it is 100 to 105, else 1; 1 also when the Worker never ran.
- **A8** The termination message is JSON: `v` (1), `worker_exit`, `worker_version` (from the Worker's trace log), `reason` (one line, only when the exit code is 1 or after a completion under A5) and `usage` (S5). It holds no tokens and no environment values.
- **A9** Worker output goes to the container's log.
- **A10** Before the Worker starts, the agent writes `.setup_info` into `RUNNER_ROOT`, which the Worker prints at the top of the job's log: runner name and group, machine name, brigada version, OS, kernel, architecture, CPU request, memory limit and what the size is based on. Nothing else about the cluster goes in, since the logs of public repositories are public. A failure to write it is logged and does not stop the job.

## 5. The end of a job

- **E1** Exit code 100 to 105 of `runner`: the Worker completed the job, or the agent did under A5. brigada reports nothing to GitHub.
- **E2** Any other end without a cancel: brigada completes the job as `failed` with one annotation, level failure. The text names the cause: out of memory with the limit, pod deleted, pod evicted, pod could not start, agent failure.
- **E3** Any other end after a cancel: brigada completes the job as `canceled`.
- **E4** `completejob` answers "job not found": the job was already completed. That is success. Other failures are retried for 5 minutes with T11's backoff.
- **E5** The annotation reaches GitHub within 30 seconds of the pod's death.
- **E6** Cancel arrives on the taker's broker session, which stays open for the whole job. Before the pod's container started, brigada deletes the pod and completes the job as `canceled`. After that it writes the timeout into the pod's cancel annotation, which the kubelet mirrors into the control file, and deletes the pod 30 seconds after the timeout if it still runs.
- **E7** Clean-up: usage record, then pod, job Secret, registration, broker session, taker Secret, in this order. A registration that is still busy keeps its session. Each step may find its object gone. The taker Secret goes last because it leads to the others.

## 6. Restart

- **R1** All state is in the cluster: taker Secrets, job Secrets, pods. A restarted controller lists them once and continues every taker and job from where it stood.
- **R2** SIGTERM stops the controller without touching takers, jobs or pods; only the message sessions are closed. Core stops within 10 seconds, the process within 25.
- **R3** Killing the controller between any two steps loses no job and runs none twice.
- **R4** A job that ended while the controller was down is finished under chapter 5 after the restart.
- **R5** A job Secret or pod without a taker Secret is deleted after the first full listing.
- **R6** Only one controller runs at a time: the Deployment uses `Recreate`. There is no leader election.

## 7. Sizing

- **S1** The job key is repository, workflow file and job display name, lower case: `github.repository`, `job.workflow_ref` up to `@`, `jobDisplayName` of the message.
- **S2** The size comes from the runs of the last 30 days by the rule in `internal/sizing`; without history from the configured default, per repository if set. The memory request always equals the limit: a burst waits for room instead of overcommitting a node.
- **S3** A failed or slow history query (over 2 seconds) gives the default size and never delays or fails a job.
- **S4** After each job brigada writes the `ci_job_*` samples through the import endpoint. Failed writes are retried every 30 seconds, at most 20 times, at most 1000 waiting.
- **S5** The agent measures its container from the Worker's start to its end, through the container's own cgroup (v2): the highest working set, sampled every 100 ms, the memory peak, CPU time and pressure. A job without a measurement, for example after an OOM kill, is recorded as incomplete. An OOM kill still raises the next sizes, because the verdict and the limit come from the pod.

## 8. Configuration and operation

- **C1** One YAML file. Unknown fields, missing required fields and values out of range stop the start with a message that names the field.
- **C2** The App credentials are read from files, never from the configuration or arguments.
- **C3** `/metrics` and `/healthz` on one port. `/healthz` fails when the initial listing is not done.
- **C4** Logs are JSON lines. No token, key, job message or environment value is ever logged, also not inside an error text of an HTTP call.
- **C5** `runnerVersion` is reported to GitHub. When a job's `worker_version` differs, brigada logs a warning and sets `brigada_runner_version_mismatch`.
