# Acceptance of v1

2026-12-24, on a four-node cluster with a dedicated namespace and one test repository. Times come from GitHub's jobs
API (`started_at - created_at`, whole seconds) and from the controller's log. "Started" there means that brigada took the job;
the pod runs a few seconds later (mean 5.7 s from acquired to running in the behaviour run, waiting for room included).

| Requirement | Result | Run |
| --- | --- | --- |
| Success, failing step, outputs, masking, matrix, nested reusable workflows, `timeout-minutes`, artifact, cache | Pass: every job ends as on ARC. Jobs started after 1 to 2 s (ARC 7 to 12 s) | [brigada](https://github.com/Zebradil/github-actions-playground/actions/runs/51513307784), [ARC](https://github.com/Zebradil/github-actions-playground/actions/runs/51499239149) |
| Cancel | Pass: three running jobs `cancelled` within 8 s | [run](https://github.com/Zebradil/github-actions-playground/actions/runs/51513656042) |
| Out of memory | Pass: "out of memory: the job's pod was limited to 6 GiB" | [run](https://github.com/Zebradil/github-actions-playground/actions/runs/51514347795) |
| Pod deleted, gracefully and by force | Pass after a fix: both failed within 4 s with the cause, the third job went on | [run](https://github.com/Zebradil/github-actions-playground/actions/runs/51516386506), [before the fix](https://github.com/Zebradil/github-actions-playground/actions/runs/51513780282) |
| Pod that fits nowhere, limit set to 1 minute | Pass: failed after 60 s with the scheduler's reason | [run](https://github.com/Zebradil/github-actions-playground/actions/runs/51514886541) |
| Controller restarted with three running jobs | Pass: ready again after 2 s, all three succeeded | [run](https://github.com/Zebradil/github-actions-playground/actions/runs/51514469298) |
| Controller killed, then the running jobs cancelled | Pass: `cancelled` within 9 s | [run](https://github.com/Zebradil/github-actions-playground/actions/runs/51515083228) |
| Jobs cancelled while the controller is down | Pass: `cancelled` 7 s after its return | [run](https://github.com/Zebradil/github-actions-playground/actions/runs/51515152712) |
| 50 chained hand-overs, each within 10 s | Pass: median 1 s, maximum 2 s (ARC, 10 hand-overs: median 56 s, maximum 98 s) | [brigada](https://github.com/Zebradil/github-actions-playground/actions/runs/51516804317), [ARC](https://github.com/Zebradil/github-actions-playground/actions/runs/51499264584) |
| 20 jobs with `maxJobs` 10 | Pass: 20 succeeded, each acquired once, never more than 10 pods. Jobs over the cap waited up to 69 s | [run](https://github.com/Zebradil/github-actions-playground/actions/runs/51517765647) |
| Nothing left over | Pass: no job pod, no job Secret, no runner but the one idle taker | |
| `ci_job_*` records under ARC's keys | Pass: 12 of 12 keys identical | |

## Bugs found on the cluster

- Every job of the [first run](https://github.com/Zebradil/github-actions-playground/actions/runs/51511943826) failed: the image held the program as `/brigada`, and job pods mount volumes below
  that path. The program moved, and CI now runs the image the way a job pod does. The failure itself was reported as it
  should: an annotation on each job within 8 s.
- A pod deleted gracefully failed its job with only "The operation was canceled.": the Worker writes its shutdown message
  to the log, never to the annotations. The agent now completes the job with the cause before it stops the Worker
  ([ADR 3](adr/0003-cancel-by-annotation-shutdown-by-signal.md)). A pod deleted by force still loses the step's log.
