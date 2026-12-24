# 5. Two Secrets per job

2026-12-24, accepted.

The runner's credentials must never enter the job pod, and the job message must. So they live in two Secrets, tied by
name. A `started` mark on the job Secret, set before the pod is created, tells a restarted controller that a missing pod
was lost and must not be created again: running a job twice is worse than failing it.
