# 5. Two Secrets per job

2026-12-24, accepted.

The runner's credentials must never enter the job pod, and the job message must. So they live in two Secrets, tied by
name. A `started` mark on the job Secret, set before the pod is created, tells a restarted controller that a missing pod
was lost and must not be created again: running a job twice is worse than failing it.

Steps never see the job Secret: only the init container mounts it. It copies the files into a memory volume, and the
agent deletes them before it starts the Worker. Otherwise any step could read every secret of the job message from a
file. What remains: steps run as the user of the agent and the Worker, so a hostile step may read their memory. The
stock runner shares that limit.
