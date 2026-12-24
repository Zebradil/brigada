# 5. Two Secrets per job

2026-12-24, accepted.

The runner's credentials must never enter the job pod, and the job message must. So they live in two Secrets, tied by
name. A `started` mark on the job Secret, set before the pod is created, tells a restarted controller that a missing pod
was lost and must not be created again: running a job twice is worse than failing it.

Steps never see the job Secret: only the init container mounts it. It copies the files into a memory volume, and the
agent deletes them before it starts the Worker. Otherwise any step could read every secret of the job message from a
file.

Steps run as the user of the agent and the Worker. Measured on 2026-12-24, and the same for the stock runner on ARC: with
the kernel's `ptrace_scope=1` a step cannot open their memory, but it can write to the diagnostic socket that the Worker,
a .NET program, opens in `/tmp`. .NET lets a client of that socket request a memory dump. So the agent starts the Worker
with `DOTNET_EnableDiagnostics=0`. CI starts GitHub's Worker both ways: with the variable there is no socket, without it
there is one. Steps inherit the variable: .NET debuggers and profilers do not work in jobs unless the workflow or the pod
template sets it to 1. In the pod template that opens the Worker's socket again.
