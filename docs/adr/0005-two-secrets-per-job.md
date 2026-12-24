# 5. Two Secrets per job

2026-12-24, accepted.

The runner's credentials must never enter the job pod, and the job message must. So they live in two Secrets, tied by
name. A `started` mark on the job Secret, set before the pod is created, tells a restarted controller that a missing pod
was lost and must not be created again: running a job twice is worse than failing it.

Steps never see the job Secret: only the init container mounts it. It copies the files into a memory volume, and the
agent deletes them before it starts the Worker. Otherwise any step could read every secret of the job message from a
file.

What remains, measured on 2026-12-24 and the same for the stock runner on ARC: steps run as the user of the agent and the
Worker. With the kernel's `ptrace_scope=1` a step cannot open their memory. But the Worker is a .NET program, and its
diagnostic socket in `/tmp` is writable for steps; .NET lets a client of that socket request a memory dump. Such a dump
was not tried. `DOTNET_EnableDiagnostics=0` in the Worker's environment would close the socket, and steps would inherit
it.
