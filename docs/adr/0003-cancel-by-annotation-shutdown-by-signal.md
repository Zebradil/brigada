# 3. Cancel by annotation, shutdown by signal

2026-12-24, accepted.

The agent needs to know whether the job is cancelled (it ends `cancelled`) or the pod goes away (it ends `failed` with a
readable annotation). A pod deletion alone looks the same in both cases.

The controller announces a cancel by writing the timeout into a pod annotation, which a downward API volume mirrors into
a file. The kubelet updated that file 0.3 to 0.7 seconds after the change. SIGTERM therefore always means shutdown.

On shutdown the agent completes the job itself, before it tells the Worker. The Worker writes its "shutdown signal" text
only into the log, and a job can be completed only once, so the annotation has to come with the first completion.

Rejected: `pods/exec` (needs a strong permission), an HTTP port in the job pod (untrusted code next to it, network
policy), guessing from who deleted the pod (races with the Worker).
