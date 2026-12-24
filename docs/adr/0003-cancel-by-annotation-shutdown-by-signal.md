# 3. Cancel by annotation, shutdown by signal

2026-12-24, accepted.

The Worker needs to know whether it is cancelled (job ends `cancelled`) or its machine goes away (job ends `failed`
with a readable annotation). A pod deletion alone looks the same in both cases.

The controller announces a cancel by writing the timeout into a pod annotation, which a downward API volume mirrors into
a file. The kubelet updated that file 0.3 to 0.7 seconds after the change. SIGTERM therefore always means shutdown.

Rejected: `pods/exec` (needs a strong permission), an HTTP port in the job pod (untrusted code next to it, network
policy), guessing from who deleted the pod (races with the Worker).
