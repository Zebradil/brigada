# 4. Restart keeps broker sessions, closes message sessions

2026-12-24, accepted.

Broker sessions continue by ID, so the controller leaves them open when it stops. The scale set's message session does
not: after a kill, GitHub answered 409 for 58 seconds. The controller closes it on SIGTERM and otherwise waits. Waiting
only delays new takers; waiting takers still get jobs, and running jobs are not affected.
