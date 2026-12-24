# 2. Save the job reference before acquiring

2026-12-24, accepted.

A crash between `acquirejob` and saving the job message would lose the job until GitHub times it out. GitHub answers a
second `acquirejob` from the same runner with 200 and the same job. So the taker saves the reference first, and a
restarted controller acquires again.

Tested only within seconds of the first acquire. If a late second acquire ever fails, the job is skipped and GitHub
ends it when the 10-minute lock runs out.
