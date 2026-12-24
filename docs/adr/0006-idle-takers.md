# 6. How long idle takers live

2026-12-24, accepted.

A taker that waits costs a registration and one long poll. If GitHub dropped idle takers, keeping one warm would need
regular replacement.

Measured: a taker that had been idle for 2 hours and 14 minutes, with token renewals in between, acquired its job 2 seconds
after the job was created. GitHub did not end its session.

Decision: takers are not replaced by age. A taker that GitHub does drop is replaced when it notices (T8, T9). `warm`
defaults to 1, which makes the first job of a burst and every link of a `needs:` chain start at once.
