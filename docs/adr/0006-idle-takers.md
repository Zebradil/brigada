# 6. How long idle takers live

2026-12-24, accepted.

A taker that waits costs a registration and one long poll. If GitHub dropped idle takers, keeping one warm would need
regular replacement.

Measured with two takers, idle for 2 hours and 14 minutes and for 2 hours and 33 minutes, with token renewals in between.
Both acquired a job within 2 seconds of its creation. GitHub did not end their sessions. Longer waits were not measured.

Decision: takers are not replaced by age. A taker that GitHub does drop is replaced when it notices (T8, T9). `warm`
defaults to 1, which makes the first job of a burst and every link of a `needs:` chain start at once.
