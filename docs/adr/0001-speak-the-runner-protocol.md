# 1. Speak the runner protocol ourselves

2026-12-24, accepted.

A throwaway client answered the open questions against real GitHub (scale set, just-in-time runner, broker, run service).

| Question | Answer |
| --- | --- |
| Session, acknowledge, acquire, renew, complete from our client? | Yes. A job completed without any Worker shows as `success` |
| Does the stock Worker accept the `acquirejob` reply as received? | Yes, unmodified, as one UTF-16LE frame. Outputs, masking and logs work; exit code 100 |
| Continue a broker session after a crash? | Yes, by session ID. A cancel issued meanwhile arrives on the first poll |
| Do two renewing processes disturb each other? | No. Each renewal sets the lock 10 minutes ahead |
| Second session for a live runner? | 409 |
| Second completion, or a renewal after completion? | 404 `workflow instance not found`; the result does not change |
| Second `acquirejob` by the same runner? | 200 with the same job |
| Removing a runner that is already gone? | Success, not 404 |
| How long does an idle taker live? | See [ADR 6](0006-idle-takers.md) |

Observed timings: job created to acquired 2 s with a waiting taker; cancel to message 1 s; registration, login and session 1.2 s.

Details that differ from a reading of the runner's source: credential keys are capitalised (`ClientId`,
`AuthorizationUrl`); there is no `oauthEndpointUrl`; the runner token lives 50 minutes; an idle poll answers 202 after
65 seconds; `timeout` in a cancel reads `0.00:05:00.0000`; the registration disappears by itself once its job is over.

Decision: go. The protocol is undocumented, so its use stays inside `internal/github` and `internal/runservice`.
