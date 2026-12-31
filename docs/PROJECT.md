# Project

`java-token-fair-queue` is a public open-source Java library under the MIT license. Maven coordinates: `io.github.trysac:java-token-fair-queue`; package: `io.github.trysac.java_token_fair_queue`.

## Objective

Share one model between clients by tokens instead of by number of requests, so that a client with large requests cannot keep the others waiting. The queue assigns each client a weight and schedules by virtual time derived from estimated tokens; when a task reports real tokens, the client's account is corrected by the difference.

## Scope

- Public API: `TokenFairQueue`, `TokenFairQueue.Builder`, `TokenResult`, `TokenTask`, `QueueFullException`, `ClientMetrics`, and the `Main` demonstration.
- Weighted virtual-time scheduling with an injectable `java.time.Clock`, and an idle client receiving no saved credit.
- Global concurrency, per-client concurrency, and a limit on waiting jobs; a full waiting queue rejects with `QueueFullException`.
- Cancellation and timeouts: waiting tasks are removed, running tasks are interrupted, and slots are freed when tasks return.
- Per-client metrics: waiting time, tokens served, share of total tokens served, and rejections.
- Virtual-thread execution and `AutoCloseable` shutdown.
- Unit tests, jqwik property tests, and a runnable `Main` example.

## Out of scope

- Distributed queues or coordination between processes.
- Persistence of queue state or metrics.
- Counting tokens; callers supply estimates and report real token counts.
- Authentication, authorization, isolation, or sandboxing of submitted tasks.
