# Architecture

## Overview

`TokenFairQueue` shares a limited number of slots between clients by tokens, with start-time fair queueing over virtual time. One `ReentrantLock` guards all the mutable state. Tasks run on virtual threads.

## Files

| File | Content |
|---|---|
| `TokenFairQueue` | Public API, the builder, and the scheduling under the lock. |
| `ClientAccount` | What the queue knows about one client: weight, virtual time, waiting tasks and counters. |
| `Job` | One submitted task: its future, its deadline and the thread that runs it. |
| `TokenResult` | What a task receives, and where it reports the real tokens. |
| `ClientMetrics`, `TokenTask`, `QueueFullException` | Small public types. |
| `Main` | The runnable example. |

## Scheduling

- **Virtual time**: the tokens charged to a client divided by its weight. Starting a task charges the estimate; when it ends, the account is corrected with the reported tokens, or stays as it is when the task reported nothing.
- **Dispatch**: `dispatch()` runs after every event that can free a slot or add work. While a global slot is free, it takes the client with waiting tasks, fewer running tasks than `perClientConcurrency` and the lowest virtual time; ties go to the first name.
- **Queue clock**: the highest virtual time at which a task has started. It never goes back. A client without waiting or running tasks starts again at the higher of its own virtual time and the queue clock, so idle time earns no credit.
- **Refund**: a task cancelled after it was given a slot but before its code ran is charged nothing.

## Limits, cancellation and deadlines

- `queueLimit` counts the waiting tasks of all clients. A submission is rejected with `QueueFullException` only when it cannot start now and the queue is full.
- A cancelled waiting task leaves the queue. A cancelled running task is interrupted, and its slot stays in use until the task returns.
- A deadline covers waiting and running. It completes the future with `TimeoutException` and then acts like a cancellation. Deadlines use the real time of a daemon scheduler, not the injected `Clock`.
- `close()` cancels the waiting tasks, interrupts the running ones, stops the scheduler and does not wait. Later submissions throw `IllegalStateException`.

## Thread safety

Futures are always completed outside the lock, because they run code of the caller, which may use the queue again.

## Metrics

`metrics()` returns a map sorted by client name. `waitMillis` is the time from submission until the task started, or until it left the queue. `tokensServed` counts finished tasks: the reported tokens, or the estimate. `share` is the part of all the tokens served, and zero before any is served. The injected `Clock` is only used for `waitMillis`; if it goes back, the wait counts as zero.
