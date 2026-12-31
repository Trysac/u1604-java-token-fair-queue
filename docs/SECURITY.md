# Security

To report a vulnerability, follow the [security policy](../SECURITY.md).

This library schedules tasks supplied by the caller. It does not authenticate clients, handle secrets, open connections or read files, and it has no runtime dependencies.

## Defended

- `queueLimit` bounds the waiting tasks of all clients; more are rejected at once.
- `globalConcurrency` and `perClientConcurrency` bound the running tasks. A cancelled or expired task that ignores interruption still counts as running, so these limits hold.
- One lock guards the state, and code of the caller never runs while it is held.
- Weights, estimates, timeouts and limits are validated before anything is queued.

## Not defended

- Tasks run with the privileges of the caller, without a sandbox or isolation between clients.
- Client names are trusted: whoever chooses the name chooses the account. Every name is kept in memory, so names must not come unbounded from outside.
- Estimates and reported tokens are trusted. A client that reports fewer tokens than it used gets more than its share.
- Interruption is cooperative. When a timeout ends, the future completes at once, but a task that ignores interruption keeps its slot until it returns.
- `close()` does not wait for the running tasks.
- A wrong injected `Clock` gives wrong waiting times in the metrics; it does not change the order or the deadlines.
