# 0002. Use a virtual-time weighted fair queue

Status: accepted
Date: 2026-12-30

## Context

Several clients share one model. In a first-come first-served queue, or one that counts requests, a client with many or large requests delays everyone else. The cost of a request is known only when it ends.

## Decision

Give each client a virtual time: the tokens charged divided by its weight. The waiting client with the lowest one goes next. The estimate is charged when a task starts and corrected when it ends. The queue keeps a clock with the highest virtual time at which a task has started, and an idle client comes back at no less than that clock. The clock takes the maximum instead of the last value, because a correction can lower an account below work already started.

## Consequences

- While two clients have waiting work, their virtual times differ by at most the largest `tokens / weight` of one task. With several slots and wrong estimates, each running task can add its estimation error until it ends.
- No client with waiting work is passed over forever, because each task served moves the others closer to being the lowest.
- Choosing the next client is linear in the number of clients, which are never forgotten.
