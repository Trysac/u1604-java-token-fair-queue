# Testing

Run the tests with `mvn test` (Java 21 and Maven required). They use no network service, GPU or real model.

Test files under `src/test/java/io/github/trysac/java_token_fair_queue/`:

- `TokenFairQueueTest.java`: sharing by tokens and by weight, correction with the real tokens, idle clients, limits, cancellation, metrics, errors, `close()` and argument checks. The scheduling tests compare the exact order in which tasks run.
- `TokenFairQueueConcurrencyTest.java`: `thousandVirtualThreadsCompleteOnce`.
- `TokenFairQueuePropertiesTest.java`: jqwik properties `noClientWithPendingWorkStarves` and `shareStaysWithinDocumentedMargin`, 100 tries each.
- `MainTest.java`: `examplePrintsShares` checks the exact output of the example.
- `ReadmeTest.java`: runs the program of the README and compares its output, and the output of the example, with the ones shown there.
- `HeldQueue.java`: holds the only slot while a test submits its tasks, so the order does not depend on timing.
- `MutableClock.java`: a clock that moves only when a test says so.
