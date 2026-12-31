# java-token-fair-queue

A weighted fair queue that shares a model between clients by tokens instead of by number of requests, so a client with large requests cannot keep the others waiting.

Each client has a weight and an account. Starting a task adds `estimatedTokens / weight` to the account of its client, and the waiting client with the lowest account goes next. When the task reports how many tokens it really used, the account is corrected by `(realTokens - estimatedTokens) / weight`. A client that was idle comes back at the current level of the queue: being idle saves no credit.

## Installation

The artifact is not published to Maven Central. Install it from a clone (Java 21 and Maven required):

```bash
git clone https://github.com/Trysac/u1604-java-token-fair-queue
cd u1604-java-token-fair-queue
mvn install
```

Then add the dependency to your `pom.xml`:

```xml
<dependency>
  <groupId>io.github.trysac</groupId>
  <artifactId>java-token-fair-queue</artifactId>
  <version>0.1.0</version>
</dependency>
```

## Usage

One slot, two clients. `chat` weighs twice as much as `batch`, and `batch` arrives first with three tasks:

```java
import io.github.trysac.java_token_fair_queue.TokenFairQueue;
import io.github.trysac.java_token_fair_queue.TokenResult;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;

class Example {
  public static void main(String[] args) {
    CountDownLatch allArrived = new CountDownLatch(1);
    List<CompletableFuture<TokenResult>> tasks = new ArrayList<>();
    try (TokenFairQueue queue = new TokenFairQueue.Builder().weight("chat", 2.0).build()) {
      for (String client : List.of("batch", "batch", "batch", "chat", "chat", "chat")) {
        tasks.add(
            queue.submit(
                client,
                300,
                Duration.ofSeconds(30),
                result -> {
                  allArrived.await();
                  System.out.println("serving " + client); // call the model here
                  result.reportRealTokens(300); // what the model says it used
                }));
      }
      allArrived.countDown();
      CompletableFuture.allOf(tasks.toArray(CompletableFuture[]::new)).join();
      queue
          .metrics()
          .forEach(
              (client, metrics) ->
                  System.out.println(client + ": " + metrics.tokensServed() + " tokens"));
    }
  }
}
```

It prints:

```text
serving batch
serving chat
serving chat
serving batch
serving chat
serving batch
batch: 900 tokens
chat: 900 tokens
```

The library also has a runnable example, `Main`, with three clients that always have work. After 60 tasks of 100 tokens each one has the share of its weight:

```bash
mvn package
java -jar target/java-token-fair-queue-0.1.0.jar
```

```text
batch: weight 1, 1000 tokens, share 0.17
chat: weight 3, 3000 tokens, share 0.50
search: weight 2, 2000 tokens, share 0.33
```

## Public API

- `TokenFairQueue.Builder`: `clock(Clock)` (default `Clock.systemUTC()`), `globalConcurrency(int)` (default 1), `perClientConcurrency(int)` (default 1), `queueLimit(int)` (default 100, may be 0), `weight(String, double)` (from 0.000001 to 1000000, default 1.0) and `build()`.
- `TokenFairQueue.submit(String client, long estimatedTokens, TokenTask task)` and `submit(String client, long estimatedTokens, Duration timeout, TokenTask task)`: return a `CompletableFuture<TokenResult>` and never block the caller.
- `TokenTask`: `void run(TokenResult result) throws Exception`. It runs on a virtual thread.
- `TokenResult`: `client()`, `estimatedTokens()`, `reportRealTokens(long)` (zero or more; the last report counts) and `realTokens()`.
- `TokenFairQueue.metrics()`: an unmodifiable map from client name to `ClientMetrics`, sorted by name.
- `ClientMetrics`: `waitMillis()` (time spent waiting to start), `tokensServed()`, `share()` from 0 to 1, and `rejections()`.
- `TokenFairQueue.slotsInUse()`: number of running tasks.
- `TokenFairQueue.close()`: cancels the waiting tasks and interrupts the running ones, without waiting for them.

## How fair it is

While two clients both have waiting work, their accounts (tokens charged divided by weight) differ by at most the largest `tokens / weight` of a single task of either. This holds with one slot, and with more slots when tasks use what they estimated. With several slots and wrong estimates, each running task can add the difference between its estimate and its real use, divided by the weight, until it ends.

## Errors and limits

- A full queue throws `QueueFullException` at once, with `client()` and `limit()`. The limit is for the waiting tasks of all clients together; running tasks do not count, and a task that can start now is never rejected.
- Invalid builder values, a blank client, an estimate below 1 and a timeout that is not positive throw `IllegalArgumentException`. After `close()`, `submit` throws `IllegalStateException`.
- Cancelling a waiting task removes it. Cancelling a running task interrupts it, and its slot is free when the task returns: a task that ignores interruption keeps its slot.
- The timeout covers waiting and running. When it ends, the future completes with a `TimeoutException`. It is measured in real time, not with the injected clock, which only measures the waiting time in the metrics.
- Accounts and metrics are kept for every client name ever submitted. Do not use unbounded names, such as one per request.
- Everything is in memory and in one process.

## How to verify

Run every quality gate (Java 21 and Maven required):

```bash
make ci
```

Or one step at a time:

```bash
mvn test
mvn spotless:check
java scripts/Check.java
```

See [docs/SECURITY.md](docs/SECURITY.md) for the threat model.
