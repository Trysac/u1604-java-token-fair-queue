package io.github.trysac.java_token_fair_queue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/** Holds the only slot of a queue until every task is submitted, and records who runs. */
final class HeldQueue {
  private final TokenFairQueue queue;
  private final CountDownLatch released = new CountDownLatch(1);
  private final List<CompletableFuture<TokenResult>> futures = new ArrayList<>();
  private final List<String> order = Collections.synchronizedList(new ArrayList<>());

  HeldQueue(TokenFairQueue queue) {
    this.queue = queue;
    futures.add(queue.submit("gate", 1, result -> released.await()));
  }

  void submit(int times, String client, long estimated) {
    submit(times, client, estimated, estimated);
  }

  void submit(int times, String client, long estimated, long real) {
    for (int i = 0; i < times; i++) {
      futures.add(
          queue.submit(
              client,
              estimated,
              result -> {
                order.add(client);
                result.reportRealTokens(real);
              }));
    }
  }

  /** Lets the tasks run and returns the clients in the order in which their tasks started. */
  String order() throws Exception {
    released.countDown();
    CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).get(30, TimeUnit.SECONDS);
    return String.join("", order);
  }
}
