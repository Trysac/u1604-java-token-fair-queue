package io.github.trysac.java_token_fair_queue;

import java.io.PrintStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/** Example: three clients with different weights compete for one slot. */
public final class Main {
  private static final Map<String, Integer> WEIGHTS =
      new TreeMap<>(Map.of("batch", 1, "chat", 3, "search", 2));
  private static final int TASKS_PER_CLIENT = 60;
  private static final int MEASURED_TASKS = 60;
  private static final long TOKENS = 100;

  private Main() {}

  /**
   * Prints the share of tokens each client received while the three had waiting tasks.
   *
   * @param args not used
   */
  public static void main(String[] args) {
    run(System.out);
  }

  static void run(PrintStream out) {
    TokenFairQueue.Builder builder =
        new TokenFairQueue.Builder().queueLimit(WEIGHTS.size() * TASKS_PER_CLIENT);
    WEIGHTS.forEach(builder::weight);
    try (TokenFairQueue queue = builder.build()) {
      print(measure(queue), out);
    }
  }

  /** The first task holds the slot until every task is in the queue. */
  private static Map<String, ClientMetrics> measure(TokenFairQueue queue) {
    CountDownLatch allQueued = new CountDownLatch(1);
    AtomicInteger started = new AtomicInteger();
    AtomicReference<Map<String, ClientMetrics>> measured = new AtomicReference<>();
    TokenTask task =
        result -> {
          allQueued.await();
          if (started.getAndIncrement() == MEASURED_TASKS) {
            measured.set(queue.metrics());
          }
        };
    List<CompletableFuture<TokenResult>> futures = new ArrayList<>();
    for (int i = 0; i < TASKS_PER_CLIENT; i++) {
      for (String client : WEIGHTS.keySet()) {
        futures.add(queue.submit(client, TOKENS, task));
      }
    }
    allQueued.countDown();
    futures.forEach(CompletableFuture::join);
    return measured.get();
  }

  private static void print(Map<String, ClientMetrics> metrics, PrintStream out) {
    metrics.forEach(
        (client, values) ->
            out.printf(
                Locale.ROOT,
                "%s: weight %d, %d tokens, share %.2f%n",
                client,
                WEIGHTS.get(client),
                values.tokensServed(),
                values.share()));
  }
}
