package io.github.trysac.java_token_fair_queue;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.constraints.Size;

class TokenFairQueuePropertiesTest {
  private static final int GREEDY_TASKS = 200;
  private static final int LIGHT_TASKS = 4;
  private static final double ROUNDING = 1e-6;

  /** The greedy client fills the queue first; the light one arrives while it is being served. */
  @Property(tries = 100)
  void noClientWithPendingWorkStarves(
      @ForAll @IntRange(min = 1, max = 10) int greedyWeight,
      @ForAll @IntRange(min = 1, max = 1000) int greedyTokens,
      @ForAll @IntRange(min = 1, max = 1000) int lightTokens,
      @ForAll @IntRange(min = 1, max = 50) int arrival)
      throws Exception {
    List<String> order = Collections.synchronizedList(new ArrayList<>());
    List<CompletableFuture<TokenResult>> futures = Collections.synchronizedList(new ArrayList<>());
    TokenFairQueue.Builder builder =
        new TokenFairQueue.Builder().weight("greedy", greedyWeight).queueLimit(1000);
    try (TokenFairQueue queue = builder.build()) {
      CountDownLatch released = new CountDownLatch(1);
      TokenTask greedy =
          result -> {
            released.await();
            order.add("greedy");
            if (order.size() == arrival) {
              for (int i = 0; i < LIGHT_TASKS; i++) {
                futures.add(queue.submit("light", lightTokens, light -> order.add("light")));
              }
            }
          };
      CompletableFuture<TokenResult> last = null;
      for (int i = 0; i < GREEDY_TASKS; i++) {
        last = queue.submit("greedy", greedyTokens, greedy);
      }
      released.countDown();
      last.get(30, TimeUnit.SECONDS);
      awaitAll(futures);
    }

    int served = 0;
    for (int i = arrival; i < order.size(); i++) {
      if (order.get(i).equals("light")) {
        int greedyBefore = i - arrival - served;
        double allowed = Math.floor((double) served * lightTokens * greedyWeight / greedyTokens);
        assertTrue(greedyBefore <= allowed + 1, "light task " + served + " waited too long");
        served++;
      }
    }
    assertEquals(LIGHT_TASKS, served);
  }

  @Property(tries = 100)
  void shareStaysWithinDocumentedMargin(
      @ForAll @Size(3) List<@IntRange(min = 1, max = 20) Integer> weights,
      @ForAll @Size(30) List<@IntRange(min = 1, max = 500) Integer> estimates,
      @ForAll @Size(30) List<@IntRange(min = 0, max = 500) Integer> realTokens)
      throws Exception {
    int clients = weights.size();
    int tasksPerClient = estimates.size() / clients;
    List<int[]> served = Collections.synchronizedList(new ArrayList<>());
    double[] largest = new double[clients];
    TokenFairQueue.Builder builder = new TokenFairQueue.Builder();
    for (int client = 0; client < clients; client++) {
      builder.weight("client " + client, weights.get(client));
    }
    try (TokenFairQueue queue = builder.build()) {
      CountDownLatch released = new CountDownLatch(1);
      List<CompletableFuture<TokenResult>> futures = new ArrayList<>();
      futures.add(queue.submit("gate", 1, result -> released.await()));
      for (int i = 0; i < estimates.size(); i++) {
        int client = i % clients;
        int real = realTokens.get(i);
        largest[client] = Math.max(largest[client], (double) real / weights.get(client));
        futures.add(
            queue.submit(
                "client " + client,
                estimates.get(i),
                result -> {
                  served.add(new int[] {client, real});
                  result.reportRealTokens(real);
                }));
      }
      released.countDown();
      awaitAll(futures);
    }

    double[] received = new double[clients];
    int[] waiting = new int[clients];
    Arrays.fill(waiting, tasksPerClient);
    for (int[] task : served) {
      assertWithinMargin(received, waiting, largest);
      received[task[0]] += (double) task[1] / weights.get(task[0]);
      waiting[task[0]]--;
    }
  }

  private static void assertWithinMargin(double[] received, int[] waiting, double[] largest) {
    for (int one = 0; one < received.length; one++) {
      for (int other = 0; other < one; other++) {
        if (waiting[one] > 0 && waiting[other] > 0) {
          double margin = Math.max(largest[one], largest[other]);
          double difference = Math.abs(received[one] - received[other]);
          assertTrue(difference <= margin + ROUNDING, difference + " is over the margin " + margin);
        }
      }
    }
  }

  private static void awaitAll(List<CompletableFuture<TokenResult>> futures) throws Exception {
    CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).get(30, TimeUnit.SECONDS);
  }
}
