package io.github.trysac.java_token_fair_queue;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60)
class TokenFairQueueConcurrencyTest {
  private static final int THREADS = 1000;
  private static final int CLIENTS = 10;
  private static final int SLOTS = 8;
  private static final int SLOTS_PER_CLIENT = 2;

  @Test
  void thousandVirtualThreadsCompleteOnce() throws Exception {
    TokenFairQueue.Builder builder =
        new TokenFairQueue.Builder()
            .globalConcurrency(SLOTS)
            .perClientConcurrency(SLOTS_PER_CLIENT)
            .queueLimit(THREADS);
    AtomicIntegerArray runs = new AtomicIntegerArray(THREADS);
    AtomicIntegerArray active = new AtomicIntegerArray(CLIENTS);
    AtomicInteger activeTotal = new AtomicInteger();
    AtomicInteger overLimit = new AtomicInteger();
    CountDownLatch together = new CountDownLatch(1);
    List<CompletableFuture<TokenResult>> futures = new ArrayList<>();
    try (TokenFairQueue queue = builder.build()) {
      for (int i = 0; i < THREADS; i++) {
        int id = i;
        int client = i % CLIENTS;
        TokenTask task =
            result -> {
              if (active.incrementAndGet(client) > SLOTS_PER_CLIENT
                  || activeTotal.incrementAndGet() > SLOTS) {
                overLimit.incrementAndGet();
              }
              Thread.sleep(1);
              runs.incrementAndGet(id);
              activeTotal.decrementAndGet();
              active.decrementAndGet(client);
            };
        CompletableFuture<TokenResult> done = new CompletableFuture<>();
        futures.add(done);
        Thread.startVirtualThread(
            () -> {
              try {
                together.await();
                done.complete(queue.submit("client " + client, 1 + id % 7, task).get());
              } catch (Exception error) {
                done.completeExceptionally(error);
              }
            });
      }
      together.countDown();
      CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).get(30, TimeUnit.SECONDS);
      assertEquals(0, queue.slotsInUse());
    }
    for (int i = 0; i < THREADS; i++) {
      assertEquals(1, runs.get(i), "runs of task " + i);
    }
    assertTrue(overLimit.get() == 0, "more tasks ran at once than the limits allow");
  }
}
