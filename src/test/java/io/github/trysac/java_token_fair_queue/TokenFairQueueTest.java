package io.github.trysac.java_token_fair_queue;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

@Timeout(60)
class TokenFairQueueTest {
  private static final TokenTask NOTHING = result -> {};
  private static final TokenTask UNTIL_INTERRUPTED = result -> new CountDownLatch(1).await();

  @Test
  void sharesCapacityByEstimatedTokens() throws Exception {
    try (TokenFairQueue queue = new TokenFairQueue.Builder().build()) {
      HeldQueue held = new HeldQueue(queue);
      held.submit(3, "B", 100);
      held.submit(30, "s", 10);
      String round = "B" + "s".repeat(10);
      assertEquals(round.repeat(3), held.order());
    }
  }

  @Test
  void sharesCapacityByWeight() throws Exception {
    try (TokenFairQueue queue = new TokenFairQueue.Builder().weight("h", 3).build()) {
      HeldQueue held = new HeldQueue(queue);
      held.submit(6, "h", 300);
      held.submit(6, "l", 300);
      assertEquals("hlhhhlhh", held.order().substring(0, 8));
    }
  }

  @Test
  void realTokensCorrectTheAccount() throws Exception {
    try (TokenFairQueue queue = new TokenFairQueue.Builder().build()) {
      HeldQueue held = new HeldQueue(queue);
      held.submit(2, "a", 10, 40);
      held.submit(6, "b", 10);
      assertEquals("abbbbabb", held.order());
      assertEquals(80, queue.metrics().get("a").tokensServed());
    }
  }

  @Test
  void unusedEstimateIsGivenBack() throws Exception {
    try (TokenFairQueue queue = new TokenFairQueue.Builder().build()) {
      HeldQueue held = new HeldQueue(queue);
      held.submit(3, "a", 10, 0);
      held.submit(2, "b", 10);
      assertEquals("aaabb", held.order());
      assertEquals(0, queue.metrics().get("a").tokensServed());
    }
  }

  @Test
  void idleClientSavesNoCredit() throws Exception {
    try (TokenFairQueue queue = new TokenFairQueue.Builder().build()) {
      queue.submit("A", 100, NOTHING).get();
      for (int i = 0; i < 10; i++) {
        queue.submit("B", 100, NOTHING).get();
      }
      HeldQueue held = new HeldQueue(queue);
      held.submit(5, "A", 100);
      held.submit(5, "B", 100);
      assertEquals("AABABABABB", held.order());
    }
  }

  @Test
  void limitsHoldAndFullQueueRejectsAtOnce() {
    TokenFairQueue.Builder builder =
        new TokenFairQueue.Builder().globalConcurrency(2).perClientConcurrency(1).queueLimit(1);
    try (TokenFairQueue queue = builder.build()) {
      assertFalse(queue.submit("a", 1, UNTIL_INTERRUPTED).isDone());
      assertFalse(queue.submit("a", 1, UNTIL_INTERRUPTED).isDone());
      assertEquals(1, queue.slotsInUse(), "the second task of the client waits");
      assertFalse(queue.submit("b", 1, UNTIL_INTERRUPTED).isDone());
      assertEquals(2, queue.slotsInUse(), "a task that starts at once needs no room to wait");

      QueueFullException error =
          assertThrows(QueueFullException.class, () -> queue.submit("c", 1, NOTHING));
      assertEquals("c", error.client());
      assertEquals(1, error.limit());
      assertEquals(1, queue.metrics().get("c").rejections());
    }
  }

  @Test
  void cancelledTasksLeaveNoOccupiedSlot() throws Exception {
    try (TokenFairQueue queue = new TokenFairQueue.Builder().build()) {
      CountDownLatch started = new CountDownLatch(1);
      AtomicInteger ranWhileWaiting = new AtomicInteger();
      CompletableFuture<TokenResult> running =
          queue.submit(
              "a",
              1,
              result -> {
                started.countDown();
                new CountDownLatch(1).await();
              });
      started.await();
      TokenTask counting = result -> ranWhileWaiting.incrementAndGet();
      CompletableFuture<TokenResult> cancelled = queue.submit("a", 1, counting);
      CompletableFuture<TokenResult> expired =
          queue.submit("a", 1, Duration.ofMillis(20), counting);

      assertTrue(cancelled.cancel(true));
      assertExpired(expired);
      assertEquals(1, queue.slotsInUse());
      assertTrue(running.cancel(true));
      assertThrows(CancellationException.class, running::join);
      assertExpired(queue.submit("a", 1, Duration.ofMillis(20), UNTIL_INTERRUPTED));

      queue.submit("b", 1, NOTHING).get();
      assertEquals(0, queue.slotsInUse());
      assertEquals(0, ranWhileWaiting.get());
    }
  }

  @Test
  void cancelledTaskKeepsItsSlotUntilItReturns() throws Exception {
    try (TokenFairQueue queue = new TokenFairQueue.Builder().build()) {
      CountDownLatch started = new CountDownLatch(1);
      CountDownLatch interrupted = new CountDownLatch(1);
      CountDownLatch released = new CountDownLatch(1);
      CompletableFuture<TokenResult> stubborn =
          queue.submit(
              "a",
              1,
              result -> {
                started.countDown();
                assertThrows(InterruptedException.class, () -> new CountDownLatch(1).await());
                interrupted.countDown();
                released.await();
              });
      started.await();
      stubborn.cancel(true);
      interrupted.await();
      CompletableFuture<TokenResult> next = queue.submit("a", 1, NOTHING);
      assertEquals(1, queue.slotsInUse());
      assertFalse(next.isDone());
      released.countDown();
      next.get();
      assertEquals(0, queue.slotsInUse());
    }
  }

  @Test
  void taskCancelledBeforeItRunsIsNotCharged() throws Exception {
    try (TokenFairQueue queue = new TokenFairQueue.Builder().build()) {
      AtomicInteger ran = new AtomicInteger();
      for (int i = 0; i < 500; i++) {
        queue.submit("a", 10, result -> ran.incrementAndGet()).cancel(true);
      }
      queue.submit("b", 1, NOTHING).get();
      assertEquals(10L * ran.get(), queue.metrics().get("a").tokensServed());
      assertEquals(0, queue.slotsInUse());
    }
  }

  @Test
  void metricsReportEachClient() throws Exception {
    MutableClock clock = new MutableClock();
    try (TokenFairQueue queue = new TokenFairQueue.Builder().clock(clock).queueLimit(1).build()) {
      CountDownLatch released = new CountDownLatch(1);
      assertFalse(queue.submit("first", 100, result -> released.await()).isDone());
      CompletableFuture<TokenResult> second =
          queue.submit("second", 300, result -> clock.advance(25));
      assertThrows(QueueFullException.class, () -> queue.submit("second", 1, NOTHING));
      assertEquals(new ClientMetrics(0, 0, 0, 1), queue.metrics().get("second"));
      clock.advance(50);
      released.countDown();
      second.get();

      Map<String, ClientMetrics> expected =
          Map.of(
              "first", new ClientMetrics(0, 100, 0.25, 0),
              "second", new ClientMetrics(50, 300, 0.75, 1));
      Map<String, ClientMetrics> metrics = queue.metrics();
      assertEquals(expected, metrics);
      assertEquals(List.of("first", "second"), List.copyOf(metrics.keySet()));
      assertThrows(UnsupportedOperationException.class, metrics::clear);
    }
  }

  @Test
  void clockThatGoesBackCountsNoWait() throws Exception {
    MutableClock clock = new MutableClock();
    try (TokenFairQueue queue = new TokenFairQueue.Builder().clock(clock).build()) {
      HeldQueue held = new HeldQueue(queue);
      held.submit(1, "a", 1);
      clock.advance(-1000);
      held.order();
      assertEquals(0, queue.metrics().get("a").waitMillis());
    }
  }

  @Test
  void failedTaskPassesItsErrorAndFreesTheSlot() throws Exception {
    try (TokenFairQueue queue = new TokenFairQueue.Builder().build()) {
      IllegalStateException error = new IllegalStateException("the model failed");
      CompletableFuture<TokenResult> failed =
          queue.submit(
              "a",
              10,
              result -> {
                result.reportRealTokens(4);
                throw error;
              });
      assertEquals(error, assertThrows(ExecutionException.class, failed::get).getCause());
      assertEquals(4, queue.metrics().get("a").tokensServed());
      assertEquals(0, queue.slotsInUse());
    }
  }

  @Test
  void resultCarriesTheAccountOfTheTask() throws Exception {
    try (TokenFairQueue queue = new TokenFairQueue.Builder().build()) {
      TokenResult reported = queue.submit("a", 10, result -> result.reportRealTokens(7)).get();
      assertEquals("a", reported.client());
      assertEquals(10, reported.estimatedTokens());
      assertEquals(OptionalLong.of(7), reported.realTokens());
      assertEquals(OptionalLong.empty(), queue.submit("a", 10, NOTHING).get().realTokens());
      assertThrows(IllegalArgumentException.class, () -> reported.reportRealTokens(-1));
    }
  }

  @Test
  void closeEndsEveryTaskAndRejectsNewOnes() {
    TokenFairQueue queue = new TokenFairQueue.Builder().build();
    CompletableFuture<TokenResult> running = queue.submit("a", 1, UNTIL_INTERRUPTED);
    CompletableFuture<TokenResult> waiting = queue.submit("a", 1, NOTHING);
    queue.close();
    queue.close();
    assertTrue(running.isCancelled());
    assertTrue(waiting.isCancelled());
    assertThrows(IllegalStateException.class, () -> queue.submit("a", 1, NOTHING));
  }

  @Test
  void longestTimeoutIsAccepted() throws Exception {
    try (TokenFairQueue queue = new TokenFairQueue.Builder().build()) {
      queue.submit("a", 1, Duration.ofSeconds(Long.MAX_VALUE), NOTHING).get();
      assertEquals(0, queue.slotsInUse());
    }
  }

  @Test
  void submitRejectsInvalidArguments() {
    try (TokenFairQueue queue = new TokenFairQueue.Builder().build()) {
      assertThrows(IllegalArgumentException.class, () -> queue.submit(" ", 1, NOTHING));
      assertThrows(IllegalArgumentException.class, () -> queue.submit("a", 0, NOTHING));
      assertThrows(
          IllegalArgumentException.class, () -> queue.submit("a", 1, Duration.ZERO, NOTHING));
      assertThrows(
          IllegalArgumentException.class,
          () -> queue.submit("a", 1, Duration.ofMillis(-1), NOTHING));
      assertThrows(NullPointerException.class, () -> queue.submit("a", 1, null));
      assertTrue(queue.metrics().isEmpty());
    }
  }

  @ParameterizedTest
  @ValueSource(doubles = {0, -1, 1e-7, 1e7, Double.NaN, Double.POSITIVE_INFINITY})
  void builderRejectsWeightsOutOfRange(double weight) {
    TokenFairQueue.Builder builder = new TokenFairQueue.Builder();
    assertThrows(IllegalArgumentException.class, () -> builder.weight("a", weight));
  }

  @Test
  void builderRejectsInvalidLimits() {
    TokenFairQueue.Builder builder = new TokenFairQueue.Builder();
    assertThrows(IllegalArgumentException.class, () -> builder.globalConcurrency(0));
    assertThrows(IllegalArgumentException.class, () -> builder.perClientConcurrency(0));
    assertThrows(IllegalArgumentException.class, () -> builder.queueLimit(-1));
    assertThrows(IllegalArgumentException.class, () -> builder.weight("", 1));
  }

  @Test
  void clientMetricsRejectImpossibleValues() {
    assertThrows(IllegalArgumentException.class, () -> new ClientMetrics(-1, 0, 0, 0));
    assertThrows(IllegalArgumentException.class, () -> new ClientMetrics(0, -1, 0, 0));
    assertThrows(IllegalArgumentException.class, () -> new ClientMetrics(0, 0, Double.NaN, 0));
    assertThrows(IllegalArgumentException.class, () -> new ClientMetrics(0, 0, 1.1, 0));
    assertThrows(IllegalArgumentException.class, () -> new ClientMetrics(0, 0, 0, -1));
  }

  private static void assertExpired(CompletableFuture<TokenResult> future) {
    ExecutionException error =
        assertThrows(ExecutionException.class, () -> future.get(30, TimeUnit.SECONDS));
    assertInstanceOf(TimeoutException.class, error.getCause());
  }
}
