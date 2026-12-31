package io.github.trysac.java_token_fair_queue;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Shares a limited number of slots between clients by weight, measured in tokens.
 *
 * <p>Each client has a virtual time: the tokens charged to it divided by its weight. A free slot
 * goes to the client with waiting tasks that has the lowest virtual time. A task is charged its
 * estimate when it starts, and the difference with the real tokens when it ends.
 *
 * <p>Margin: while two clients have waiting tasks and neither is held back by the limit per client,
 * their virtual times differ by at most the largest {@code tokens / weight} of a single task of
 * either one. This holds with one slot, and with more slots when tasks use what they estimated;
 * otherwise each running task can add the difference between its estimate and its real tokens,
 * divided by the weight, until it ends.
 *
 * <p>Every method can be called from any thread, and none of them waits for a task.
 */
public final class TokenFairQueue implements AutoCloseable {
  private static final long LONGEST_TIMEOUT_NANOS = Long.MAX_VALUE / 2;

  private final ReentrantLock lock = new ReentrantLock();
  private final Clock clock;
  private final int globalConcurrency;
  private final int perClientConcurrency;
  private final int queueLimit;
  private final Map<String, Double> weights;
  private final ScheduledThreadPoolExecutor deadlines;

  // Everything below is read and written under the lock.
  private final TreeMap<String, ClientAccount> accounts = new TreeMap<>();
  private final Set<Job> running = new HashSet<>();
  private int waitingCount;
  private double queueClock;
  private boolean closed;

  private TokenFairQueue(Builder builder) {
    clock = builder.clock;
    globalConcurrency = builder.globalConcurrency;
    perClientConcurrency = builder.perClientConcurrency;
    queueLimit = builder.queueLimit;
    weights = Map.copyOf(builder.weights);
    deadlines =
        new ScheduledThreadPoolExecutor(
            1, Thread.ofPlatform().daemon().name("token-fair-queue-deadlines").factory());
    deadlines.setRemoveOnCancelPolicy(true);
  }

  /**
   * Submits a task without a deadline.
   *
   * @param client the client that pays for the task
   * @param estimatedTokens the tokens the task is expected to use, more than zero
   * @param task the task, which runs on its own virtual thread
   * @return a future that completes when the task ends; cancelling it takes the task out of the
   *     queue, or interrupts it when it is running
   * @throws QueueFullException if the task cannot start now and the queue is full
   * @throws IllegalStateException if the queue is closed
   */
  public CompletableFuture<TokenResult> submit(
      String client, long estimatedTokens, TokenTask task) {
    return enqueue(client, estimatedTokens, 0, task);
  }

  /**
   * Submits a task that must end within a time, counted from now and including the wait.
   *
   * <p>The deadline is measured in real time and does not use the clock of the builder. When it
   * passes, the future completes with a {@link TimeoutException}.
   *
   * @param client the client that pays for the task
   * @param estimatedTokens the tokens the task is expected to use, more than zero
   * @param timeout the time the task has to end, more than zero
   * @param task the task, which runs on its own virtual thread
   * @return a future as in {@link #submit(String, long, TokenTask)}
   * @throws QueueFullException if the task cannot start now and the queue is full
   * @throws IllegalStateException if the queue is closed
   */
  public CompletableFuture<TokenResult> submit(
      String client, long estimatedTokens, Duration timeout, TokenTask task) {
    if (timeout.isNegative() || timeout.isZero()) {
      throw new IllegalArgumentException("timeout must be more than zero: " + timeout);
    }
    boolean fits = timeout.compareTo(Duration.ofNanos(LONGEST_TIMEOUT_NANOS)) < 0;
    return enqueue(client, estimatedTokens, fits ? timeout.toNanos() : LONGEST_TIMEOUT_NANOS, task);
  }

  /**
   * Returns the number of tasks that hold a slot. A task that was cancelled or expired while
   * running holds its slot until it returns.
   *
   * @return the slots in use
   */
  public int slotsInUse() {
    lock.lock();
    try {
      return running.size();
    } finally {
      lock.unlock();
    }
  }

  /**
   * Returns the metrics of every client that has submitted a task.
   *
   * @return an unmodifiable copy, ordered by client name
   */
  public Map<String, ClientMetrics> metrics() {
    lock.lock();
    try {
      double total = 0;
      for (ClientAccount account : accounts.values()) {
        total += account.tokensServed();
      }
      Map<String, ClientMetrics> metrics = new TreeMap<>();
      for (Map.Entry<String, ClientAccount> entry : accounts.entrySet()) {
        metrics.put(entry.getKey(), entry.getValue().metrics(total));
      }
      return Collections.unmodifiableMap(metrics);
    } finally {
      lock.unlock();
    }
  }

  /**
   * Cancels the waiting tasks, interrupts the running ones and rejects new ones. It does not wait
   * for the running tasks to return. Closing twice has no effect.
   */
  @Override
  public void close() {
    List<Job> cancelled = new ArrayList<>();
    lock.lock();
    try {
      if (closed) {
        return;
      }
      closed = true;
      for (ClientAccount account : accounts.values()) {
        cancelled.addAll(account.waiting);
      }
      cancelled.addAll(running);
      cancelled.removeIf(job -> !abandon(job));
      deadlines.shutdownNow();
    } finally {
      lock.unlock();
    }
    cancelled.forEach(Job::completeAsCancelled);
  }

  /**
   * Ends a waiting job, or interrupts a running one.
   *
   * @return whether the caller must complete the future; false when the job had already ended
   */
  boolean abandon(Job job) {
    lock.lock();
    try {
      switch (job.state) {
        case WAITING -> {
          job.account.waiting.remove(job);
          endWait(job);
          end(job);
          return true;
        }
        case RUNNING -> {
          job.state = Job.State.ABANDONED;
          job.thread.interrupt();
          return true;
        }
        default -> {
          return false;
        }
      }
    } finally {
      lock.unlock();
    }
  }

  private Job enqueue(String client, long estimatedTokens, long timeoutNanos, TokenTask task) {
    requireClient(client);
    Objects.requireNonNull(task, "task");
    if (estimatedTokens <= 0) {
      throw new IllegalArgumentException(
          "estimatedTokens must be more than zero: " + estimatedTokens);
    }
    lock.lock();
    try {
      if (closed) {
        throw new IllegalStateException("the queue is closed");
      }
      ClientAccount account =
          accounts.computeIfAbsent(
              client, name -> new ClientAccount(weights.getOrDefault(name, 1.0)));
      if (waitingCount >= queueLimit && !canStartNow(account)) {
        account.addRejection();
        throw new QueueFullException(client, queueLimit);
      }
      TokenResult result = new TokenResult(client, estimatedTokens);
      Job job = new Job(this, account, task, result, clock.millis());
      if (timeoutNanos > 0) {
        job.deadline = deadlines.schedule(() -> expire(job), timeoutNanos, TimeUnit.NANOSECONDS);
      }
      if (account.isIdle()) {
        account.restartAt(queueClock);
      }
      account.waiting.add(job);
      waitingCount++;
      dispatch();
      return job;
    } finally {
      lock.unlock();
    }
  }

  private boolean canStartNow(ClientAccount account) {
    return running.size() < globalConcurrency
        && account.running < perClientConcurrency
        && account.waiting.isEmpty();
  }

  /** Fills the free slots. */
  private void dispatch() {
    while (!closed && running.size() < globalConcurrency) {
      ClientAccount next = nextAccount();
      if (next == null) {
        return;
      }
      start(next.waiting.remove());
    }
  }

  /** The map is ordered by name, so the first of two equal virtual times is the lowest name. */
  private ClientAccount nextAccount() {
    ClientAccount next = null;
    for (ClientAccount account : accounts.values()) {
      if (!account.waiting.isEmpty()
          && account.running < perClientConcurrency
          && (next == null || account.virtualTime() < next.virtualTime())) {
        next = account;
      }
    }
    return next;
  }

  private void start(Job job) {
    endWait(job);
    queueClock = Math.max(queueClock, job.account.virtualTime());
    job.account.charge((double) job.result.estimatedTokens());
    job.account.running++;
    running.add(job);
    job.state = Job.State.RUNNING;
    job.thread = Thread.ofVirtual().unstarted(() -> run(job));
    job.thread.start();
  }

  private void run(Job job) {
    if (isAbandoned(job)) {
      job.result.reportRealTokens(0);
      finish(job);
      return;
    }
    Throwable error = null;
    try {
      job.task.run(job.result);
    } catch (Throwable thrown) {
      error = thrown;
    }
    if (!finish(job)) {
      return;
    }
    if (error == null) {
      job.complete(job.result);
    } else {
      job.completeExceptionally(error);
    }
  }

  private boolean isAbandoned(Job job) {
    lock.lock();
    try {
      return job.state == Job.State.ABANDONED;
    } finally {
      lock.unlock();
    }
  }

  /**
   * Corrects the account, frees the slot and starts the next tasks.
   *
   * @return whether the outcome of the task decides the future; false when it was abandoned
   */
  private boolean finish(Job job) {
    lock.lock();
    try {
      boolean decides = job.state == Job.State.RUNNING;
      long estimated = job.result.estimatedTokens();
      long used = job.result.realTokens().orElse(estimated);
      job.account.charge((double) used - estimated);
      job.account.addServed(used);
      job.account.running--;
      running.remove(job);
      end(job);
      dispatch();
      return decides;
    } finally {
      lock.unlock();
    }
  }

  /** Dependent actions run on a thread of their own, so that a slow one delays no deadline. */
  private void expire(Job job) {
    if (abandon(job)) {
      TimeoutException error =
          new TimeoutException("the task of client " + job.result.client() + " expired");
      Thread.startVirtualThread(() -> job.completeExceptionally(error));
    }
  }

  private void endWait(Job job) {
    waitingCount--;
    job.account.addWait(clock.millis() - job.submittedMillis);
  }

  private static void end(Job job) {
    job.state = Job.State.ENDED;
    if (job.deadline != null) {
      job.deadline.cancel(false);
    }
  }

  private static void requireClient(String client) {
    if (client.isBlank()) {
      throw new IllegalArgumentException("client must not be blank");
    }
  }

  /** Sets the limits and the weights of a queue. */
  public static final class Builder {
    private static final double LOWEST_WEIGHT = 1e-6;
    private static final double HIGHEST_WEIGHT = 1e6;

    private final Map<String, Double> weights = new HashMap<>();
    private Clock clock = Clock.systemUTC();
    private int globalConcurrency = 1;
    private int perClientConcurrency = 1;
    private int queueLimit = 100;

    /** Creates a builder: one slot, one task per client and 100 waiting tasks. */
    public Builder() {}

    /**
     * Sets the clock that measures the waiting time of the metrics.
     *
     * @param value the clock
     * @return this builder
     */
    public Builder clock(Clock value) {
      clock = Objects.requireNonNull(value, "clock");
      return this;
    }

    /**
     * Sets how many tasks run at once.
     *
     * @param value the slots, more than zero
     * @return this builder
     */
    public Builder globalConcurrency(int value) {
      globalConcurrency = requireAtLeast(1, value, "globalConcurrency");
      return this;
    }

    /**
     * Sets how many tasks of one client run at once.
     *
     * @param value the slots one client can hold, more than zero
     * @return this builder
     */
    public Builder perClientConcurrency(int value) {
      perClientConcurrency = requireAtLeast(1, value, "perClientConcurrency");
      return this;
    }

    /**
     * Sets how many tasks can wait, counting every client together.
     *
     * @param value the waiting tasks; zero accepts only tasks that start at once
     * @return this builder
     */
    public Builder queueLimit(int value) {
      queueLimit = requireAtLeast(0, value, "queueLimit");
      return this;
    }

    /**
     * Sets the weight of a client. A client without one has weight 1.
     *
     * @param client the client name
     * @param value the weight, from 0.000001 to 1000000
     * @return this builder
     */
    public Builder weight(String client, double value) {
      requireClient(client);
      if (!(value >= LOWEST_WEIGHT && value <= HIGHEST_WEIGHT)) {
        throw new IllegalArgumentException("weight must be from 0.000001 to 1000000: " + value);
      }
      weights.put(client, value);
      return this;
    }

    /**
     * Creates the queue.
     *
     * @return a queue with the current values of this builder
     */
    public TokenFairQueue build() {
      return new TokenFairQueue(this);
    }

    private static int requireAtLeast(int lowest, int value, String name) {
      if (value < lowest) {
        throw new IllegalArgumentException(name + " must be at least " + lowest + ": " + value);
      }
      return value;
    }
  }
}
