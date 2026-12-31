package io.github.trysac.java_token_fair_queue;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;

/** One submitted task and the future its caller holds. */
final class Job extends CompletableFuture<TokenResult> {
  /** Where a job is; it only moves forward. */
  enum State {
    WAITING,
    RUNNING,
    /** Cancelled or expired while running: it keeps its slot until the task returns. */
    ABANDONED,
    ENDED
  }

  final ClientAccount account;
  final TokenTask task;
  final TokenResult result;
  final long submittedMillis;

  // The three fields below are read and written under the lock of the queue.
  State state = State.WAITING;
  Thread thread;
  Future<?> deadline;

  private final TokenFairQueue queue;

  Job(
      TokenFairQueue queue,
      ClientAccount account,
      TokenTask task,
      TokenResult result,
      long submittedMillis) {
    this.queue = queue;
    this.account = account;
    this.task = task;
    this.result = result;
    this.submittedMillis = submittedMillis;
  }

  /** Takes the job out of the queue, or interrupts it when it is running. */
  @Override
  public boolean cancel(boolean mayInterruptIfRunning) {
    if (queue.abandon(this)) {
      completeAsCancelled();
    }
    return isCancelled();
  }

  /** Completes the future as cancelled without asking the queue again. */
  void completeAsCancelled() {
    super.cancel(true);
  }
}
