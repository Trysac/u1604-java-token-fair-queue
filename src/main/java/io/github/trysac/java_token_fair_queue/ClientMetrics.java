package io.github.trysac.java_token_fair_queue;

/**
 * Immutable metrics for a client.
 *
 * @param waitMillis total time the tasks waited before they started, or before they were cancelled
 *     or expired while waiting, in milliseconds
 * @param tokensServed tokens used by the finished tasks: the reported ones, or the estimate of the
 *     tasks that reported nothing
 * @param share fraction from 0 to 1 of the tokens served to every client; zero before any is served
 * @param rejections number of submissions rejected because the queue was full
 */
public record ClientMetrics(long waitMillis, long tokensServed, double share, long rejections) {
  /** Checks the values; the queue never creates invalid ones. */
  public ClientMetrics {
    if (!(share >= 0.0 && share <= 1.0)) {
      throw new IllegalArgumentException("share must be between 0 and 1");
    }
    if (waitMillis < 0) {
      throw new IllegalArgumentException("waitMillis must be non-negative");
    }
    if (tokensServed < 0) {
      throw new IllegalArgumentException("tokensServed must be non-negative");
    }
    if (rejections < 0) {
      throw new IllegalArgumentException("rejections must be non-negative");
    }
  }
}
