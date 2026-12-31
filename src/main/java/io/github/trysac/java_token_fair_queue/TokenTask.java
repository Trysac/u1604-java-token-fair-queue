package io.github.trysac.java_token_fair_queue;

/** A task to be executed by the fair queue. */
@FunctionalInterface
public interface TokenTask {
  /**
   * Runs the task.
   *
   * @param result the result object; call {@link TokenResult#reportRealTokens(long)} to report
   *     actual token usage.
   * @throws Exception if the task fails
   */
  void run(TokenResult result) throws Exception;
}
