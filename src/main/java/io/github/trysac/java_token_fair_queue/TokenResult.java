package io.github.trysac.java_token_fair_queue;

import java.util.OptionalLong;

/** The account of one task: what it was expected to use and what it reports that it used. */
public final class TokenResult {
  private static final long NOT_REPORTED = -1;

  private final String client;
  private final long estimatedTokens;
  private volatile long realTokens = NOT_REPORTED;

  TokenResult(String client, long estimatedTokens) {
    this.client = client;
    this.estimatedTokens = estimatedTokens;
  }

  /**
   * Reports the tokens the task really used. The queue reads the last reported value when the task
   * ends, also when it ends with an error, and corrects the account of the client.
   *
   * @param tokens the tokens used; zero when the task used none
   * @throws IllegalArgumentException if {@code tokens} is negative
   */
  public void reportRealTokens(long tokens) {
    if (tokens < 0) {
      throw new IllegalArgumentException("tokens must not be negative: " + tokens);
    }
    realTokens = tokens;
  }

  /**
   * Returns the client that submitted the task.
   *
   * @return the client name
   */
  public String client() {
    return client;
  }

  /**
   * Returns the tokens the task was expected to use.
   *
   * @return the estimate given to {@code submit}
   */
  public long estimatedTokens() {
    return estimatedTokens;
  }

  /**
   * Returns the tokens the task reported.
   *
   * @return the last reported value, or empty when the task reported nothing
   */
  public OptionalLong realTokens() {
    long tokens = realTokens;
    return tokens == NOT_REPORTED ? OptionalLong.empty() : OptionalLong.of(tokens);
  }
}
