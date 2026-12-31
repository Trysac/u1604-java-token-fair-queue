package io.github.trysac.java_token_fair_queue;

/** Thrown when the waiting queue is full. */
public final class QueueFullException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  private final String client;
  private final int limit;

  QueueFullException(String client, int limit) {
    super("Queue full for client " + client + " (limit " + limit + ")");
    this.client = client;
    this.limit = limit;
  }

  /**
   * Returns the client that was rejected.
   *
   * @return the rejected client name
   */
  public String client() {
    return client;
  }

  /**
   * Returns the maximum queue length.
   *
   * @return the maximum number of waiting jobs
   */
  public int limit() {
    return limit;
  }
}
