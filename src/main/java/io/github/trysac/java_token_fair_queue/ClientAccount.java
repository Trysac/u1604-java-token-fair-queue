package io.github.trysac.java_token_fair_queue;

import java.util.ArrayDeque;
import java.util.Deque;

/** What the queue knows about one client. Every access happens under the lock of the queue. */
final class ClientAccount {
  final Deque<Job> waiting = new ArrayDeque<>();
  int running;
  private final double weight;
  private double virtualTime;
  private long waitMillis;
  private long tokensServed;
  private long rejections;

  ClientAccount(double weight) {
    this.weight = weight;
  }

  /** Tokens charged so far divided by the weight: the client with the lowest value goes first. */
  double virtualTime() {
    return virtualTime;
  }

  long tokensServed() {
    return tokensServed;
  }

  boolean isIdle() {
    return running == 0 && waiting.isEmpty();
  }

  /** Brings a client that was idle up to the queue, so that idle time is not saved as credit. */
  void restartAt(double queueClock) {
    virtualTime = Math.max(virtualTime, queueClock);
  }

  /** Charges tokens; a negative amount gives back tokens that were charged and not used. */
  void charge(double tokens) {
    virtualTime += tokens / weight;
  }

  void addWait(long millis) {
    waitMillis = saturatedSum(waitMillis, Math.max(0, millis));
  }

  void addServed(long tokens) {
    tokensServed = saturatedSum(tokensServed, tokens);
  }

  void addRejection() {
    rejections++;
  }

  ClientMetrics metrics(double totalServed) {
    double share = totalServed == 0 ? 0 : Math.min(1, tokensServed / totalServed);
    return new ClientMetrics(waitMillis, tokensServed, share, rejections);
  }

  private static long saturatedSum(long left, long right) {
    return left > Long.MAX_VALUE - right ? Long.MAX_VALUE : left + right;
  }
}
