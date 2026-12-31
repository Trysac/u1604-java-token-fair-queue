package io.github.trysac.java_token_fair_queue;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60)
class MainTest {
  @Test
  void examplePrintsShares() {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    Main.run(new PrintStream(bytes, true, StandardCharsets.UTF_8));
    assertEquals(
        List.of(
            "batch: weight 1, 1000 tokens, share 0.17",
            "chat: weight 3, 3000 tokens, share 0.50",
            "search: weight 2, 2000 tokens, share 0.33"),
        bytes.toString(StandardCharsets.UTF_8).lines().toList());
  }
}
