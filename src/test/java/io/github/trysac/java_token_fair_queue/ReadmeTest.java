package io.github.trysac.java_token_fair_queue;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.regex.MatchResult;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(120)
class ReadmeTest {
  private static final Path README = Path.of("README.md");

  @TempDir private Path folder;

  @Test
  void readmeProgramPrintsWhatTheReadmeShows() throws Exception {
    Path program = Files.writeString(folder.resolve("Example.java"), blocks("java").getFirst());
    Path classes =
        Path.of(TokenFairQueue.class.getProtectionDomain().getCodeSource().getLocation().toURI());
    Process process =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp",
                classes.toString(),
                program.toString())
            .redirectErrorStream(true)
            .start();
    String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    assertEquals(blocks("text").get(0).lines().toList(), output.lines().toList());
    assertEquals(0, process.waitFor());
  }

  @Test
  void readmeShowsTheOutputOfTheExample() throws Exception {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    Main.run(new PrintStream(bytes, true, StandardCharsets.UTF_8));
    assertEquals(
        blocks("text").get(1).lines().toList(),
        bytes.toString(StandardCharsets.UTF_8).lines().toList());
  }

  private static List<String> blocks(String language) throws Exception {
    Pattern fence =
        Pattern.compile("^```" + language + "\\R(.*?)^```", Pattern.MULTILINE | Pattern.DOTALL);
    List<String> blocks =
        fence
            .matcher(Files.readString(README))
            .results()
            .map((MatchResult match) -> match.group(1))
            .toList();
    assertTrue(!blocks.isEmpty(), "the README has no block of " + language);
    return blocks;
  }
}
