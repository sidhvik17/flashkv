package com.sidhvik.flashkv.test;

import com.sidhvik.flashkv.cli.FlashKV;
import com.sidhvik.flashkv.engine.LSMEngine;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public final class FlashKVTest {

    public static void run() throws Exception {
        testHelpOptions();
        testHelpDoesNotCreateDirectory();
        testInvalidArgumentsPrintUsageAndFail();
        testOpenFailureForFilePath();
        testOpenFailureForLockedStore();
        testInvalidPathIsReported();
        testRunExecutesRepl();
        testReadmeSession();
        testInvalidArgsPrintUsage();
        testInvalidPutDoesNotMutateDb();
        testInvalidDelDoesNotDeleteExisting();
        testHelpListsCommands();
        testUnknownCommandSuggestsHelp();
        testExitAndQuit();
        testValidFlow();
        testQuotedKeys();
        testPutPreservesValue();
    }

    private static void testHelpOptions() throws Exception {
        CliResult longHelp = runCli("--help");
        CliResult shortHelp = runCli("-h");

        Asserts.assertEquals(0, longHelp.exitCode(), "--help should succeed");
        Asserts.assertEquals(0, shortHelp.exitCode(), "-h should succeed");
        Asserts.assertEquals(longHelp.stdout(), shortHelp.stdout(), "help aliases should print the same text");
        Asserts.assertTrue(longHelp.stdout().contains("Usage:"), "help should show how to start FlashKV");
        Asserts.assertEquals("", longHelp.stderr(), "help should not print an error");
    }

    private static void testHelpDoesNotCreateDirectory() throws Exception {
        Path workingDirectory = Files.createTempDirectory("flashkv-help-test-");
        try {
            Process process = new ProcessBuilder(
                    javaExecutable(),
                    "-cp",
                    absoluteClassPath(),
                    FlashKV.class.getName(),
                    "--help")
                    .directory(workingDirectory.toFile())
                    .redirectErrorStream(true)
                    .start();
            String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            int exitCode = process.waitFor();

            Asserts.assertEquals(0, exitCode, "--help process should exit successfully");
            Asserts.assertTrue(output.contains("Usage:"), "process help should show usage");
            Asserts.assertTrue(!Files.exists(workingDirectory.resolve("--help")),
                    "--help must not create a directory");
        } finally {
            deleteRecursively(workingDirectory);
        }
    }

    private static void testInvalidArgumentsPrintUsageAndFail() throws Exception {
        CliResult invalidOption = runCli("--unknown");
        CliResult multipleFolders = runCli("first", "second");

        Asserts.assertEquals(1, invalidOption.exitCode(), "unknown option should fail");
        Asserts.assertEquals(1, multipleFolders.exitCode(), "multiple folders should fail");
        Asserts.assertEquals(invalidOption.stderr(), multipleFolders.stderr(),
                "invalid arguments should print the same usage text");
        Asserts.assertTrue(invalidOption.stderr().contains("Usage:"), "invalid option should show usage");
        Asserts.assertEquals("", invalidOption.stdout(), "invalid arguments should not print to stdout");
    }

    private static void testOpenFailureForFilePath() throws Exception {
        Path tempDir = Files.createTempDirectory("flashkv-file-path-test-");
        Path file = tempDir.resolve("not-a-directory");
        Files.writeString(file, "not a directory");
        try {
            CliResult result = runCli(file.toString());

            Asserts.assertEquals(1, result.exitCode(), "opening a file as a store should fail");
            Asserts.assertTrue(result.stderr().contains(file.toString()), "error should include the folder");
            Asserts.assertTrue(result.stderr().contains("FileAlreadyExistsException"),
                    "error should include a reason even when the exception message is only the path");
            Asserts.assertEquals(1L, result.stderr().lines().count(), "open error should be one line");
            Asserts.assertTrue(!result.stderr().contains("Exception in thread"),
                    "open error should not print a stack trace");
        } finally {
            deleteRecursively(tempDir);
        }
    }

    private static void testOpenFailureForLockedStore() throws Exception {
        Path tempDir = Files.createTempDirectory("flashkv-locked-store-test-");
        try (LSMEngine ignored = LSMEngine.open(tempDir)) {
            CliResult result = runCli(tempDir.toString());

            Asserts.assertEquals(1, result.exitCode(), "opening a locked store should fail");
            Asserts.assertTrue(result.stderr().contains(tempDir.toString()), "error should include the folder");
            Asserts.assertTrue(result.stderr().contains("locked by another engine"),
                    "error should explain that the store is locked");
            Asserts.assertEquals(1L, result.stderr().lines().count(), "open error should be one line");
        } finally {
            deleteRecursively(tempDir);
        }
    }

    private static void testInvalidPathIsReported() throws Exception {
        boolean invalidPath;
        try {
            Path.of("*");
            invalidPath = false;
        } catch (InvalidPathException e) {
            invalidPath = true;
        }
        if (!invalidPath) {
            return;
        }

        CliResult result = runCli("*");
        Asserts.assertEquals(1, result.exitCode(), "an invalid path should fail");
        Asserts.assertTrue(result.stderr().contains("*"), "invalid-path error should include the folder");
        Asserts.assertEquals(1L, result.stderr().lines().count(), "invalid-path error should be one line");
    }

    private static void testRunExecutesRepl() throws Exception {
        Path tempDir = Files.createTempDirectory("flashkv-run-test-");
        try {
            CliResult result = runCliWithInput("put key value\nget key\nexit\n", tempDir.toString());
            Asserts.assertEquals(0, result.exitCode(), "valid REPL session should succeed");
            Asserts.assertTrue(result.stdout().contains("FlashKV ready at"), "REPL should announce the store");
            Asserts.assertTrue(result.stdout().contains("value"), "REPL should execute commands");
            Asserts.assertEquals("", result.stderr(), "valid REPL session should not print errors");
        } finally {
            deleteRecursively(tempDir);
        }
    }

    private static void testReadmeSession() throws Exception {
        Path readme = Path.of("README.md");
        Asserts.assertTrue(Files.isRegularFile(readme),
                "README.md is missing. Run the tests in the project folder.");

        List<String> buildSection = Files.readAllLines(readme).stream()
                .dropWhile(line -> !line.equals("## Build & run"))
                .skip(1)
                .takeWhile(line -> !line.startsWith("## "))
                .toList();
        int fence = buildSection.indexOf("```text");
        Asserts.assertTrue(fence >= 0, "Missing text example in README.md under Build & run");
        List<String> example = buildSection.subList(fence + 1, buildSection.size());
        int end = example.indexOf("```");
        Asserts.assertTrue(end >= 0, "Missing closing fence for the README.md example");
        Asserts.assertTrue(end > 0, "The README.md example is empty");

        withEngine((engine, out, buffer) -> {
            int line = 0;
            while (line < end) {
                String command = example.get(line++);
                buffer.reset();
                boolean keepRunning = FlashKV.execute(engine, command, out);

                // Each printed line consumes one line before the next command.
                for (String actual : buffer.toString(StandardCharsets.UTF_8).lines().toList()) {
                    Asserts.assertTrue(line < end, "README.md is missing output for " + command);
                    Asserts.assertEquals(example.get(line), actual, "README.md output for " + command);
                    line++;
                }
                if (!keepRunning) {
                    Asserts.assertEquals("exit", command, "The README.md example must finish with exit");
                    Asserts.assertEquals(end, line, "Unexpected lines after bye in README.md");
                    return;
                }
            }
            throw new AssertionError("The README.md example must end with exit and bye");
        });
    }

    private static CliResult runCli(String... args) throws Exception {
        return runCliWithInput("", args);
    }

    private static CliResult runCliWithInput(String input, String... args) throws Exception {
        ByteArrayOutputStream stdout = new ByteArrayOutputStream();
        ByteArrayOutputStream stderr = new ByteArrayOutputStream();
        try (PrintStream out = new PrintStream(stdout, true, StandardCharsets.UTF_8);
             PrintStream err = new PrintStream(stderr, true, StandardCharsets.UTF_8)) {
            int exitCode = FlashKV.run(
                    args,
                    new ByteArrayInputStream(input.getBytes(StandardCharsets.UTF_8)),
                    out,
                    err);
            return new CliResult(
                    exitCode,
                    stdout.toString(StandardCharsets.UTF_8),
                    stderr.toString(StandardCharsets.UTF_8));
        }
    }

    private static String javaExecutable() {
        String executable = System.getProperty("os.name").startsWith("Windows") ? "java.exe" : "java";
        return Path.of(System.getProperty("java.home"), "bin", executable).toString();
    }

    private static String absoluteClassPath() {
        Path workingDirectory = Path.of("").toAbsolutePath();
        return Stream.of(System.getProperty("java.class.path").split(Pattern.quote(File.pathSeparator), -1))
                .map(Path::of)
                .map(path -> path.isAbsolute() ? path : workingDirectory.resolve(path))
                .map(Path::toString)
                .collect(Collectors.joining(File.pathSeparator));
    }

    private record CliResult(int exitCode, String stdout, String stderr) {
    }

    private static void testInvalidArgsPrintUsage() throws Exception {
        withEngine((engine, out, buffer) -> {
            String[][] cases = {
                    {"put", "Usage: put <key> <value>"},
                    {"put key", "Usage: put <key> <value>"},
                    {"put   ", "Usage: put <key> <value>"},
                    {"get", "Usage: get <key>"},
                    {"get   ", "Usage: get <key>"},
                    {"del", "Usage: del <key>"},
                    {"del   ", "Usage: del <key>"},
                    {"scan", "Usage: scan <from> <to>"},
                    {"scan apple", "Usage: scan <from> <to>"},
                    {"scan   ", "Usage: scan <from> <to>"},
                    {"get a b", "Usage: get <key>"},
                    {"del a b", "Usage: del <key>"},
                    {"scan a b c", "Usage: scan <from> <to>"},
                    {"get \"a b", "Usage: get <key>"},
                    {"del \"a b", "Usage: del <key>"},
                    {"scan \"a b", "Usage: scan <from> <to>"},
                    {"scan a \"b", "Usage: scan <from> <to>"},
                    {"put \"a b", "Usage: put <key> <value>"},
                    {"put \"a b\"c 1", "Usage: put <key> <value>"}
            };

            for (String[] c : cases) {
                buffer.reset();
                boolean keepRunning = FlashKV.execute(engine, c[0], out);
                Asserts.assertTrue(keepRunning, "expected keepRunning=true for: " + c[0]);
                String output = buffer.toString(StandardCharsets.UTF_8);
                Asserts.assertTrue(output.contains(c[1]), "expected '" + c[1] + "' in output: " + output);
            }
        });
    }

    private static void testInvalidPutDoesNotMutateDb() throws Exception {
        withEngine((engine, out, buffer) -> {
            Asserts.assertTrue(FlashKV.execute(engine, "put onlykey", out), "expected REPL to continue");
            Asserts.assertNull(engine.get("onlykey"), "invalid put should not store key");
        });
    }

    private static void testInvalidDelDoesNotDeleteExisting() throws Exception {
        withEngine((engine, out, buffer) -> {
            byte[] expectedValue = "v1".getBytes(StandardCharsets.UTF_8);
            engine.put("k1", expectedValue);
            Asserts.assertTrue(FlashKV.execute(engine, "del", out), "expected REPL to continue");
            byte[] actual = engine.get("k1");
            Asserts.assertNotNull(actual, "expected k1 to still exist");
            Asserts.assertArrayEquals(expectedValue, actual, "invalid del should not remove k1");
            engine.put("a b", expectedValue);

            FlashKV.execute(engine, "del a b", out);

            Asserts.assertArrayEquals(
                    expectedValue,
                    engine.get("a b"),
                    "invalid del must not delete a key containing spaces"
            );
        });
    }

    private static void testHelpListsCommands() throws Exception {
        withEngine((engine, out, buffer) -> {
            Asserts.assertTrue(FlashKV.execute(engine, "help", out), "expected REPL to continue");
            String output = buffer.toString(StandardCharsets.UTF_8);
            Asserts.assertTrue(output.contains("Available commands:"), "missing header");
            Asserts.assertTrue(output.contains("put <key> <value>"), "missing put usage");
            Asserts.assertTrue(output.contains("get <key>"), "missing get usage");
            Asserts.assertTrue(output.contains("del <key>"), "missing del usage");
            Asserts.assertTrue(output.contains("scan <from> <to>"), "missing scan usage");
            Asserts.assertTrue(output.contains("help"), "missing help command");
            Asserts.assertTrue(output.contains("exit / quit"), "missing exit/quit command");
            Asserts.assertTrue(
                    output.contains("double quotes"),
                    "missing quoted-key instructions"
            );
        });
    }

    private static void testUnknownCommandSuggestsHelp() throws Exception {
        withEngine((engine, out, buffer) -> {
            Asserts.assertTrue(FlashKV.execute(engine, "FOOBAR", out), "expected REPL to continue");
            String output = buffer.toString(StandardCharsets.UTF_8);
            Asserts.assertTrue(output.contains("Unknown command: foobar"), "missing unknown cmd msg");
            Asserts.assertTrue(output.toLowerCase().contains("help"), "missing help suggestion");
        });
    }

    private static void testExitAndQuit() throws Exception {
        withEngine((engine, out, buffer) -> {
            Asserts.assertTrue(!FlashKV.execute(engine, "exit", out), "exit should return false");
            Asserts.assertTrue(buffer.toString(StandardCharsets.UTF_8).contains("bye"), "missing bye on exit");

            buffer.reset();
            Asserts.assertTrue(!FlashKV.execute(engine, "quit", out), "quit should return false");
            Asserts.assertTrue(buffer.toString(StandardCharsets.UTF_8).contains("bye"), "missing bye on quit");
        });
    }

    private static void testQuotedKeys() throws Exception {
        withEngine((engine, out, buffer) -> {

            FlashKV.execute(engine, "put \"a b\" hello", out);

            Asserts.assertArrayEquals(
                    "hello".getBytes(StandardCharsets.UTF_8),
                    engine.get("a b"),
                    "quoted key should be stored correctly"
            );

            buffer.reset();
            FlashKV.execute(engine, "get \"a b\"", out);

            Asserts.assertEquals(
                    "hello" + System.lineSeparator(),
                    buffer.toString(StandardCharsets.UTF_8),
                    "quoted key should be retrieved correctly"
            );

            buffer.reset();
            FlashKV.execute(engine, "scan \"a b\" \"a b\"", out);

            Asserts.assertTrue(
                    buffer.toString(StandardCharsets.UTF_8).contains("a b = hello"),
                    "scan should support quoted keys"
            );

            Asserts.assertTrue(
                    buffer.toString(StandardCharsets.UTF_8).contains("(1 entries)"),
                    "scan should return exactly one entry"
            );

            buffer.reset();
            FlashKV.execute(engine, "del \"a b\"", out);

            Asserts.assertNull(
                    engine.get("a b"),
                    "quoted key should be deleted correctly"
            );
            buffer.reset();
            FlashKV.execute(engine, "put \"a  b\" 1", out);

            Asserts.assertArrayEquals(
                    "1".getBytes(StandardCharsets.UTF_8),
                    engine.get("a  b"),
                    "quoted key should preserve both spaces"
            );

            Asserts.assertNull(
                    engine.get("a b"),
                    "double spaces must not be collapsed"
            );
            buffer.reset();
            FlashKV.execute(engine, "put \" \" 2", out);

            Asserts.assertArrayEquals(
                    "2".getBytes(StandardCharsets.UTF_8),
                    engine.get(" "),
                    "space-only quoted key should be accepted"
            );

            buffer.reset();
            FlashKV.execute(engine, "get \" \"", out);

            Asserts.assertEquals(
                    "2" + System.lineSeparator(),
                    buffer.toString(StandardCharsets.UTF_8),
                    "space-only quoted key should be retrievable"
            );
        });
    }

    private static void testPutPreservesValue() throws Exception {
        withEngine((engine, out, buffer) -> {

            String expected = "say  \"hello world\"";

            FlashKV.execute(engine, "put k " + expected, out);

            Asserts.assertArrayEquals(
                    expected.getBytes(StandardCharsets.UTF_8),
                    engine.get("k"),
                    "put should preserve double spaces and quotes"
            );
        });
    }

    private static void testValidFlow() throws Exception {
        withEngine((engine, out, buffer) -> {
            Asserts.assertTrue(FlashKV.execute(engine, "put alpha beta", out), "put failed");
            Asserts.assertTrue(buffer.toString(StandardCharsets.UTF_8).contains("ok"), "expected ok");

            buffer.reset();
            Asserts.assertTrue(FlashKV.execute(engine, "get alpha", out), "get failed");
            Asserts.assertTrue(buffer.toString(StandardCharsets.UTF_8).contains("beta"), "expected beta");

            buffer.reset();
            Asserts.assertTrue(FlashKV.execute(engine, "del alpha", out), "del failed");
            Asserts.assertTrue(buffer.toString(StandardCharsets.UTF_8).contains("ok"), "expected ok");

            buffer.reset();
            Asserts.assertTrue(FlashKV.execute(engine, "get alpha", out), "get after del failed");
            Asserts.assertTrue(buffer.toString(StandardCharsets.UTF_8).contains("(nil)"), "expected (nil)");
        });
    }

    @FunctionalInterface
    private interface EngineCase {
        void accept(LSMEngine engine, PrintStream out, ByteArrayOutputStream buffer) throws Exception;
    }

    private static void withEngine(EngineCase body) throws Exception {
        Path tempDir = Files.createTempDirectory("flashkv-cli-test-");
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        try (PrintStream out = new PrintStream(buffer, true, StandardCharsets.UTF_8);
             LSMEngine engine = LSMEngine.open(tempDir)) {
            body.accept(engine, out, buffer);
        } finally {
            deleteRecursively(tempDir);
        }
    }

    private static void deleteRecursively(Path root) {
        if (!Files.exists(root)) {
            return;
        }
        try (var walk = Files.walk(root)) {
            walk.sorted(Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (Exception ignored) {
                }
            });
        } catch (Exception ignored) {
        }
    }
}
