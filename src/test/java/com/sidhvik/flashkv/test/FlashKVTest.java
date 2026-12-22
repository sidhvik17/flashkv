package com.sidhvik.flashkv.test;

import com.sidhvik.flashkv.cli.FlashKV;
import com.sidhvik.flashkv.engine.LSMEngine;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;

public final class FlashKVTest {

    public static void run() throws Exception {
        testInvalidArgsPrintUsage();
        testInvalidPutDoesNotMutateDb();
        testInvalidDelDoesNotDeleteExisting();
        testHelpListsCommands();
        testUnknownCommandSuggestsHelp();
        testExitAndQuit();
        testValidFlow();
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
                    {"scan   ", "Usage: scan <from> <to>"}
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
