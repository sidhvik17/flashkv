package com.sidhvik.flashkv.test;

import com.sidhvik.flashkv.core.Entry;
import com.sidhvik.flashkv.engine.LSMEngine;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

import static com.sidhvik.flashkv.test.Asserts.*;

public final class EngineTest {

    public static void run() throws IOException {
        basicPutGetDelete();
        walRecoveryAfterReopen();
        flushedDataSurvivesReopen();
        deleteShadowsOlderSSTable();
        compactionShrinksTablesAndKeepsData();
        scanMergesAllLayers();
        directoryLockRejectsSecondEngine();
        getRejectsNullKey();
        deleteRejectsNullKey();
        scanRejectsNullBounds();
    }

    private static void directoryLockRejectsSecondEngine() throws IOException {
        Path dir = tempDir();
        try (LSMEngine first = LSMEngine.open(dir)) {
            boolean rejected = false;
            try {
                LSMEngine.open(dir).close();
            } catch (IOException expected) {
                rejected = true;
            }
            assertTrue(rejected, "second engine on the same directory must be rejected");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void basicPutGetDelete() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            for (int i = 0; i < 100; i++) {
                engine.put(key(i), value(i));
            }
            for (int i = 0; i < 100; i++) {
                assertArrayEquals(value(i), engine.get(key(i)), "read back " + key(i));
            }

            engine.put(key(5), "overwritten".getBytes(StandardCharsets.UTF_8));
            assertArrayEquals("overwritten".getBytes(StandardCharsets.UTF_8),
                    engine.get(key(5)), "overwrite wins");

            engine.delete(key(6));
            assertNull(engine.get(key(6)), "deleted key gone");
            assertNull(engine.get("never-written"), "absent key null");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void walRecoveryAfterReopen() throws IOException {
        Path dir = tempDir();
        try {
            // Large flush threshold: nothing hits disk except the WAL.
            LSMEngine.Config config = new LSMEngine.Config();
            config.memtableFlushBytes = 64L << 20;

            LSMEngine engine = LSMEngine.open(dir, config);
            engine.put("crash-key", "crash-value".getBytes(StandardCharsets.UTF_8));
            engine.delete("crash-deleted");
            // Simulate a crash: no flush, no WAL rotation — the only copy of
            // the data is the WAL.
            engine.closeAbruptly();
            try (LSMEngine reopened = LSMEngine.open(dir, config)) {
                assertArrayEquals("crash-value".getBytes(StandardCharsets.UTF_8),
                        reopened.get("crash-key"), "WAL replay restores put");
                assertNull(reopened.get("crash-deleted"), "WAL replay restores tombstone");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void flushedDataSurvivesReopen() throws IOException {
        Path dir = tempDir();
        try {
            try (LSMEngine engine = LSMEngine.open(dir)) {
                for (int i = 0; i < 500; i++) {
                    engine.put(key(i), value(i));
                }
                engine.flush();
            }
            try (LSMEngine engine = LSMEngine.open(dir)) {
                for (int i = 0; i < 500; i++) {
                    assertArrayEquals(value(i), engine.get(key(i)), "sstable read after reopen " + i);
                }
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void deleteShadowsOlderSSTable() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            engine.put("shadowed", "alive".getBytes(StandardCharsets.UTF_8));
            engine.flush();               // value now lives in an SSTable
            engine.delete("shadowed");
            engine.flush();               // tombstone lives in a NEWER SSTable
            assertNull(engine.get("shadowed"), "tombstone in newer table shadows older value");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void compactionShrinksTablesAndKeepsData() throws IOException {
        Path dir = tempDir();
        try {
            LSMEngine.Config config = new LSMEngine.Config();
            config.memtableFlushBytes = 8 * 1024; // tiny: force many flushes
            config.compactionThreshold = 3;

            try (LSMEngine engine = LSMEngine.open(dir, config)) {
                for (int i = 0; i < 2000; i++) {
                    engine.put(key(i), value(i));
                }
                engine.delete(key(0));
                engine.flush();
                engine.compact();

                try (Stream<Path> files = Files.list(dir)) {
                    long tableCount = files
                            .filter(p -> p.getFileName().toString().startsWith("sstable-"))
                            .count();
                    assertEquals(1L, tableCount, "compaction leaves exactly one table");
                }
                assertNull(engine.get(key(0)), "tombstone dropped but key stays deleted");
                for (int i = 1; i < 2000; i++) {
                    assertArrayEquals(value(i), engine.get(key(i)), "data intact after compaction " + i);
                }
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void scanMergesAllLayers() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            // Layer 1 (oldest sstable): keys 0-9.
            for (int i = 0; i < 10; i++) {
                engine.put(key(i), value(i));
            }
            engine.flush();
            // Layer 2 (newer sstable): overwrite key 3, delete key 4.
            engine.put(key(3), "new-3".getBytes(StandardCharsets.UTF_8));
            engine.delete(key(4));
            engine.flush();
            // Layer 3 (memtable): key 10 plus delete of key 7.
            engine.put(key(10), value(10));
            engine.delete(key(7));

            List<Entry> results = engine.scan(key(0), key(10));
            assertEquals(9, results.size(), "scan size: 11 keys - 2 deleted");
            for (Entry entry : results) {
                assertTrue(!entry.key().equals(key(4)) && !entry.key().equals(key(7)),
                        "deleted keys absent from scan");
            }
            assertArrayEquals("new-3".getBytes(StandardCharsets.UTF_8),
                    results.get(3).value(), "scan sees newest version of overwritten key");
            String previous = null;
            for (Entry entry : results) {
                if (previous != null) {
                    assertTrue(previous.compareTo(entry.key()) < 0, "scan sorted");
                }
                previous = entry.key();
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void getRejectsNullKey() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            assertRejectsNullArg(() -> engine.get(null), "key", "get(null) on empty store");
            engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
            assertRejectsNullArg(() -> engine.get(null), "key", "get(null) on non-empty store");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void deleteRejectsNullKey() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            assertRejectsNullArg(() -> engine.delete(null), "key", "delete(null) on empty store");
            engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
            assertRejectsNullArg(() -> engine.delete(null), "key", "delete(null) on non-empty store");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void scanRejectsNullBounds() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            assertRejectsNullArg(() -> engine.scan(null, "z"), "from", "scan(null, z) on empty store");
            assertRejectsNullArg(() -> engine.scan("a", null), "to", "scan(a, null) on empty store");
            engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
            assertRejectsNullArg(() -> engine.scan(null, "z"), "from", "scan(null, z) on non-empty store");
            assertRejectsNullArg(() -> engine.scan("a", null), "to", "scan(a, null) on non-empty store");
        } finally {
            deleteRecursively(dir);
        }
    }

    @FunctionalInterface
    private interface IOAction {
        void run() throws IOException;
    }

    private static void assertRejectsNullArg(IOAction action, String argName, String context) throws IOException {
        try {
            action.run();
        } catch (IllegalArgumentException e) {
            assertNotNull(e.getMessage(), context + " exception message");
            assertTrue(e.getMessage().contains(argName),
                    context + " message must name '" + argName + "', got: " + e.getMessage());
            return;
        }
        throw new AssertionError(context + " must throw IllegalArgumentException");
    }
    private static Path tempDir() throws IOException {
        return Files.createTempDirectory("flashkv-engine-test");
    }

    private static void deleteRecursively(Path dir) throws IOException {
        if (!Files.exists(dir)) {
            return;
        }
        try (Stream<Path> paths = Files.walk(dir)) {
            paths.sorted(Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (IOException ignored) {
                    // Best effort cleanup.
                }
            });
        }
    }

    private static String key(int n) {
        return String.format("key-%05d", n);
    }

    private static byte[] value(int n) {
        return ("value-" + n).getBytes(StandardCharsets.UTF_8);
    }

    private EngineTest() {
    }
}
