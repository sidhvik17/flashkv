package com.sidhvik.flashkv.test;

import com.sidhvik.flashkv.core.Entry;
import com.sidhvik.flashkv.wal.WriteAheadLog;

import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.sidhvik.flashkv.test.Asserts.*;

public final class WALTest {

    public static void run() throws IOException {
        appendAndReplay();
        payloadSizeLimit();
        tornTailIsIgnored();
        damagedMiddleRecordStopsReplay();
        failedRecoveryLeavesLogAlone();
        rotateStartsFresh();
        sizeIncludesExistingLog();
    }

    private static void appendAndReplay() throws IOException {
        Path path = Files.createTempFile("flashkv-wal", ".log");
        Files.delete(path);
        try (WriteAheadLog wal = new WriteAheadLog(path)) {
            for (int i = 0; i < 100; i++) {
                wal.append("key-" + i, ("value-" + i).getBytes(StandardCharsets.UTF_8));
            }
            wal.append("key-5", null); // tombstone
            assertEquals(Files.size(path), wal.sizeBytes(), "WAL counter matches file size");
        }

        Map<String, byte[]> replayed = new HashMap<>();
        List<String> order = new ArrayList<>();
        int count = WriteAheadLog.replay(path, (key, value) -> {
            replayed.put(key, value);
            order.add(key);
        });

        assertEquals(101, count, "replay count");
        assertEquals("key-0", order.get(0), "replay preserves append order");
        assertArrayEquals("value-7".getBytes(StandardCharsets.UTF_8), replayed.get("key-7"), "replayed value");
        assertTrue(replayed.containsKey("key-5") && replayed.get("key-5") == null,
                "tombstone replayed as null value");
        Files.delete(path);
    }

    private static void payloadSizeLimit() throws IOException {
        Path path = Files.createTempFile("flashkv-wal", ".log");
        int limit = 64 * 1024 * 1024;
        // The keys take two and three UTF-8 bytes, respectively.
        byte[] value = new byte[limit - 2 * Integer.BYTES - 2];
        try {
            try (WriteAheadLog wal = new WriteAheadLog(path)) {
                wal.append("é", value);
                long before = Files.size(path);
                try {
                    wal.append("€", value);
                    throw new AssertionError("accepted a payload one byte over the limit");
                } catch (IllegalArgumentException e) {
                    assertTrue(e.getMessage().contains(String.valueOf(limit)), "error names the limit");
                }
                assertEquals(before, Files.size(path), "rejected append writes nothing");
                wal.append("later", new byte[]{1});
            }

            List<String> keys = new ArrayList<>();
            WriteAheadLog.replay(path, (key, bytes) -> keys.add(key));
            assertEquals(List.of("é", "later"), keys, "replay at the limit and after rejection");
        } finally {
            Files.deleteIfExists(path);
        }
    }

    private static void tornTailIsIgnored() throws IOException {
        Path path = Files.createTempFile("flashkv-wal", ".log");
        Files.delete(path);
        try (WriteAheadLog wal = new WriteAheadLog(path)) {
            for (int i = 0; i < 10; i++) {
                wal.append("key-" + i, ("value-" + i).getBytes(StandardCharsets.UTF_8));
            }
        }

        // Simulate a crash mid-append: a length header promising 50 bytes
        // followed by only a few garbage bytes.
        try (FileOutputStream out = new FileOutputStream(path.toFile(), true)) {
            out.write(new byte[]{0, 0, 0, 50, 1, 2, 3, 4, 5});
        }

        byte[] before = Files.readAllBytes(path);
        int count = WriteAheadLog.replay(path, (key, value) -> {
        });
        assertArrayEquals(before, Files.readAllBytes(path), "plain replay leaves the torn tail alone");
        assertEquals(10, count, "torn tail record must be skipped, intact records kept");
        Files.delete(path);
    }

    private static void damagedMiddleRecordStopsReplay() throws IOException {
        Path path = Files.createTempFile("flashkv-wal", ".log");
        byte[] firstValue = "one".getBytes(StandardCharsets.UTF_8);
        byte[] middleValue = "two".getBytes(StandardCharsets.UTF_8);
        byte[] lastValue = "three".getBytes(StandardCharsets.UTF_8);
        Entry first = new Entry("first", firstValue);
        Entry middle = new Entry("middle", middleValue);
        Entry last = new Entry("last", lastValue);

        try {
            long middleStart;
            long middleEnd;
            try (WriteAheadLog wal = new WriteAheadLog(path)) {
                wal.append(first.key(), firstValue);
                middleStart = wal.sizeBytes();
                wal.append(middle.key(), middleValue);
                middleEnd = wal.sizeBytes();
                wal.append(last.key(), lastValue);
            }

            byte[] intact = Files.readAllBytes(path);
            List<Entry> baseline = new ArrayList<>();
            int baselineCount = WriteAheadLog.replay(path, (key, value) -> baseline.add(new Entry(key, value)));
            assertEquals(3, baselineCount, "undamaged log replays all three records");
            assertEquals(List.of(first, middle, last), baseline, "undamaged log preserves order and values");

            for (int i = (int) middleStart; i < (int) middleEnd; i++) {
                byte[] damaged = intact.clone();
                damaged[i] ^= 1;
                Files.write(path, damaged);

                List<Entry> replayed = new ArrayList<>();
                int count = WriteAheadLog.replay(path, (key, value) -> replayed.add(new Entry(key, value)));
                assertEquals(1, count, "replay must stop before damaged middle record at byte " + i);
                assertEquals(List.of(first), replayed,
                        "replay must return only records before damaged middle record at byte " + i);
            }
        } finally {
            Files.deleteIfExists(path);
        }
    }

    private static void failedRecoveryLeavesLogAlone() throws IOException {
        Path path = Files.createTempFile("flashkv-wal", ".log");
        try {
            try (WriteAheadLog wal = new WriteAheadLog(path)) {
                wal.append("first", new byte[]{1});
                wal.append("second", new byte[]{2});
            }
            byte[] before = Files.readAllBytes(path);
            IllegalStateException failure = new IllegalStateException("consumer failed");
            try {
                WriteAheadLog.recover(path, (key, value) -> {
                    if (key.equals("second")) {
                        throw failure;
                    }
                });
                throw new AssertionError("recovery swallowed the failure");
            } catch (IllegalStateException e) {
                assertTrue(e == failure, "propagate the original failure");
            }
            assertArrayEquals(before, Files.readAllBytes(path), "failed recovery preserves the log");
        } finally {
            Files.deleteIfExists(path);
        }
    }

    private static void rotateStartsFresh() throws IOException {
        Path path = Files.createTempFile("flashkv-wal", ".log");
        Files.delete(path);
        try (WriteAheadLog wal = new WriteAheadLog(path)) {
            wal.append("old", "x".getBytes(StandardCharsets.UTF_8));
            wal.rotate();
            assertEquals(0L, wal.sizeBytes(), "rotation resets WAL size");
            wal.append("new", "y".getBytes(StandardCharsets.UTF_8));
            assertEquals(Files.size(path), wal.sizeBytes(), "WAL counter matches file size");
        }
        List<String> keys = new ArrayList<>();
        WriteAheadLog.replay(path, (key, value) -> keys.add(key));
        assertEquals(List.of("new"), keys, "rotate discards old records");
        Files.delete(path);
    }

    private static void sizeIncludesExistingLog() throws IOException {
        Path path = Files.createTempFile("flashkv-wal", ".log");

        try {
            try (WriteAheadLog wal = new WriteAheadLog(path)) {
                assertEquals(0L, wal.sizeBytes(), "new WAL is empty");
                wal.append("old", "x".getBytes(StandardCharsets.UTF_8));
            }

            long existingSize = Files.size(path);

            try (WriteAheadLog wal = new WriteAheadLog(path)) {
                assertEquals(existingSize, wal.sizeBytes(), "reopened WAL includes existing records");
                wal.append("new", "y".getBytes(StandardCharsets.UTF_8));
                assertEquals(Files.size(path), wal.sizeBytes(), "WAL counter matches file size after reopening and appending");
            }

        } finally {
            Files.deleteIfExists(path);
        }
    }

    private WALTest() {
    }
}
