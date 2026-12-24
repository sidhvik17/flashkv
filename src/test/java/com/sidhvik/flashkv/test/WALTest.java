package com.sidhvik.flashkv.test;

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
        tornTailIsIgnored();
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

        int count = WriteAheadLog.replay(path, (key, value) -> {
        });
        assertEquals(10, count, "torn tail record must be skipped, intact records kept");
        Files.delete(path);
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
