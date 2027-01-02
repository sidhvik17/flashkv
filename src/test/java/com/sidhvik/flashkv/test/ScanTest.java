package com.sidhvik.flashkv.test;

import com.sidhvik.flashkv.core.Entry;
import com.sidhvik.flashkv.engine.LSMEngine;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;

import static com.sidhvik.flashkv.test.Asserts.assertEquals;
import static com.sidhvik.flashkv.test.Asserts.assertTrue;

public final class ScanTest {

    public static void run() throws IOException {
        compareAgainstTreeMap(0, false);
        compareAgainstTreeMap(1, true);
        compareAgainstTreeMap(2, true);
        compareAgainstTreeMap(3, true);
        reversedRangeIsEmpty();
        prefixAcrossTables();
    }

    private static void prefixAcrossTables() throws IOException {
        Path dir = Files.createTempDirectory("flashkv-prefix");
        try (LSMEngine engine = LSMEngine.open(dir)) {
            String key = "a\uffff";
            for (String k : List.of("a", key, key + "x", "b", "\uffffz")) {
                engine.put(k, new byte[] {1});
            }
            engine.flush();
            engine.delete(key + "x");
            engine.put(key + "z", new byte[] {2});
            engine.flush();
            engine.put(key, new byte[] {3});
            var entries = engine.scanPrefix(key);
            assertEquals(List.of(key, key + "z"), entries.stream().map(Entry::key).toList(), "prefix order");
            assertEquals(3, (int) entries.get(0).value()[0], "newest value");
            assertEquals(5, engine.scanPrefix("").size(), "all live entries");
            assertEquals(1, engine.scanPrefix("\uffff").size(), "maximum character");
            assertTrue(engine.scanPrefix("absent").isEmpty(), "no match");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void compareAgainstTreeMap(int tables, boolean keepMemtableEntries) throws IOException {
        Path dir = Files.createTempDirectory("flashkv-scan-test");
        LSMEngine.Config config = new LSMEngine.Config();
        config.memtableFlushBytes = 64L << 20;
        TreeMap<String, byte[]> expected = new TreeMap<>();
        Random random = new Random(1);

        try (LSMEngine engine = LSMEngine.open(dir, config)) {
            for (int table = 0; table < tables; table++) {
                writeBatch(engine, expected, random, 40, table);
                engine.flush();
            }
            if (tables == 0 || keepMemtableEntries) {
                writeBatch(engine, expected, random, 25, tables);
            }
            compareRanges(engine, expected, random, tables);
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void writeBatch(
            LSMEngine engine,
            TreeMap<String, byte[]> expected,
            Random random,
            int count,
            int salt
    ) throws IOException {
        for (int i = 0; i < count; i++) {
            String key = String.format("key%03d", random.nextInt(80));
            if (random.nextInt(5) == 0) {
                engine.delete(key);
                expected.remove(key);
            } else {
                byte[] value = ("v" + salt + "-" + i).getBytes(StandardCharsets.UTF_8);
                engine.put(key, value);
                expected.put(key, value);
            }
        }
    }

    private static void compareRanges(
            LSMEngine engine,
            TreeMap<String, byte[]> expected,
            Random random,
            int tables
    ) throws IOException {
        List<String> keys = new ArrayList<>(expected.keySet());
        assertTrue(keys.size() > 16, "need more than 16 live keys so table indexes are exercised");

        List<String[]> ranges = new ArrayList<>();
        ranges.add(new String[]{keys.get(17), "key999"});
        ranges.add(new String[]{keys.get(0), keys.get(Math.min(20, keys.size() - 1))});
        ranges.add(new String[]{keys.get(8), keys.get(keys.size() - 1)});
        for (int i = 0; i < 12; i++) {
            String from = keys.get(random.nextInt(keys.size()));
            String to = keys.get(random.nextInt(keys.size()));
            if (from.compareTo(to) > 0) {
                String swap = from;
                from = to;
                to = swap;
            }
            ranges.add(new String[]{from, to});
        }

        for (String[] range : ranges) {
            assertScanEquals(engine, expected, range[0], range[1], tables);
        }
    }

    private static void assertScanEquals(
            LSMEngine engine,
            TreeMap<String, byte[]> expected,
            String from,
            String to,
            int tables
    ) throws IOException {
        List<Entry> actual = engine.scan(from, to);
        List<Map.Entry<String, byte[]>> wanted = new ArrayList<>(expected.subMap(from, true, to, true).entrySet());
        String label = "scan(\"" + from + "\", \"" + to + "\") with " + tables + " tables";
        assertEquals(wanted.size(), actual.size(), label + " size");
        for (int i = 0; i < wanted.size(); i++) {
            assertEquals(wanted.get(i).getKey(), actual.get(i).key(), label + " key " + i);
            assertTrue(Arrays.equals(wanted.get(i).getValue(), actual.get(i).value()),
                    label + " value for " + wanted.get(i).getKey());
        }
    }

    private static void reversedRangeIsEmpty() throws IOException {
        Path dir = Files.createTempDirectory("flashkv-scan-empty");
        try (LSMEngine engine = LSMEngine.open(dir)) {
            engine.put("b", "1".getBytes(StandardCharsets.UTF_8));
            assertEquals(0, engine.scan("z", "a").size(), "scan(\"z\", \"a\")");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void deleteRecursively(Path dir) throws IOException {
        if (!Files.exists(dir)) {
            return;
        }
        try (var walk = Files.walk(dir)) {
            walk.sorted((left, right) -> right.compareTo(left)).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (IOException ignored) {
                    // Best-effort cleanup of the temporary store.
                }
            });
        }
    }

    private ScanTest() {
    }
}
