package com.sidhvik.flashkv.test;

import com.sidhvik.flashkv.core.Entry;
import com.sidhvik.flashkv.core.EntryIterator;
import com.sidhvik.flashkv.core.SearchResult;
import com.sidhvik.flashkv.engine.LSMEngine;
import com.sidhvik.flashkv.sstable.SSTableReader;
import com.sidhvik.flashkv.sstable.SSTableWriter;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.stream.Stream;

import static com.sidhvik.flashkv.test.Asserts.*;

public final class SSTableTest {

    private static final int ENTRIES = 5_000;

    public static void run() throws IOException {
        findsKeysAtBlockEdges();
        Path path = Files.createTempFile("flashkv-sstable", ".db");

        List<Entry> entries = new ArrayList<>();
        for (int i = 0; i < ENTRIES; i++) {
            // Every 100th key is a tombstone.
            byte[] value = i % 100 == 0 ? null : value(i);
            entries.add(new Entry(key(i), value));
        }
        checkSparseIndex(100, 5);
        checkSparseIndex(10_000, 65);
        checkSparseIndex(4096 - 8 - key(0).length(), 65);
        SSTableWriter.write(path, entries.iterator(), ENTRIES);

        try (SSTableReader reader = SSTableReader.open(path, 1)) {
            assertEquals(ENTRIES, reader.entryCount(), "entry count in footer");

            // Point lookups across all three result kinds.
            SearchResult found = reader.get(key(1234));
            assertEquals(SearchResult.Kind.FOUND, found.kind(), "live key found");
            assertArrayEquals(value(1234), found.value(), "live key value");

            assertEquals(SearchResult.Kind.TOMBSTONE, reader.get(key(200)).kind(), "tombstone kind");
            assertEquals(SearchResult.Kind.NOT_FOUND, reader.get("zzz-absent").kind(), "absent key kind");
            assertEquals(SearchResult.Kind.NOT_FOUND, reader.get("aaa-absent").kind(),
                    "key below the first indexed key");

            // Full iteration preserves order and count.
            int seen = 0;
            String previous = null;
            try (SSTableReader.DataIterator it = reader.iterator()) {
                while (it.hasNext()) {
                    String current = it.next().key();
                    if (previous != null) {
                        assertTrue(previous.compareTo(current) < 0, "iterator sorted");
                    }
                    previous = current;
                    seen++;
                }
            }
            assertEquals(ENTRIES, seen, "iterator sees every entry");

            // Range iteration uses the sparse index to seek.
            int rangeCount = 0;
            try (EntryIterator it = reader.rangeIterator(key(1000), key(1099))) {
                while (it.hasNext()) {
                    Entry entry = it.next();
                    assertTrue(entry.key().compareTo(key(1000)) >= 0
                            && entry.key().compareTo(key(1099)) <= 0, "range bounds");
                    rangeCount++;
                }
            }
            assertEquals(100, rangeCount, "range [1000..1099] size");

            // Single-key range (hit and miss).
            try (EntryIterator it = reader.rangeIterator(key(1234), key(1234))) {
                assertTrue(it.hasNext(), "single-key hit hasNext");
                Entry entry = it.next();
                assertEquals(key(1234), entry.key(), "single-key hit key");
                assertArrayEquals(value(1234), entry.value(), "single-key hit value");
                assertTrue(!it.hasNext(), "single-key hit exhausted");
            }
            try (EntryIterator it = reader.rangeIterator("key-00001234x", "key-00001234x")) {
                assertTrue(!it.hasNext(), "single-key miss is empty");
            }

            // Inverted and out-of-range scans.
            try (EntryIterator it = reader.rangeIterator(key(200), key(100))) {
                assertTrue(!it.hasNext(), "inverted range is empty");
            }
            try (EntryIterator it = reader.rangeIterator("aaa-0", "aaa-9")) {
                assertTrue(!it.hasNext(), "range below min is empty");
            }
            try (EntryIterator it = reader.rangeIterator("zzz-0", "zzz-9")) {
                assertTrue(!it.hasNext(), "range above max is empty");
            }
        }
        Files.delete(path);

        rangeIteratorSurvivesDeleteWhileOpen();
        emptyTableRangeIteratorSkipsOpen();
        damagedTableIsClosedByIterators();
        damagedTableIsClosedByScanAndCompact();
    }

    private static void rangeIteratorSurvivesDeleteWhileOpen() throws IOException {
        Path path = Files.createTempFile("flashkv-sstable-delete", ".db");
        try {
            List<Entry> entries = new ArrayList<>();
            for (int i = 0; i < 100; i++) {
                entries.add(new Entry(key(i), value(i)));
            }
            SSTableWriter.write(path, entries.iterator(), entries.size());

            // Open reader and DataIterator, close reader (simulating compaction closing its handle),
            // then delete the file while DataIterator is still open (works on Windows via Files.newInputStream).
            EntryIterator it;
            try (SSTableReader reader = SSTableReader.open(path, 1)) {
                it = reader.rangeIterator(key(10), key(59));
            }
            Files.delete(path);

            try (it) {
                int seen = 0;
                while (it.hasNext()) {
                    Entry entry = it.next();
                    assertEquals(key(10 + seen), entry.key(), "key after file deleted");
                    assertArrayEquals(value(10 + seen), entry.value(), "value after file deleted");
                    seen++;
                }
                assertEquals(50, seen, "reads full range after file is deleted");

                boolean threwNoSuch = false;
                try {
                    it.next();
                } catch (NoSuchElementException expected) {
                    threwNoSuch = true;
                }
                assertTrue(threwNoSuch, "next() after exhaustion throws NoSuchElementException");
            }
        } finally {
            Files.deleteIfExists(path);
        }
    }

    private static void emptyTableRangeIteratorSkipsOpen() throws IOException {
        Path path = Files.createTempFile("flashkv-sstable-empty", ".db");
        try {
            SSTableWriter.write(path, List.<Entry>of().iterator(), 0);
            EntryIterator rangeIt;
            EntryIterator fullIt;
            try (SSTableReader reader = SSTableReader.open(path, 1)) {
                rangeIt = reader.rangeIterator("a", "z");
                fullIt = reader.iterator();
            }
            Files.delete(path);
            try (rangeIt; fullIt) {
                assertTrue(!rangeIt.hasNext(), "empty table rangeIterator is empty");
                assertTrue(!fullIt.hasNext(), "empty table iterator is empty");
            }
        } finally {
            Files.deleteIfExists(path);
        }
    }

    /** An EOFException, a RuntimeException and an OutOfMemoryError. */
    private static final int[] BAD_KEY_LENGTHS = {1_000_000, -1, Integer.MAX_VALUE};

    /** Windows does not rename a folder while a file in it is open. (It does delete such a file.) */
    private static void assertNoOpenFiles(Path dir) throws IOException {
        Path renamed = dir.resolveSibling(dir.getFileName() + "-renamed");
        Files.move(dir, renamed);
        Files.move(renamed, dir);
    }

    private static void damagedTableIsClosedByIterators() throws IOException {
        List<Entry> entries = List.of(
                new Entry("a", value(1)), new Entry("b", value(2)), new Entry("c", value(3)));
        // Every entry is [4][1-byte key][4][7-byte value] = 16 bytes.
        for (long offset : new long[] {0, 16, 32}) {
            for (int badLength : BAD_KEY_LENGTHS) {
                Path dir = Files.createTempDirectory("flashkv-damaged");
                Path path = dir.resolve("table.db");
                SSTableWriter.write(path, entries.iterator(), entries.size());
                damage(path, offset, badLength);

                try (SSTableReader reader = SSTableReader.open(path, 1)) {
                    // No try-with-resources: the iterator has to close itself.
                    assertFails(() -> drain(reader.iterator()), "iterator");
                    assertFails(() -> drain(reader.rangeIterator("a", "c")), "range iterator");
                    // Fails in the constructor while skipping up to "c".
                    assertFails(() -> drain(reader.rangeIterator("c", "c")), "range seek");
                }
                assertNoOpenFiles(dir);
                Files.delete(path);
                Files.delete(dir);
            }
        }
    }

    private static void damagedTableIsClosedByScanAndCompact() throws IOException {
        // The tombstone "a" takes 9 bytes, "b" and "c" take 10 each.
        for (long offset : new long[] {0, 9, 19}) {
            for (int badLength : BAD_KEY_LENGTHS) {
                for (int tables = 1; tables <= 2; tables++) {
                    for (int damaged = 0; damaged < tables; damaged++) {
                        checkEngine(tables, damaged, offset, badLength, false);
                        checkEngine(tables, damaged, offset, badLength, true);
                    }
                }
            }
        }
    }

    private static void checkEngine(int tables, int damaged, long offset, int badLength,
                                    boolean compact) throws IOException {
        Path dir = Files.createTempDirectory("flashkv-damaged");
        try (LSMEngine engine = LSMEngine.open(dir)) {
            for (int i = 0; i < tables; i++) {
                engine.delete("a");
                engine.put("b", new byte[1]);
                engine.put("c", new byte[1]);
                engine.flush();
            }
        }
        List<Path> files;
        try (Stream<Path> stream = Files.list(dir)) {
            files = stream.filter(f -> f.toString().endsWith(".db")).sorted().toList();
        }
        assertEquals(tables, files.size(), "table count");
        damage(files.get(damaged), offset, badLength);

        try (LSMEngine engine = LSMEngine.open(dir)) {
            if (compact) {
                assertFails(engine::compact, "compact");
            } else {
                assertFails(() -> engine.scan("a", "c"), "scan");
            }
        }
        assertNoOpenFiles(dir);
        try (Stream<Path> stream = Files.list(dir)) {
            for (Path file : stream.toList()) {
                Files.delete(file);
            }
        }
        Files.delete(dir);
    }

    private static void damage(Path path, long offset, int keyLength) throws IOException {
        try (RandomAccessFile file = new RandomAccessFile(path.toFile(), "rw")) {
            file.seek(offset);
            file.writeInt(keyLength);
        }
    }

    private static void drain(SSTableReader.DataIterator entries) {
        while (entries.hasNext()) {
            entries.next();
        }
    }

    private interface Action {
        void run() throws IOException;
    }

    private static void assertFails(Action action, String what) {
        try {
            action.run();
        } catch (IOException | RuntimeException | OutOfMemoryError expected) {
            return;
        }
        throw new AssertionError(what + " should fail on a damaged table");
    }

    private static void checkSparseIndex(int size, int expected) throws IOException {
        Path path = Files.createTempFile("flashkv-index", ".db");
        try {
            List<Entry> rows = new ArrayList<>();
            for (int i = 0; i < 65; i++) {
                byte[] bytes = new byte[size];
                bytes[0] = (byte) i;
                rows.add(new Entry(key(i), bytes));
            }
            SSTableWriter.write(path, rows.iterator(), rows.size());
            try (SSTableReader table = SSTableReader.open(path, 1)) {
                for (Entry row : rows) {
                    assertArrayEquals(row.value(), table.get(row.key()).value(), row.key());
                }
            }
            try (RandomAccessFile file = new RandomAccessFile(path.toFile(), "r")) {
                file.seek(file.length() - 24);
                file.seek(file.readLong());
                assertEquals(expected, file.readInt(), "index entries for " + size + "-byte values");
            }
        } finally {
            Files.deleteIfExists(path);
        }
    }

    private static String key(int n) {
        return String.format("key-%08d", n);
    }

    private static byte[] value(int n) {
        return ("value-" + n).getBytes(StandardCharsets.UTF_8);
    }
    
    private static void findsKeysAtBlockEdges() throws IOException {
        Path path = Files.createTempFile("flashkv-index", ".db");
        int count = 200_000;
        List<Entry> entries = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            entries.add(new Entry(key(i), value(i)));
        }
        SSTableWriter.write(path, entries.iterator(), count);

        try (SSTableReader reader = SSTableReader.open(path, 1)) {
            int lastBlock = (count - 1) / SSTableWriter.SPARSE_EVERY;
            for (int block : new int[]{0, 1, lastBlock / 2, lastBlock}) {
                int first = block * SSTableWriter.SPARSE_EVERY;
                int last = Math.min(first + SSTableWriter.SPARSE_EVERY, count) - 1;
                assertArrayEquals(value(first), reader.get(key(first)).value(), "first key of block " + block);
                assertArrayEquals(value(last), reader.get(key(last)).value(), "last key of block " + block);
            }
        } finally {
            Files.delete(path);
        }
    }

    private SSTableTest() {
    }
}
