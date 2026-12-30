package com.sidhvik.flashkv.test;

import com.sidhvik.flashkv.core.Entry;
import com.sidhvik.flashkv.core.EntryIterator;
import com.sidhvik.flashkv.core.SearchResult;
import com.sidhvik.flashkv.sstable.SSTableReader;
import com.sidhvik.flashkv.sstable.SSTableWriter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;

import static com.sidhvik.flashkv.test.Asserts.*;

public final class SSTableTest {

    private static final int ENTRIES = 5_000;

    public static void run() throws IOException {
        Path path = Files.createTempFile("flashkv-sstable", ".db");

        List<Entry> entries = new ArrayList<>();
        for (int i = 0; i < ENTRIES; i++) {
            // Every 100th key is a tombstone.
            byte[] value = i % 100 == 0 ? null : value(i);
            entries.add(new Entry(key(i), value));
        }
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

    private static String key(int n) {
        return String.format("key-%08d", n);
    }

    private static byte[] value(int n) {
        return ("value-" + n).getBytes(StandardCharsets.UTF_8);
    }

    private SSTableTest() {
    }
}
