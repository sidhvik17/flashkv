package com.sidhvik.flashkv.test;

import com.sidhvik.flashkv.compaction.Compactor;
import com.sidhvik.flashkv.core.Entry;
import com.sidhvik.flashkv.core.SearchResult;
import com.sidhvik.flashkv.engine.LSMEngine;
import com.sidhvik.flashkv.sstable.SSTableReader;
import com.sidhvik.flashkv.sstable.SSTableWriter;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static com.sidhvik.flashkv.test.Asserts.*;

public final class SSTableTest {

    private static final int ENTRIES = 5_000;

    public static void run() throws IOException {
        overReadDetection();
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
            try (SSTableReader.DataIterator it = reader.rangeIterator(key(1000), key(1099))) {
                while (it.hasNext()) {
                    Entry entry = it.next();
                    assertTrue(entry.key().compareTo(key(1000)) >= 0
                            && entry.key().compareTo(key(1099)) <= 0, "range bounds");
                    rangeCount++;
                }
            }
            assertEquals(100, rangeCount, "range [1000..1099] size");
        }
        Files.delete(path);

        damagedTableIsClosedByIterators();
        damagedTableIsClosedByScanAndCompact();
        overReadDetection();
    }

    /** An EOFException, a RuntimeException and an OutOfMemoryError. */
    private static final int[] BAD_KEY_LENGTHS = {1_000_000, -1, Integer.MAX_VALUE};

    /** Windows refuses to delete an open file, so the final delete detects a leak there. */
    private static void damagedTableIsClosedByIterators() throws IOException {
        List<Entry> entries = List.of(
                new Entry("a", value(1)), new Entry("b", value(2)), new Entry("c", value(3)));
        // Every entry is [4][1-byte key][4][7-byte value] = 16 bytes.
        for (long offset : new long[] {0, 16, 32}) {
            for (int badLength : BAD_KEY_LENGTHS) {
                Path path = Files.createTempFile("flashkv-damaged", ".db");
                SSTableWriter.write(path, entries.iterator(), entries.size());
                damage(path, offset, badLength);

                try (SSTableReader reader = SSTableReader.open(path, 1)) {
                    // No try-with-resources: the iterator has to close itself.
                    assertFails(() -> drain(reader.iterator()), "iterator");
                    assertFails(() -> drain(reader.rangeIterator("a", "c")), "range iterator");
                    // Fails in the constructor while skipping up to "c".
                    assertFails(() -> drain(reader.rangeIterator("c", "c")), "range seek");
                }
                Files.delete(path);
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

    /**
     * Tests that reads only access the necessary parts of the table file.
     * The test opens the reader (loading index and bloom filter into memory),
     * then destroys the parts of the file that must not be read.
     * A correct implementation stops at block boundaries and never reads corrupted bytes.
     */
    private static void overReadDetection() throws IOException {
        // Use even numbers: entry n has key key(2*n). Odd numbers are missing keys between.
        // Keys like "key-00000320" (12 bytes) + 10-byte values = ~30 bytes per entry.
        // Index has an entry for every 16th key (SPARSE_EVERY = 16).
        
        final int KEYS_PER_TABLE = 10_000;
        final int BLOCK_SIZE = SSTableWriter.SPARSE_EVERY; // 16
        
        // --- Part 1: Single table, destroy everything except one block ---
        Path path1 = Files.createTempFile("flashkv-overread1", ".db");
        try {
            List<Entry> entries1 = new ArrayList<>();
            for (int i = 0; i < KEYS_PER_TABLE; i++) {
                entries1.add(new Entry(key(2 * i), value(i)));
            }
            SSTableWriter.write(path1, entries1.iterator(), entries1.size());

            // Read index offsets from file before corrupting
            long[] indexOffsets = readIndexOffsets(path1);
            long dataEnd = readDataEnd(path1);
            
            // Open reader - this loads index and bloom filter into memory
            try (SSTableReader reader = SSTableReader.open(path1, 1)) {
                // Pick a middle block (e.g., block 100, entries 1600-1615)
                int blockIndex = 100;
                int blockStartEntry = blockIndex * BLOCK_SIZE;
                int blockEndEntry = blockStartEntry + BLOCK_SIZE - 1;
                
                long blockStartOffset = indexOffsets[blockIndex];
                long nextBlockStartOffset = blockIndex + 1 < indexOffsets.length 
                    ? indexOffsets[blockIndex + 1] 
                    : dataEnd;
                
                // Preserve the block + first entry of next block (scan reads one extra entry)
                long preserveEnd = nextBlockStartOffset + 100;
                if (preserveEnd > dataEnd) preserveEnd = dataEnd;
                
                // Now corrupt the file: destroy everything before this block and after the preserved region
                // but keep the block and one extra entry intact
                corruptFileExceptBlock(path1, blockStartOffset, preserveEnd);
                
                // Now test: get should find every key in the block
                for (int i = blockStartEntry; i <= blockEndEntry; i++) {
                    SearchResult result = reader.get(key(2 * i));
                    assertEquals(SearchResult.Kind.FOUND, result.kind(), "get key " + key(2 * i));
                    assertArrayEquals(value(i), result.value(), "value for " + key(2 * i));
                }
                
                // Scan from first to 15th key of the block should work
                // (A scan reads one entry more to see that the range is over)
                String fromKey = key(2 * blockStartEntry);
                String toKey = key(2 * (blockStartEntry + BLOCK_SIZE - 1));
                int scanCount = 0;
                try (SSTableReader.DataIterator it = reader.rangeIterator(fromKey, toKey)) {
                    while (it.hasNext()) {
                        it.next();
                        scanCount++;
                    }
                }
                assertEquals(BLOCK_SIZE, scanCount, "scan over block");
            }
        } finally {
            Files.deleteIfExists(path1);
        }

        // --- Part 2: Merge two tables, destroy all entries, test bloom filter ---
        Path path2a = Files.createTempFile("flashkv-overread2a", ".db");
        Path path2b = Files.createTempFile("flashkv-overread2b", ".db");
        Path mergedPath = Files.createTempFile("flashkv-overread-merged", ".db");
        try {
            // Table A: even numbers 0, 2, 4, ..., 1998 (1000 keys)
            List<Entry> entriesA = new ArrayList<>();
            for (int i = 0; i < 1000; i++) {
                entriesA.add(new Entry(key(2 * i), value(i)));
            }
            SSTableWriter.write(path2a, entriesA.iterator(), entriesA.size());

            // Table B: even numbers 2000, 2002, ..., 3998 (1000 keys, no overlap with A)
            List<Entry> entriesB = new ArrayList<>();
            for (int i = 1000; i < 2000; i++) {
                entriesB.add(new Entry(key(2 * i), value(i)));
            }
            SSTableWriter.write(path2b, entriesB.iterator(), entriesB.size());

            // Merge them
            try (SSTableReader readerA = SSTableReader.open(path2a, 1);
                 SSTableReader readerB = SSTableReader.open(path2b, 1)) {
                Compactor.compact(List.of(readerB, readerA), mergedPath); // newest first
            }

            // Open merged table
            try (SSTableReader merged = SSTableReader.open(mergedPath, 1)) {
                // Get dataEnd before corrupting
                long mergedDataEnd = readDataEnd(mergedPath);
                
                // Destroy ALL data entries (keep index, bloom, footer intact)
                destroyAllDataEntries(mergedPath, mergedDataEnd);
                
                // Now test get for 2000 missing keys (odd numbers: 1, 3, 5, ..., 3999)
                // These keys were never in either table
                int failCount = 0;
                for (int i = 0; i < 2000; i++) {
                    // Missing odd keys: 1, 3, 5, ..., 3999 (2000 keys)
                    String missingKey = key(2 * i + 1);
                    try {
                        SearchResult result = merged.get(missingKey);
                        if (result.kind() != SearchResult.Kind.NOT_FOUND) {
                            failCount++;
                        }
                    } catch (NegativeArraySizeException | IOException e) {
                        // Bloom filter false positive: get tried to read corrupted data
                        failCount++;
                    }
                }
                
                // Fewer than 100 may fail because bloom filter has false positives
                assertTrue(failCount < 100, "bloom filter false positives: " + failCount + " (expected < 100)");
            }
        } finally {
            Files.deleteIfExists(path2a);
            Files.deleteIfExists(path2b);
            Files.deleteIfExists(mergedPath);
        }
    }

    // Helper methods for the test
    private static long readDataEnd(Path path) throws IOException {
        try (RandomAccessFile file = new RandomAccessFile(path.toFile(), "r")) {
            long length = file.length();
            file.seek(length - 24); // footer is 24 bytes
            return file.readLong(); // indexOffset = dataEnd
        }
    }

    private static long[] readIndexOffsets(Path path) throws IOException {
        try (RandomAccessFile file = new RandomAccessFile(path.toFile(), "r")) {
            long length = file.length();
            file.seek(length - 24);
            long indexOffset = file.readLong();
            long bloomOffset = file.readLong();
            file.seek(indexOffset);
            int indexSizeBytes = (int) (bloomOffset - indexOffset);
            byte[] indexBytes = new byte[indexSizeBytes];
            file.readFully(indexBytes);
            DataInputStream index = new DataInputStream(new ByteArrayInputStream(indexBytes));
            int indexSize = index.readInt();
            long[] indexOffsets = new long[indexSize];
            for (int i = 0; i < indexSize; i++) {
                int keyLen = index.readInt();
                index.skipBytes(keyLen);
                indexOffsets[i] = index.readLong();
            }
            return indexOffsets;
        }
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

    private static void corruptFileExceptBlock(Path path, long blockStart, long blockEnd) throws IOException {
        try (RandomAccessFile file = new RandomAccessFile(path.toFile(), "rw")) {
            long fileLength = file.length();
            long footerStart = fileLength - 24; // footer is 24 bytes
            
            // Corrupt before the block (from start of data to blockStart)
            if (blockStart > 0) {
                file.seek(0);
                byte[] garbage = new byte[(int) blockStart];
                for (int i = 0; i < garbage.length; i++) {
                    garbage[i] = (byte) 0xFF; // -1 as byte
                }
                file.write(garbage);
            }
            
            // Corrupt after the block (from blockEnd to footer)
            if (blockEnd < footerStart) {
                file.seek(blockEnd);
                byte[] garbage = new byte[(int) (footerStart - blockEnd)];
                for (int i = 0; i < garbage.length; i++) {
                    garbage[i] = (byte) 0xFF;
                }
                file.write(garbage);
            }
        }
    }

    private static void destroyAllDataEntries(Path path, long dataEnd) throws IOException {
        try (RandomAccessFile file = new RandomAccessFile(path.toFile(), "rw")) {
            long fileLength = file.length();
            long footerStart = fileLength - 24;
            
            // Corrupt all data entries (from 0 to dataEnd)
            if (dataEnd > 0 && dataEnd < footerStart) {
                file.seek(0);
                byte[] garbage = new byte[(int) dataEnd];
                for (int i = 0; i < garbage.length; i++) {
                    garbage[i] = (byte) 0xFF;
                }
                file.write(garbage);
            }
        }
    }

    private SSTableTest() {
    }
}
