package com.sidhvik.flashkv.compaction;

import com.sidhvik.flashkv.sstable.SSTableReader;
import com.sidhvik.flashkv.sstable.SSTableWriter;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * Size-tiered compaction: merges every live SSTable into one new table.
 *
 * Because the merge covers ALL tables, there is no older layer left that a
 * tombstone might still need to shadow, so tombstones (and every shadowed
 * older version of a key) are dropped for good — this is where deleted and
 * overwritten data physically disappears and read amplification resets to
 * one table.
 */
public final class Compactor {

    private Compactor() {
    }

    /** Merges the given tables (newest first) into outputFile. */
    public static void compact(List<SSTableReader> tablesNewestFirst, Path outputFile) throws IOException {
        List<MergedIterator.Source> sources = new ArrayList<>();
        // Opening an iterator or the merge can fail after other tables are already open.
        try {
            for (SSTableReader table : tablesNewestFirst) {
                sources.add(new MergedIterator.Source(table.iterator(), table.sequence()));
            }
            int estimatedCount = 0;
            for (SSTableReader table : tablesNewestFirst) {
                estimatedCount += table.entryCount();
            }
            SSTableWriter.write(outputFile, new MergedIterator(sources, true), estimatedCount);
        } catch (UncheckedIOException e) {
            throw e.getCause();
        } finally {
            MergedIterator.closeSources(sources);
        }
    }
}
