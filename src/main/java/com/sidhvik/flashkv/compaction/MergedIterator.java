package com.sidhvik.flashkv.compaction;

import com.sidhvik.flashkv.core.Entry;
import com.sidhvik.flashkv.core.EntryIterator;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.PriorityQueue;

/**
 * K-way merge over several sorted entry streams (memtable + SSTables) using
 * a min-heap: O(total log k) for k sources.
 *
 * Each source carries a recency stamp. When the same key appears in several
 * sources, only the entry from the most recent source is emitted — this is
 * how an overwrite or a tombstone in a newer layer shadows older data.
 * The heap orders by (key ascending, recency descending), so the winning
 * version of a key always surfaces first and the duplicates behind it are
 * skipped.
 *
 * With dropTombstones enabled (compaction into a full merge, or user-facing
 * scans), deleted keys vanish from the output entirely.
 */
public final class MergedIterator implements EntryIterator {

    /** One sorted input stream plus its recency (higher = newer data). */
    public record Source(Iterator<Entry> iterator, long recency) {
    }

    private static final class Cursor {
        final Iterator<Entry> iterator;
        final long recency;
        Entry current;

        Cursor(Iterator<Entry> iterator, long recency) {
            this.iterator = iterator;
            this.recency = recency;
        }

        boolean advance() {
            if (iterator.hasNext()) {
                current = iterator.next();
                return true;
            }
            current = null;
            return false;
        }
    }

    private final PriorityQueue<Cursor> heap = new PriorityQueue<>(
            Comparator.<Cursor, String>comparing(c -> c.current.key())
                    .thenComparing(c -> c.recency, Comparator.reverseOrder()));
    private final List<Source> sources;
    private final boolean dropTombstones;
    private Entry nextEntry;
    private String lastEmittedKey;

    public MergedIterator(List<Source> sources, boolean dropTombstones) {
        this.sources = new ArrayList<>(sources);
        this.dropTombstones = dropTombstones;
        for (Source source : sources) {
            Cursor cursor = new Cursor(source.iterator(), source.recency());
            if (cursor.advance()) {
                heap.add(cursor);
            }
        }
        computeNext();
    }

    @Override
    public boolean hasNext() {
        return nextEntry != null;
    }

    @Override
    public Entry next() {
        if (nextEntry == null) {
            throw new NoSuchElementException();
        }
        Entry result = nextEntry;
        computeNext();
        return result;
    }

    private void computeNext() {
        nextEntry = null;
        while (!heap.isEmpty()) {
            Cursor cursor = heap.poll();
            Entry entry = cursor.current;
            if (cursor.advance()) {
                heap.add(cursor);
            }
            if (entry.key().equals(lastEmittedKey)) {
                continue; // Older version of a key we already emitted.
            }
            lastEmittedKey = entry.key();
            if (dropTombstones && entry.isTombstone()) {
                continue;
            }
            nextEntry = entry;
            return;
        }
    }

    @Override
    public void close() throws IOException {
        closeSources(sources);
    }

    /** Closes every source. Static, so it also works when the constructor has failed. */
    public static void closeSources(List<Source> sources) throws IOException {
        for (Source source : sources) {
            if (source.iterator() instanceof Closeable closeable) {
                closeable.close();
            }
        }
    }
}
