package com.sidhvik.flashkv.compaction;

import com.sidhvik.flashkv.core.Entry;
import com.sidhvik.flashkv.core.EntryIterator;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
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
    private boolean initialized;
    private boolean closed;

    public MergedIterator(List<Source> sources, boolean dropTombstones) {
        this.sources = new ArrayList<>(sources);
        this.dropTombstones = dropTombstones;
    }

    private void ensureInitialized() {
        if (initialized || closed) {
            return;
        }
        initialized = true;
        try {
            for (Source source : sources) {
                Cursor cursor = new Cursor(source.iterator(), source.recency());
                if (cursor.advance()) {
                    heap.add(cursor);
                }
            }
            computeNext();
        } catch (Throwable e) {
            closeOnError(e);
            throw e;
        }
    }

    @Override
    public boolean hasNext() {
        ensureInitialized();
        return nextEntry != null;
    }

    @Override
    public Entry next() {
        ensureInitialized();
        if (nextEntry == null) {
            throw new NoSuchElementException();
        }
        Entry result = nextEntry;
        try {
            computeNext();
        } catch (Throwable e) {
            closeOnError(e);
            throw e;
        }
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
        closeAfterExhaustion();
    }

    private void closeAfterExhaustion() {
        try {
            close();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void closeOnError(Throwable cause) {
        try {
            close();
        } catch (Throwable closeFailure) {
            if (closeFailure != cause) {
                cause.addSuppressed(closeFailure);
            }
        }
    }

    @Override
    public void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        nextEntry = null;
        heap.clear();
        Throwable failure = null;
        for (Source source : sources) {
            if (source.iterator() instanceof Closeable closeable) {
                try {
                    closeable.close();
                } catch (Throwable e) {
                    if (failure == null) {
                        failure = e;
                    } else if (failure != e) {
                        failure.addSuppressed(e);
                    }
                }
            }
        }
        switch (failure) {
            case null -> {}
            case IOException e -> throw e;
            case RuntimeException e -> throw e;
            case Error e -> throw e;
            default -> throw new IOException(failure);
        }
    }
}
