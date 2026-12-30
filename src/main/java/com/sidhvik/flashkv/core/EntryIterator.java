package com.sidhvik.flashkv.core;

import java.io.Closeable;
import java.util.Iterator;
import java.util.NoSuchElementException;

/**
 * Closeable iterator over sorted {@link Entry} values.
 *
 * <p>Callers should consume entries inside a try-with-resources block so any
 * underlying streams or file handles are closed promptly, including when
 * iteration stops early or fails.
 */
public interface EntryIterator extends Iterator<Entry>, Closeable {

    /** Returns an iterator that yields no entries. */
    static EntryIterator empty() {
        return new EntryIterator() {
            @Override
            public boolean hasNext() {
                return false;
            }

            @Override
            public Entry next() {
                throw new NoSuchElementException();
            }

            @Override
            public void close() {
            }
        };
    }
}
