package com.sidhvik.flashkv.core;

import java.io.Closeable;
import java.io.IOException;
import java.util.List;

/**
 * Public API of the storage engine.
 *
 * <p>Keys, values, and scan bounds must be non-null; implementations reject
 * null arguments with {@link IllegalArgumentException}, even on an empty store.
 */
public interface KVStore extends Closeable {

    /**
     * Insert or overwrite a key.
     *
     * @throws IllegalArgumentException if {@code key} or {@code value} is null
     */
    void put(String key, byte[] value) throws IOException;

    /**
     * Point lookup. Returns null if the key is absent or deleted.
     *
     * @throws IllegalArgumentException if {@code key} is null
     */
    byte[] get(String key) throws IOException;

    /**
     * Delete a key (writes a tombstone).
     *
     * @throws IllegalArgumentException if {@code key} is null
     */
    void delete(String key) throws IOException;

    /**
     * Ordered range scan over [from, to], both bounds inclusive.
     *
     * @throws IllegalArgumentException if {@code from} or {@code to} is null
     */
    List<Entry> scan(String from, String to) throws IOException;
}
