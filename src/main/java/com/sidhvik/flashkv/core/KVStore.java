package com.sidhvik.flashkv.core;

import java.io.Closeable;
import java.io.IOException;
import java.util.List;
import java.util.function.UnaryOperator;

/**
 * Public API of the storage engine.
 *
 * <p>Keys, values, and scan bounds must be non-null, and keys and scan bounds
 * must be valid Unicode (no unpaired UTF-16 surrogates); implementations reject
 * invalid arguments with {@link IllegalArgumentException}, even on an empty store.
 */
public interface KVStore extends Closeable {

    /**
     * Insert or overwrite a key.
     *
     * @throws IllegalArgumentException if {@code key} or {@code value} is null,
     *                                  or if {@code key} contains an unpaired surrogate
     */
    void put(String key, byte[] value) throws IOException;

    /**
     * Point lookup. Returns null if the key is absent or deleted.
     *
     * @throws IllegalArgumentException if {@code key} is null
     *                                  or contains an unpaired surrogate
     */
    byte[] get(String key) throws IOException;

    /**
     * Change a key in one step: read its value, pass it to {@code change},
     * store what comes back and return it, with no other write to the store
     * in between.
     *
     * <p>{@code change} gets null when the key is absent, and the key is
     * deleted when {@code change} returns null. When {@code change} throws,
     * the stored value stays as it was, even if the array it was given had
     * been changed by then.
     *
     * <p>The store is locked while {@code change} runs, so every call from another
     * thread waits. Keep it short, never wait in it for a thread that uses the
     * store, and do not write to the store from inside it.
     *
     * @return the value that is now stored, or null when the key was deleted
     * @throws IllegalArgumentException if {@code key} or {@code change} is null,
     *                                  or if {@code key} contains an unpaired surrogate
     */
    byte[] update(String key, UnaryOperator<byte[]> change) throws IOException;

    /**
     * Delete a key (writes a tombstone).
     *
     * @throws IllegalArgumentException if {@code key} is null
     *                                  or contains an unpaired surrogate
     */
    void delete(String key) throws IOException;

    /**
     * Ordered range scan over [from, to], both bounds inclusive.
     * Keys follow {@link String#compareTo(String)} order, so {@code user:10}
     * precedes {@code user:9}. Returns an empty list if {@code from} follows {@code to}.
     *
     * @throws IllegalArgumentException if {@code from} or {@code to} is null
     *                                  or contains an unpaired surrogate
     */
    List<Entry> scan(String from, String to) throws IOException;

    /**
     * Streaming ordered range scan over [from, to], both bounds inclusive.
     *
     * <p>Streams SSTable entries from disk instead of materializing the full
     * range in memory. The iterator sees a point-in-time snapshot of the store
     * taken when this method returns:
     * <ul>
     *   <li>Subsequent writes, overwrites, or deletes are not visible to an open iterator
     *       (the memtable entries in range are copied when opening the iterator).</li>
     *   <li>Subsequent flushes do not affect an open iterator.</li>
     *   <li>Subsequent compactions may delete superseded SSTable files while the iterator
     *       is open (including on Windows); the open stream continues reading until done.</li>
     *   <li>An open iterator can still be read to the end after the store is closed.</li>
     * </ul>
     *
     * <p>The returned iterator is for one thread (not thread-safe), and the store is not
     * locked while it is open. A read error in the middle arrives as an
     * {@link java.io.UncheckedIOException} from {@code next()}.
     *
     * <p>Each returned entry carries a defensive copy of its value. Callers must
     * close the returned iterator (for example with try-with-resources).
     *
     * @throws IllegalArgumentException if {@code from} or {@code to} is null
     *                                  or contains an unpaired surrogate
     */
    EntryIterator iterator(String from, String to) throws IOException;
}
