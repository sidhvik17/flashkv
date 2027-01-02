package com.sidhvik.flashkv.core;

import java.io.Closeable;
import java.util.Iterator;

/**
 * Closeable iterator over sorted {@link Entry} values.
 *
 * <p>Callers should consume entries inside a try-with-resources block so any
 * underlying streams or file handles are closed promptly, including when
 * iteration stops early or fails.
 */
public interface EntryIterator extends Iterator<Entry>, Closeable {
}
