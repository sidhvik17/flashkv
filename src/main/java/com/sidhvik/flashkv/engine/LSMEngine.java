package com.sidhvik.flashkv.engine;

import com.sidhvik.flashkv.cache.LRUCache;
import com.sidhvik.flashkv.compaction.Compactor;
import com.sidhvik.flashkv.compaction.MergedIterator;
import com.sidhvik.flashkv.core.Entry;
import com.sidhvik.flashkv.core.KVStore;
import com.sidhvik.flashkv.core.SearchResult;
import com.sidhvik.flashkv.memtable.SkipListMemtable;
import com.sidhvik.flashkv.sstable.SSTableReader;
import com.sidhvik.flashkv.sstable.SSTableWriter;
import com.sidhvik.flashkv.wal.WriteAheadLog;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.List;
import java.util.Locale;

/**
 * The LSM-tree storage engine that wires every layer together.
 *
 * Write path:  WAL append (durability) -> skip-list memtable (sorted buffer)
 *              -> when full, flush as an immutable SSTable -> when enough
 *              tables pile up, k-way merge compaction collapses them to one.
 *
 * Read path:   LRU cache -> memtable -> SSTables newest-to-oldest, where
 *              each table is guarded by a bloom filter and located via
 *              sparse-index binary search.
 *
 * Crash recovery: on open, replay the WAL into a fresh memtable; SSTables
 * are immutable and self-describing, so they are simply re-opened.
 *
 * Concurrency model: coarse-grained — every public operation synchronizes
 * on the engine. Simple and correct; see README roadmap for the
 * finer-grained design used by production engines.
 */
public final class LSMEngine implements KVStore {

    /**
     * Engine settings for {@link LSMEngine#open(Path, Config)}.
     * Later changes to a {@code Config} have no effect on an already open store.
     */
    public static final class Config implements Cloneable {
        /** Returns a shallow copy of these settings. */
        public Config copy() {
            try {
                return (Config) super.clone();
            } catch (CloneNotSupportedException e) {
                throw new AssertionError(e);
            }
        }

        /** Memtable size in bytes that triggers a flush (minimum 1). */
        public long memtableFlushBytes = 1L << 20; // 1 MiB

        /**
         * WAL size that triggers a memtable flush, in bytes.
         * Zero uses four times the configured memtable flush threshold.
         * Negative values are not allowed.
         */
        public long walFlushBytes = 0;

        /** Wait for the WAL to sync to disk on every put and delete. */
        public boolean syncOnWrite = false;

        /** Number of SSTables that triggers a full merge (minimum 1, which compacts on every flush). */
        public int compactionThreshold = 4;

        /**
         * Maximum size of the read cache in bytes (minimum 1).
         * Counts each entry's UTF-8 key bytes, value bytes, and a fixed per-entry
         * overhead of 150 bytes for the cache node, map entry, and object headers.
         */
        public long cacheMaxBytes = 4L << 20; // 4 MiB
    }

    /** Approximate per-entry overhead for the cache node, map entry, and object headers. */
    private static final int CACHE_ENTRY_OVERHEAD_BYTES = 150;

    private static final String SSTABLE_PREFIX = "sstable-";
    private static final String SSTABLE_SUFFIX = ".db";
    private static final String WAL_FILE = "wal.log";
    private static final String LOCK_FILE = "LOCK";

    private final Path dir;
    private final Config config;
    private final LRUCache<String, byte[]> cache;
    /** Newest table first — read order and shadowing order. */
    private final List<SSTableReader> sstables = new ArrayList<>();
    /** Merged table files that still have to be deleted, oldest first. */
    private final Deque<Path> pendingDeletes = new ArrayDeque<>();
    private SkipListMemtable memtable = new SkipListMemtable();
    private WriteAheadLog wal;
    private FileChannel lockChannel;
    private FileLock dirLock;
    private long nextSequence = 1;
    private boolean closed = false;

    private LSMEngine(Path dir, Config config) {
        this.dir = dir;
        this.config = config;
        this.cache = new LRUCache<>(config.cacheMaxBytes, LSMEngine::entryBytes);
    }

    public static LSMEngine open(Path dir) throws IOException {
        return open(dir, new Config());
    }

    /**
     * Opens the store, checking the configuration before creating the directory.
     *
     * @throws IllegalArgumentException if config is null or any setting
     *         is below its documented minimum
     */
    public static LSMEngine open(Path dir, Config config) throws IOException {
        if (config == null) {
            throw new IllegalArgumentException("config is null");
        }
        config = config.copy();
        requirePositive("memtableFlushBytes", config.memtableFlushBytes);
        requirePositive("compactionThreshold", config.compactionThreshold);
        requirePositive("cacheMaxBytes", config.cacheMaxBytes);

        if (config.walFlushBytes < 0) {
            throw new IllegalArgumentException("walFlushBytes must be at least 0: " + config.walFlushBytes);
        }

        Files.createDirectories(dir);
        LSMEngine engine = new LSMEngine(dir, config);
        engine.acquireDirectoryLock();
        try {
            engine.loadSSTables();
            engine.recoverFromWal();
        } catch (Throwable e) {
            engine.closeAfterFailedOpen(e);
            throw e;
        }
        return engine;
    }

    private static void requirePositive(String setting, long value) {
        if (value < 1) {
            throw new IllegalArgumentException(setting + " must be at least 1: " + value);
        }
    }

    @Override
    public synchronized void put(String key, byte[] value) throws IOException {
        requireOpen();
        requireValidKey(key, "key");
        if (value == null) {
            throw new IllegalArgumentException("value must be non-null");
        }
        byte[] storedValue = copyValue(value);
        wal.append(key, storedValue);
        memtable.put(key, storedValue);
        cache.put(key, storedValue);
        maybeFlush();
    }

    @Override
    public synchronized void delete(String key) throws IOException {
        requireOpen();
        requireValidKey(key, "key");
        wal.append(key, null);
        memtable.put(key, null);
        cache.remove(key);
        maybeFlush();
    }

    @Override
    public synchronized byte[] get(String key) throws IOException {
        requireOpen();
        requireValidKey(key, "key");
        byte[] cached = cache.get(key);
        if (cached != null) {
            return copyValue(cached);
        }

        Entry inMemory = memtable.get(key);
        if (inMemory != null) {
            return copyValue(inMemory.value()); // null here means tombstone -> deleted
        }

        for (SSTableReader table : sstables) {
            SearchResult result = table.get(key);
            switch (result.kind()) {
                case FOUND -> {
                    cache.put(key, result.value());
                    return copyValue(result.value());
                }
                case TOMBSTONE -> {
                    return null; // Deleted in a newer table; stop searching.
                }
                case NOT_FOUND -> {
                    // Keep looking in older tables.
                }
            }
        }
        return null;
    }

    @Override
    public synchronized List<Entry> scan(String from, String to) throws IOException {
        requireOpen();
        requireValidKey(from, "from");
        requireValidKey(to, "to");
        List<MergedIterator.Source> sources = new ArrayList<>();
        List<Entry> results = new ArrayList<>();
        // Opening an iterator or the merge can fail after other tables are already open.
        try {
            sources.add(new MergedIterator.Source(
                    memtable.rangeIterator(from, to), Long.MAX_VALUE));
            for (SSTableReader table : sstables) {
                sources.add(new MergedIterator.Source(
                        table.rangeIterator(from, to), table.sequence()));
            }
            MergedIterator merged = new MergedIterator(sources, true);
            while (merged.hasNext()) {
                Entry entry = merged.next();
                results.add(copyEntry(entry));
            }
        } finally {
            MergedIterator.closeSources(sources);
        }
        return results;
    }

    /** Force the memtable to disk regardless of size. */
    public synchronized void flush() throws IOException {
        requireOpen();
        flushMemtable();
    }

    /**
     * Force a full compaction regardless of table count. The memtable is flushed to an
     * SSTable first, so unflushed deletes and overwrites are compacted too.
     *
     * @throws IOException also when an old table file still cannot be deleted, because
     *         its old values are then still on disk
     */
    public synchronized void compact() throws IOException {
        requireOpen();
        flushMemtable();
        if (needsCompaction()) {
            compactAll(Integer.MAX_VALUE);
        }
        IOException stillThere = deletePending(Integer.MAX_VALUE);
        if (stillThere != null) {
            throw stillThere;
        }
    }

    public synchronized String stats() throws IOException {
        long sstableEntries = 0;
        long sstableBytes = 0;
        for (SSTableReader table : sstables) {
            sstableEntries += table.entryCount();
            sstableBytes += Files.size(table.path());
        }
        return "memtable: " + memtable.count() + " entries / " + memtable.sizeBytes() + " bytes"
                + " | sstables: " + sstables.size() + " (" + sstableEntries + " entries) / " + sstableBytes + " bytes"
                + " | wal: " + wal.sizeBytes() + " bytes"
                + " | cache: " + cache.size() + " entries / " + cache.weight() + " bytes";
    }

    @Override
    public synchronized void close() throws IOException {
        if (closed) {
            return;
        }

        // A failed close must not retry the flush on a later call.
        closed = true;
        Throwable failure = null;

        try {
            flushMemtable();
        } catch (Throwable e) {
            failure = e;
        }
        // A file that is still in use does not make close fail.
        deletePending(Integer.MAX_VALUE);

        failure = closeResource(wal, failure);
        for (SSTableReader table : sstables) {
            failure = closeResource(table, failure);
        }
        failure = closeResource(dirLock, failure);
        failure = closeResource(lockChannel, failure);

        switch (failure) {
            case null -> {}
            case IOException e -> throw e;
            case RuntimeException e -> throw e;
            case Error e -> throw e;
            default -> throw new IOException(failure);
        }
    }

    /** Keeps the first failure and suppresses any later cleanup errors. */
    private static Throwable closeResource(AutoCloseable resource, Throwable failure) {
        if (resource == null) {
            return failure;
        }

        try {
            resource.close();
        } catch (Throwable e) {
            if (failure == null) {
                return e;
            }
            if (failure != e) {
                failure.addSuppressed(e);
            }
        }
        return failure;
    }

    /**
     * Test hook that simulates a process crash during compaction cleanup: runs the same
     * compaction as {@link #compact()}, deletes only the first {@code deletesBeforeCrash}
     * old table files, then releases all handles like {@link #closeAbruptly()}. A store
     * opened from the directory afterwards sees exactly what a real crash at that point
     * would leave behind. Only for tests.
     */
    public synchronized void compactAndCrash(int deletesBeforeCrash) throws IOException {
        requireOpen();
        flushMemtable();
        if (needsCompaction()) {
            compactAll(deletesBeforeCrash);
        }
        closeAbruptly();
    }

    /**
     * Test hook that simulates a process crash: releases all file handles
     * WITHOUT flushing the memtable or rotating the WAL. After this, the only
     * copy of unflushed data is the WAL — exactly the state a real crash
     * leaves behind (a dead process also releases its handles and locks).
     */
    public synchronized void closeAbruptly() throws IOException {
        if (closed) {
            return;
        }
        wal.close();
        for (SSTableReader table : sstables) {
            table.close();
        }
        releaseDirectoryLock();
        closed = true;
    }

    // ---------------------------------------------------------------- internals

    /**
     * LevelDB-style LOCK file: an OS-level exclusive lock stops a second
     * process (or a second engine in this process) from opening the same
     * directory and corrupting it with interleaved writes.
     */
    private void acquireDirectoryLock() throws IOException {
        lockChannel = FileChannel.open(dir.resolve(LOCK_FILE),
                StandardOpenOption.CREATE, StandardOpenOption.WRITE);
        try {
            dirLock = lockChannel.tryLock();
        } catch (java.nio.channels.OverlappingFileLockException sameJvm) {
            dirLock = null;
        }
        if (dirLock == null) {
            lockChannel.close();
            throw new IOException("Data directory is locked by another engine: " + dir);
        }
    }

    private void releaseDirectoryLock() throws IOException {
        if (dirLock != null) {
            dirLock.release();
        }
        if (lockChannel != null) {
            lockChannel.close();
        }
    }

    private void loadSSTables() throws IOException {
        // A table still being written when the process died. Nothing is lost: for a flush the
        // WAL still holds its data, and for a compaction the older tables still do.
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(
                dir, SSTABLE_PREFIX + "*" + SSTABLE_SUFFIX + SSTableWriter.TEMP_SUFFIX)) {
            for (Path leftover : stream) {
                Files.deleteIfExists(leftover);
            }
        }
        List<Path> files = new ArrayList<>();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(dir, SSTABLE_PREFIX + "*" + SSTABLE_SUFFIX)) {
            stream.forEach(files::add);
        }
        for (Path file : files) {
            String name = file.getFileName().toString();
            String digits = name.substring(SSTABLE_PREFIX.length(), name.length() - SSTABLE_SUFFIX.length());
            // A name such as sstable-copy.db cannot be one of its tables. Leave it
            // alone rather than refuse to open.
            long sequence;
            try {
                // Long.parseLong also reads the digits of other scripts, such as Devanagari,
                // from tables written by older versions that used the computer's language.
                sequence = Long.parseLong(digits);
            } catch (NumberFormatException notATable) {
                continue;
            }
            // Added straight away, so a damaged table later on cannot leave this one open.
            sstables.add(SSTableReader.open(file, sequence));
            nextSequence = Math.max(nextSequence, sequence + 1);
        }
        sstables.sort(Comparator.comparingLong(SSTableReader::sequence).reversed());
    }

    /** Closes whatever a failed open managed to open, then releases the lock. */
    private void closeAfterFailedOpen(Throwable cause) {
        for (SSTableReader table : sstables) {
            try {
                table.close();
            } catch (Throwable e) {
                cause.addSuppressed(e);
            }
        }
        sstables.clear();
        try {
            releaseDirectoryLock();
        } catch (Throwable e) {
            cause.addSuppressed(e);
        }
    }

    private void recoverFromWal() throws IOException {
        Path walPath = dir.resolve(WAL_FILE);
        WriteAheadLog.recover(walPath, (key, value) -> memtable.put(key, value));
        wal = new WriteAheadLog(walPath, config.syncOnWrite);
    }

    private boolean walFlushThresholdReached() {
        if (config.walFlushBytes == 0) {
            return wal.sizeBytes() / 4 >= config.memtableFlushBytes;
        }
        return wal.sizeBytes() >= config.walFlushBytes;
    }

    private void maybeFlush() throws IOException {
        if (memtable.sizeBytes() >= config.memtableFlushBytes || walFlushThresholdReached()) {
            flushMemtable();
        }
    }

    private void flushMemtable() throws IOException {
        if (memtable.isEmpty()) {
            // All accepted writes are already in SSTables. Discard only a failed WAL.
            if (wal.needsRotation()) {
                wal.rotate();
            }
            return;
        }
        long sequence = nextSequence++;
        Path file = sstablePath(sequence);
        SSTableWriter.write(file, memtable.iterator(), memtable.count());
        sstables.add(0, openNewTable(file, sequence));
        memtable = new SkipListMemtable();
        // The flushed SSTable is fsynced, so the WAL covering it can go.
        wal.rotate();
        if (sstables.size() >= config.compactionThreshold) {
            compactAll(Integer.MAX_VALUE);
        }
    }

    private boolean needsCompaction() throws IOException {
        return sstables.size() > 1 || (sstables.size() == 1 && hasTombstone(sstables.get(0)));
    }

    /**
     * Merges every table into one. The old tables are deleted oldest first, so a crash
     * part-way through leaves only the newest of them: a table that still holds an old
     * value always comes with every newer table, including the one whose tombstone hides
     * that value. {@code maxDeletes} below the number of files stops the cleanup there,
     * for {@link #compactAndCrash(int)}. Nothing is merged while an earlier old file is
     * left, because the merge could drop a tombstone that still hides a value in that file.
     */
    private void compactAll(int maxDeletes) throws IOException {
        if (deletePending(Integer.MAX_VALUE) != null) {
            return;
        }
        long sequence = nextSequence++;
        Path outputFile = sstablePath(sequence);
        Compactor.compact(sstables, outputFile);

        SSTableReader compacted = openNewTable(outputFile, sequence);
        List<SSTableReader> old = new ArrayList<>(sstables);
        old.sort(Comparator.comparingLong(SSTableReader::sequence));
        sstables.clear();
        if (compacted.entryCount() > 0) {
            sstables.add(compacted);
        } else {
            // Every key was deleted: an empty table would only cost a file and a lookup.
            old.add(compacted);
        }
        // Listed before closing, so that a failed close cannot make the store forget a file.
        for (SSTableReader table : old) {
            pendingDeletes.addLast(table.path());
        }
        // Close before delete — Windows refuses to delete open files.
        for (SSTableReader table : old) {
            table.close();
        }
        deletePending(maxDeletes);
    }

    /**
     * Deletes up to {@code maxDeletes} listed files, oldest first, and stops at the first
     * one that cannot be deleted.
     *
     * @return why that file could not be deleted, or null
     */
    private IOException deletePending(int maxDeletes) {
        for (int i = 0; i < maxDeletes && !pendingDeletes.isEmpty(); i++) {
            try {
                Files.deleteIfExists(pendingDeletes.peekFirst());
            } catch (IOException e) {
                return e;
            }
            pendingDeletes.removeFirst();
        }
        return null;
    }

    /**
     * Reads the table once without writing anything, so compact() only
     * rewrites a single table when there is a tombstone to drop.
     */
    private static boolean hasTombstone(SSTableReader table) throws IOException {
        try (SSTableReader.DataIterator entries = table.iterator()) {
            while (entries.hasNext()) {
                if (entries.next().isTombstone()) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Opens a table that was just written by a flush or compaction, deleting it if opening
     * fails so a forgotten file cannot bring deleted keys back on a later restart. Not used
     * when opening an existing store, where unreadable files may hold the only copy of data.
     */
    public static SSTableReader openNewTable(Path file, long sequence) throws IOException {
        try {
            return SSTableReader.open(file, sequence);
        } catch (Throwable e) {
            try {
                Files.deleteIfExists(file);
            } catch (Throwable suppressed) {
                if (suppressed != e) {
                    e.addSuppressed(suppressed);
                }
            }
            throw e;
        }
    }

    private Path sstablePath(long sequence) {
        return dir.resolve(String.format(Locale.ROOT, "%s%016d%s", SSTABLE_PREFIX, sequence, SSTABLE_SUFFIX));
    }

    private static long entryBytes(String key, byte[] value) {
        return utf8Length(key) + (value == null ? 0L : value.length) + CACHE_ENTRY_OVERHEAD_BYTES;
    }

    private static long utf8Length(String s) {
        long bytes = 0;
        int len = s.length();
        for (int i = 0; i < len; i++) {
            char c = s.charAt(i);
            if (c < 0x80) {
                bytes += 1;
            } else if (c < 0x800) {
                bytes += 2;
            } else if (Character.isHighSurrogate(c) && i + 1 < len && Character.isLowSurrogate(s.charAt(i + 1))) {
                bytes += 4;
                i++;
            } else {
                bytes += 3;
            }
        }
        return bytes;
    }

    private static byte[] copyValue(byte[] value) {
        return value == null ? null : value.clone();
    }

    private static Entry copyEntry(Entry entry) {
        return new Entry(entry.key(), copyValue(entry.value()));
    }

    private void requireOpen() {
        if (closed) {
            throw new IllegalStateException("engine is closed");
        }
    }

    private static void requireValidKey(String key, String name) {
        if (key == null) {
            throw new IllegalArgumentException(name + " must be non-null");
        }
        int len = key.length();
        for (int i = 0; i < len; i++) {
            char c = key.charAt(i);
            if (Character.isSurrogate(c)) {
                if (!Character.isHighSurrogate(c)
                        || i + 1 >= len
                        || !Character.isLowSurrogate(key.charAt(i + 1))) {
                    throw new IllegalArgumentException(
                            name + " must be valid Unicode (unpaired surrogate at index " + i + ")");
                }
                i++;
            }
        }
    }
}
