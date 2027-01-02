package com.sidhvik.flashkv.engine;

import com.sidhvik.flashkv.cache.LRUCache;
import com.sidhvik.flashkv.compaction.Compactor;
import com.sidhvik.flashkv.compaction.MergedIterator;
import com.sidhvik.flashkv.core.Entry;
import com.sidhvik.flashkv.core.FileSync;
import com.sidhvik.flashkv.core.KVStore;
import com.sidhvik.flashkv.core.SearchResult;
import com.sidhvik.flashkv.memtable.SkipListMemtable;
import com.sidhvik.flashkv.sstable.SSTableReader;
import com.sidhvik.flashkv.sstable.SSTableWriter;
import com.sidhvik.flashkv.wal.WriteAheadLog;

import java.io.IOException;
import java.io.UncheckedIOException;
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
import java.util.function.UnaryOperator;

/**
 * The LSM-tree storage engine that wires every layer together.
 *
 * Write path:  WAL append (durability) -> skip-list memtable (sorted buffer)
 *              -> when full, flush as an immutable SSTable -> when enough
 *              tables pile up, k-way merge compaction collapses them to one.
 *
 * Read path:   LRU cache -> active memtable -> pending memtable -> SSTables, where
 *              each table is guarded by a bloom filter and located via
 *              sparse-index binary search.
 *
 * Flush and compaction write tables on separate threads. Public operations
 * synchronize on the engine, and workers use the same monitor to take work
 * and publish results. Each memtable is covered by its own WAL until durable.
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
    /** Oldest first. Owned by the compaction worker until it stops. */
    private final Deque<Path> pendingDeletes = new ArrayDeque<>();
    private SkipListMemtable memtable = new SkipListMemtable();
    private WriteAheadLog wal;
    private Path walPath;
    private long walGeneration;
    // A pending memtable stops accepting writes as soon as it is handed off.
    private record Pending(SkipListMemtable entries, Path path, WriteAheadLog wal, long walBytes) {}
    private Pending pending;
    private boolean flushing;

    private static final class Compaction {
        final List<SSTableReader> inputs;
        final long sequence;
        final boolean forced;
        IOException failure;

        Compaction(List<SSTableReader> inputs, long sequence, boolean forced) {
            this.inputs = inputs;
            this.sequence = sequence;
            this.forced = forced;
        }
    }
    private Compaction compaction;
    private boolean compactionDue;
    private IOException automaticCompactionFailure;
    private boolean autoCompact = true;

    @FunctionalInterface
    interface BeforeTableOpen {
        void run(Path file, long sequence) throws IOException;
    }

    private final BeforeTableOpen beforeTableOpen;
    private final Thread flushThread;
    private final Thread compactionThread;
    private boolean stopping;
    private int workers;
    private Throwable backgroundFailure;
    private Path damagedLog;
    private FileChannel lockChannel;
    private FileLock dirLock;
    private long nextSequence = 1;
    private boolean closing;
    private boolean closed;

    private LSMEngine(Path dir, Config config, BeforeTableOpen beforeTableOpen) {
        this.dir = dir;
        this.config = config;
        this.cache = new LRUCache<>(config.cacheMaxBytes, LSMEngine::entryBytes);
        this.beforeTableOpen = beforeTableOpen;
        flushThread = new Thread(() -> runWorker(this::runFlushes), "flashkv-flush");
        compactionThread = new Thread(() -> runWorker(this::runCompactions), "flashkv-compaction");
        flushThread.setDaemon(true);
        compactionThread.setDaemon(true);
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
        return open(dir, config, (file, sequence) -> {});
    }

    // Lets tests control the interleaving immediately before the real table open.
    static LSMEngine open(Path dir, Config config, BeforeTableOpen beforeTableOpen) throws IOException {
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
        LSMEngine engine = new LSMEngine(dir, config, beforeTableOpen);
        engine.acquireDirectoryLock();
        try {
            engine.loadSSTables();
            engine.recoverFromWal();
            engine.startWorkers();
        } catch (Throwable e) {
            synchronized (engine) {
                engine.stopWorkers();
                engine.closeResources(e);
            }
            throw e;
        }
        return engine;
    }

    /** Returns the newest damaged log copy made during this open, or null. */
    public synchronized Path damagedLog() {
        return damagedLog;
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
        prepareWrite();
        write(key, copyValue(value));
    }

    @Override
    public synchronized void delete(String key) throws IOException {
        requireOpen();
        requireValidKey(key, "key");
        prepareWrite();
        write(key, null);
    }

    private void write(String key, byte[] value) throws IOException {
        if (wal == null) {
            // Open the new buffer's log only when it receives its first mutation.
            wal = new WriteAheadLog(walPath, config.syncOnWrite);
        }
        wal.append(key, value);
        memtable.put(key, value);
        if (value == null) {
            cache.remove(key);
        } else {
            cache.put(key, value);
        }
        if (pending == null && memtableFull()) {
            handOff();
        }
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
        if (inMemory == null && pending != null) {
            inMemory = pending.entries().get(key);
        }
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
    public synchronized byte[] update(String key, UnaryOperator<byte[]> change) throws IOException {
        requireOpen();
        requireValidKey(key, "key");
        if (change == null) {
            throw new IllegalArgumentException("change must be non-null");
        }
        // Any wait must happen before the callback, to keep the update atomic.
        prepareWrite();
        byte[] updated = change.apply(get(key));
        requireOpen();
        write(key, copyValue(updated));
        return copyValue(updated);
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
            if (pending != null) {
                sources.add(new MergedIterator.Source(
                        pending.entries().rangeIterator(from, to), Long.MAX_VALUE - 1));
            }
            for (SSTableReader table : sstables) {
                sources.add(new MergedIterator.Source(
                        table.rangeIterator(from, to), table.sequence()));
            }
            MergedIterator merged = new MergedIterator(sources, true);
            while (merged.hasNext()) {
                Entry entry = merged.next();
                results.add(copyEntry(entry));
            }
        } catch (UncheckedIOException e) {
            throw e.getCause();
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
        while (compaction != null || flushing) {
            awaitChange();
            requireOpen();
        }
        if (automaticCompactionFailure != null) {
            IOException failure = automaticCompactionFailure;
            automaticCompactionFailure = null;
            throw failure;
        }
        if (!sstables.isEmpty() || !pendingDeletes.isEmpty()) {
            startCompaction(true);
            Compaction requested = compaction;
            while (compaction == requested) {
                awaitChange();
                requireOpen();
            }
            if (requested.failure != null) {
                throw requested.failure;
            }
        }
    }

    public synchronized String stats() throws IOException {
        requireOpen();
        long sstableEntries = 0;
        long sstableBytes = 0;
        for (SSTableReader table : sstables) {
            sstableEntries += table.entryCount();
            sstableBytes += Files.size(table.path());
        }
        int entries = memtable.count();
        long memtableBytes = memtable.sizeBytes();
        long walBytes = activeWalBytes();
        if (pending != null) {
            entries += pending.entries().count();
            memtableBytes += pending.entries().sizeBytes();
            walBytes += pending.walBytes();
        }
        return "memtable: " + entries + " entries / " + memtableBytes + " bytes"
                + " | sstables: " + sstables.size() + " (" + sstableEntries + " entries) / " + sstableBytes + " bytes"
                + " | wal: " + walBytes + " bytes"
                + " | cache: " + cache.size() + " entries / " + cache.weight() + " bytes";
    }

    @Override
    public synchronized void close() throws IOException {
        if (!beginClose()) {
            return;
        }
        Throwable failure = null;
        try {
            checkBackgroundFailure();
            flushMemtable();
            while (compaction != null) {
                awaitChange();
                checkBackgroundFailure();
            }
            failure = automaticCompactionFailure;
        } catch (Throwable e) {
            failure = e;
        } finally {
            finishClose(failure, true);
        }
    }

    private boolean beginClose() {
        while (closing && !closed) {
            awaitChange();
        }
        if (closed) {
            return false;
        }
        closing = true;
        notifyAll();
        return true;
    }

    private void finishClose(Throwable failure, boolean retryDeletes) throws IOException {
        stopWorkers();
        if (retryDeletes) {
            // An old file that remains in use does not make close fail.
            deletePending(Integer.MAX_VALUE);
        }
        failure = closeResources(failure);
        closed = true;
        notifyAll();

        switch (failure) {
            case null -> {}
            case IOException e -> throw e;
            case RuntimeException e -> throw e;
            case Error e -> throw e;
            default -> throw new IOException(failure);
        }
    }

    private Throwable closeResources(Throwable failure) {
        failure = closeResource(wal, failure);
        if (pending != null) {
            failure = closeResource(pending.wal(), failure);
        }
        for (SSTableReader table : sstables) {
            failure = closeResource(table, failure);
        }
        failure = closeResource(dirLock, failure);
        return closeResource(lockChannel, failure);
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
        beginClose();
        autoCompact = false;
        Throwable failure = null;
        try {
            flushMemtable();
            stopWorkers();
            checkBackgroundFailure();
            List<SSTableReader> inputs = List.copyOf(sstables);
            if (deletePending(Integer.MAX_VALUE) == null && needsCompaction(inputs)) {
                IOException mergeFailure = compactAll(inputs, nextSequence++);
                if (mergeFailure != null) {
                    throw mergeFailure;
                }
                deletePending(deletesBeforeCrash);
            }
        } catch (Throwable e) {
            failure = e;
        } finally {
            finishClose(failure, false);
        }
    }

    /**
     * Test hook that simulates a process crash: stops workers and releases file handles
     * without asking them to flush any remaining data. An in-flight job may finish.
     */
    public synchronized void closeAbruptly() throws IOException {
        if (beginClose()) {
            finishClose(null, false);
        }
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

    private void recoverFromWal() throws IOException {
        List<Path> logs = new ArrayList<>();
        Path legacy = dir.resolve(WAL_FILE);
        if (Files.exists(legacy)) {
            logs.add(legacy);
        }
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(dir, "wal-*.log")) {
            for (Path path : stream) {
                if (path.getFileName().toString().matches("wal-[0-9]{16,19}\\.log")) {
                    logs.add(path);
                }
            }
        }
        logs.sort(Comparator.comparingLong(LSMEngine::walGeneration));
        if (logs.size() > 2) {
            throw new IOException("Expected at most two write-ahead logs in " + dir);
        }
        if (logs.size() == 2) {
            Path older = logs.get(0);
            SkipListMemtable recovered = new SkipListMemtable();
            damagedLog = WriteAheadLog.recoverWithBackup(older, recovered::put);
            pending = new Pending(recovered, older, null, Files.size(older));
        }
        walPath = logs.isEmpty() ? legacy : logs.getLast();
        walGeneration = walGeneration(walPath);
        Path activeBackup = WriteAheadLog.recoverWithBackup(walPath, memtable::put);
        if (activeBackup != null) {
            damagedLog = activeBackup;
        }
        wal = new WriteAheadLog(walPath, config.syncOnWrite);
    }

    private static long walGeneration(Path path) {
        String name = path.getFileName().toString();
        return name.equals(WAL_FILE) ? 0 : Long.parseLong(name.substring(4, name.length() - 4));
    }

    private long activeWalBytes() {
        return wal == null ? 0 : wal.sizeBytes();
    }

    private boolean memtableFull() {
        long walBytes = activeWalBytes();
        boolean walFull = config.walFlushBytes == 0
                ? walBytes / 4 >= config.memtableFlushBytes
                : walBytes >= config.walFlushBytes;
        return memtable.sizeBytes() >= config.memtableFlushBytes || walFull;
    }

    private void prepareWrite() throws IOException {
        // A full active buffer may have to wait for the one already being flushed.
        while (pending != null && memtableFull()) {
            awaitChange();
            requireOpen();
        }
        if (memtableFull() && !wal.needsRotation()) {
            handOff();
        }
    }

    private void handOff() {
        pending = new Pending(memtable, walPath, wal, activeWalBytes());
        wal = null;
        walPath = dir.resolve(String.format(Locale.ROOT, "wal-%016d.log", ++walGeneration));
        memtable = new SkipListMemtable();
        notifyAll();
    }

    /** Wait for writes already accepted at entry; newer writes may continue meanwhile. */
    private void flushMemtable() throws IOException {
        SkipListMemtable target = memtable;
        boolean allowClosing = closing;
        while (pending != null && memtable == target) {
            awaitChange();
            checkFlushState(allowClosing);
        }
        if (memtable == target) {
            if (memtable.isEmpty()) {
                if (wal != null && wal.needsRotation()) {
                    wal.rotate();
                }
                return;
            }
            handOff();
        }
        while (pending != null && pending.entries() == target) {
            awaitChange();
            checkFlushState(allowClosing);
        }
    }

    private void checkFlushState(boolean allowClosing) throws IOException {
        if (!allowClosing && closing) {
            throw new IllegalStateException("engine is closed");
        }
        checkBackgroundFailure();
    }

    private synchronized void startWorkers() {
        flushThread.start();
        workers++;
        compactionThread.start();
        workers++;
    }

    private void stopWorkers() {
        stopping = true;
        notifyAll();
        while (workers != 0) {
            awaitChange();
        }
        // The workers have left their final monitor block and will not take this lock again.
        boolean interrupted = Thread.interrupted();
        try {
            for (Thread worker : List.of(flushThread, compactionThread)) {
                while (worker.isAlive()) {
                    try {
                        worker.join();
                    } catch (InterruptedException e) {
                        interrupted = true;
                    }
                }
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @FunctionalInterface
    private interface Worker {
        void run() throws IOException;
    }

    private void runWorker(Worker worker) {
        Throwable failure = null;
        try {
            worker.run();
        } catch (Throwable e) {
            failure = e;
        } finally {
            synchronized (this) {
                if (failure != null && backgroundFailure == null) {
                    backgroundFailure = failure;
                }
                workers--;
                notifyAll();
            }
        }
    }

    private boolean workersStopping() {
        return stopping || backgroundFailure != null;
    }

    /** Wait with the monitor released, preserving the caller's interrupt status. */
    private void awaitChange() {
        boolean interrupted = false;
        try {
            while (true) {
                try {
                    wait();
                    return;
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void runFlushes() throws IOException {
        while (true) {
            Pending work;
            long sequence;
            synchronized (this) {
                while (pending == null && !workersStopping()) {
                    awaitChange();
                }
                if (workersStopping()) {
                    return;
                }
                work = pending;
                sequence = nextSequence++;
                flushing = true;
            }

            SSTableReader table = flushPending(work, sequence);
            synchronized (this) {
                if (table != null) {
                    sstables.addFirst(table);
                    compactionDue = true;
                }
                pending = null;
                flushing = false;
                maybeStartCompaction();
                if (!workersStopping() && memtableFull() && !wal.needsRotation()) {
                    handOff();
                }
                notifyAll();
            }
        }
    }

    private SSTableReader flushPending(Pending work, long sequence) throws IOException {
        SSTableReader table = null;
        if (!work.entries().isEmpty()) {
            Path file = sstablePath(sequence);
            SSTableWriter.write(file, work.entries().iterator(), work.entries().count());
            table = openOutputTable(file, sequence);
        }
        // A later flush or compaction must never get ahead of a recoverable older WAL.
        try {
            if (work.wal() != null) {
                work.wal().close();
            }
            deleteDurably(work.path());
        } catch (Throwable e) {
            closeResource(table, e);
            throw e;
        }
        return table;
    }

    private void maybeStartCompaction() {
        if (autoCompact && compactionDue && compaction == null && !flushing
                && !workersStopping() && automaticCompactionFailure == null
                && sstables.size() >= config.compactionThreshold) {
            startCompaction(false);
        }
    }

    private void startCompaction(boolean forced) {
        // Reserve the generation with the snapshot, before any later flush reserves its own.
        compaction = new Compaction(List.copyOf(sstables), nextSequence++, forced);
        compactionDue = false;
        notifyAll();
    }

    private void runCompactions() throws IOException {
        while (true) {
            Compaction work;
            synchronized (this) {
                while (compaction == null && !workersStopping()) {
                    awaitChange();
                }
                if (workersStopping()) {
                    return;
                }
                work = compaction;
            }
            IOException cleanupFailure = deletePending(Integer.MAX_VALUE);
            IOException mergeFailure = null;
            if (cleanupFailure == null) {
                boolean merge = !work.forced;
                if (work.forced) {
                    try {
                        merge = needsCompaction(work.inputs);
                    } catch (IOException e) {
                        mergeFailure = e;
                    }
                }
                if (merge) {
                    mergeFailure = compactAll(work.inputs, work.sequence);
                    // A successful merge can leave old files queued if the OS holds them open.
                    cleanupFailure = deletePending(Integer.MAX_VALUE);
                }
            }
            synchronized (this) {
                if (work.forced) {
                    work.failure = mergeFailure != null ? mergeFailure : cleanupFailure;
                } else if (mergeFailure != null) {
                    automaticCompactionFailure = mergeFailure;
                }
                compaction = null;
                maybeStartCompaction();
                notifyAll();
            }
        }
    }

    private boolean needsCompaction(List<SSTableReader> inputs) throws IOException {
        return inputs.size() > 1 || (inputs.size() == 1 && hasTombstone(inputs.getFirst()));
    }

    /** Merges a snapshot of published tables and queues its inputs for oldest-first deletion. */
    private IOException compactAll(List<SSTableReader> inputs, long sequence) throws IOException {
        Path outputFile = sstablePath(sequence);
        try {
            Compactor.compact(inputs, outputFile);
        } catch (IOException e) {
            // The inputs are still live. A failed output cleanup makes further writes unsafe.
            if (e.getSuppressed().length != 0) {
                throw e;
            }
            return e;
        }
        SSTableReader compacted = openOutputTable(outputFile, sequence);
        boolean empty = compacted.entryCount() == 0;
        synchronized (this) {
            sstables.removeAll(inputs);
            if (!empty) {
                sstables.add(compacted);
                sstables.sort(Comparator.comparingLong(SSTableReader::sequence).reversed());
            }
        }
        for (SSTableReader input : inputs.reversed()) {
            pendingDeletes.addLast(input.path());
        }
        if (empty) {
            pendingDeletes.addLast(compacted.path());
        }
        // Close readers before deleting their files, especially on Windows.
        Throwable failure = null;
        for (SSTableReader input : inputs) {
            failure = closeResource(input, failure);
        }
        if (empty) {
            failure = closeResource(compacted, failure);
        }
        if (failure != null) {
            throw new IOException("Could not close compaction inputs", failure);
        }
        return null;
    }

    /** Stops at the first deletion failure so newer tombstones remain on disk. */
    private IOException deletePending(int maxDeletes) {
        for (int i = 0; i != maxDeletes && !pendingDeletes.isEmpty(); i++) {
            try {
                deleteDurably(pendingDeletes.getFirst());
            } catch (IOException failure) {
                return failure;
            }
            pendingDeletes.removeFirst();
        }
        return null;
    }

    private void deleteDurably(Path path) throws IOException {
        Files.deleteIfExists(path);
        // Retry the sync even if an earlier attempt unlinked the file before failing.
        FileSync.syncDirectory(dir.toAbsolutePath());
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
        } catch (UncheckedIOException e) {
            throw e.getCause();
        }
        return false;
    }

    private SSTableReader openOutputTable(Path file, long sequence) throws IOException {
        beforeTableOpen.run(file, sequence);
        return openNewTable(file, sequence);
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

    private void requireOpen() throws IOException {
        if (closing) {
            throw new IllegalStateException("engine is closed");
        }
        checkBackgroundFailure();
    }

    private void checkBackgroundFailure() throws IOException {
        if (backgroundFailure != null) {
            String detail = backgroundFailure.getMessage();
            throw new IOException(detail == null ? "Background maintenance failed"
                    : "Background maintenance failed: " + detail, backgroundFailure);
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
