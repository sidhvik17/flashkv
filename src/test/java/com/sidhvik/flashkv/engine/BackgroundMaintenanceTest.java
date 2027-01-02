package com.sidhvik.flashkv.engine;

import com.sidhvik.flashkv.core.Entry;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import static com.sidhvik.flashkv.test.Asserts.assertArrayEquals;
import static com.sidhvik.flashkv.test.Asserts.assertEquals;
import static com.sidhvik.flashkv.test.Asserts.assertNull;
import static com.sidhvik.flashkv.test.Asserts.assertTrue;

public final class BackgroundMaintenanceTest {

    public static void run() throws Exception {
        fullBuffersApplyBackpressureAndReadsSeeBoth();
        flushCanPublishDuringCompaction();
        failedFlushOpenPreservesBothLogs();
        failedCompactionOpenKeepsInputs();
        closeStopsWorkersBeforeUnlocking(false);
        closeStopsWorkersBeforeUnlocking(true);
    }

    private static void fullBuffersApplyBackpressureAndReadsSeeBoth() throws Exception {
        Path dir = Files.createTempDirectory("flashkv-background");
        Gate gate = new Gate();
        LSMEngine.Config config = new LSMEngine.Config();
        config.memtableFlushBytes = 512;
        config.cacheMaxBytes = 1;
        try (LSMEngine engine = LSMEngine.open(dir, config, (file, sequence) -> {
            if (sequence == 1) {
                gate.pause();
            }
        })) {
            try {
                engine.put("pending-only", value(1));
                engine.put("overlap", value(2));
                engine.put("deleted", value(3));
                engine.delete("revived");
                engine.put("pending-filler", new byte[512]);
                gate.awaitEntered();

                engine.put("overlap", value(4));
                engine.delete("deleted");
                engine.put("revived", value(5));
                engine.put("active-filler", new byte[512]);
                assertArrayEquals(value(1), engine.get("pending-only"), "point lookup sees the pending buffer");
                assertArrayEquals(value(4), engine.get("overlap"), "active value wins");
                assertNull(engine.get("deleted"), "active tombstone wins");
                assertArrayEquals(value(5), engine.get("revived"), "active value wins over a pending tombstone");

                List<Entry> scan = engine.scan("a", "z");
                assertEquals(List.of("active-filler", "overlap", "pending-filler", "pending-only", "revived"),
                        scan.stream().map(Entry::key).toList(), "scan combines both memtables with tombstones");
                assertArrayEquals(value(4), scan.get(1).value(), "scan prefers the active buffer");

                FutureTask<Void> writer = new FutureTask<>(() -> {
                    engine.put("after", value(6));
                    return null;
                });
                Thread writing = start(writer, "waiting-writer");
                awaitWaiting(writing, writer);
                assertNull(engine.get("after"), "the waiting writer releases the engine lock");

                CountDownLatch updated = new CountDownLatch(1);
                FutureTask<Void> update = new FutureTask<>(() -> {
                    engine.update("overlap", old -> {
                        updated.countDown();
                        return value(old[0] + 10);
                    });
                    return null;
                });
                Thread updating = start(update, "waiting-update");
                awaitWaiting(updating, update);
                assertEquals(1L, updated.getCount(), "update waits for space before reading or calling back");

                gate.release();
                writer.get(10, TimeUnit.SECONDS);
                update.get(10, TimeUnit.SECONDS);
                assertArrayEquals(value(6), engine.get("after"), "writer resumes after a buffer is freed");
                assertArrayEquals(value(14), engine.get("overlap"), "update uses the latest value");
            } finally {
                gate.release();
            }
        } finally {
            deleteTree(dir);
        }
    }

    private static void flushCanPublishDuringCompaction() throws Exception {
        Path dir = Files.createTempDirectory("flashkv-background");
        Gate gate = new Gate();
        LSMEngine.Config config = new LSMEngine.Config();
        config.compactionThreshold = 3;
        config.cacheMaxBytes = 1;
        try (LSMEngine engine = LSMEngine.open(dir, config, (file, sequence) -> {
            if (sequence == 4) {
                gate.pause();
            }
        })) {
            try {
                engine.put("updated", value(1));
                engine.put("deleted", value(2));
                engine.flush();
                engine.put("kept", value(3));
                engine.flush();
                engine.put("third", value(4));
                engine.flush();
                gate.awaitEntered();

                FutureTask<Void> flush = new FutureTask<>(() -> {
                    engine.put("updated", value(5));
                    engine.delete("deleted");
                    engine.flush();
                    return null;
                });
                start(flush, "concurrent-flush");
                flush.get(10, TimeUnit.SECONDS);
                assertTrue(Files.exists(table(dir, 5)), "flush reserves a newer generation than the merge");
                assertArrayEquals(value(5), engine.get("updated"), "newer table wins before merge publication");

                gate.release();
                // Input deletion follows publication. Check the live table set before reopening.
                awaitDeletion(table(dir, 3));
                assertArrayEquals(value(5), engine.get("updated"), "concurrent flush survives merge publication");
                assertNull(engine.get("deleted"), "concurrent tombstone survives merge publication");
                engine.close();
            } finally {
                gate.release();
            }

            assertEquals(List.of(table(dir, 4), table(dir, 5)), tables(dir),
                    "compaction removes only its inputs and retains the concurrent flush");
            try (LSMEngine reopened = LSMEngine.open(dir, config)) {
                assertArrayEquals(value(5), reopened.get("updated"), "newer flush still wins after restart");
                assertNull(reopened.get("deleted"), "concurrent tombstone still wins after restart");
                assertArrayEquals(value(3), reopened.get("kept"), "merged input survives");
            }
        } finally {
            deleteTree(dir);
        }
    }

    private static void failedFlushOpenPreservesBothLogs() throws Exception {
        Path dir = Files.createTempDirectory("flashkv-background");
        Gate gate = new Gate();
        LSMEngine.Config config = new LSMEngine.Config();
        config.memtableFlushBytes = 512;
        config.syncOnWrite = true;
        try (LSMEngine engine = LSMEngine.open(dir, config, (file, sequence) -> {
            if (sequence == 2) {
                corruptOutput(gate, file);
            }
        })) {
            try {
                engine.put("gone", value(1));
                engine.flush();
                engine.put("gone", value(2));
                engine.put("shared", value(3));
                engine.put("older-only", new byte[512]);
                gate.awaitEntered();
                engine.delete("gone");
                engine.put("shared", value(4));
                engine.put("newer-only", value(5));
            } finally {
                gate.release();
            }
            IOException flushFailure = expectIOException(engine::flush);
            assertTrue(flushFailure.getCause() != null, "flush surfaces the worker's open failure");
            expectIOException(() -> engine.put("rejected", value(6)));
            expectIOException(engine::close);
            assertTrue(!Files.exists(table(dir, 2)), "failed flush open cleans up its output");
            assertEquals(List.of(dir.resolve("wal-0000000000000001.log"),
                            dir.resolve("wal-0000000000000002.log")), logs(dir),
                    "failed flush retains both numbered WALs");
            List<Path> walFiles = logs(dir);
            for (Path log : walFiles) {
                Files.write(log, new byte[]{0, 0, 0}, StandardOpenOption.APPEND);
            }
            byte[] olderWal = Files.readAllBytes(walFiles.getFirst());
            byte[] newerWal = Files.readAllBytes(walFiles.getLast());
            try (LSMEngine reopened = LSMEngine.open(dir, config)) {
                assertArrayEquals(olderWal, Files.readAllBytes(dir.resolve("wal-0000000000000001.log.damaged-1")),
                        "older WAL is backed up before repair");
                assertArrayEquals(newerWal, Files.readAllBytes(reopened.damagedLog()),
                        "recovery reports the newest damaged WAL backup");
                assertNull(reopened.get("gone"), "newer WAL tombstone shadows both older WAL and SSTable");
                assertArrayEquals(value(4), reopened.get("shared"), "newer WAL overwrite wins");
                assertArrayEquals(new byte[512], reopened.get("older-only"), "older WAL is replayed");
                assertArrayEquals(value(5), reopened.get("newer-only"), "newer WAL survives its torn tail");
                assertNull(reopened.get("rejected"), "writes after the failure are rejected");
                reopened.flush();
            }
            try (LSMEngine reopened = LSMEngine.open(dir, config)) {
                assertNull(reopened.get("gone"), "no stale WAL or failed output can resurrect a value");
                assertArrayEquals(value(4), reopened.get("shared"), "recovered data remains durable");
            }
        } finally {
            deleteTree(dir);
        }
    }

    private static void failedCompactionOpenKeepsInputs() throws Exception {
        Path dir = Files.createTempDirectory("flashkv-background");
        Gate gate = new Gate();
        LSMEngine.Config config = new LSMEngine.Config();
        config.compactionThreshold = 2;
        try (LSMEngine engine = LSMEngine.open(dir, config, (file, sequence) -> {
            if (sequence == 3) {
                corruptOutput(gate, file);
            }
        })) {
            try {
                engine.put("deleted", value(1));
                engine.flush();
                engine.delete("deleted");
                engine.put("kept", value(2));
                engine.flush();
                gate.awaitEntered();
            } finally {
                gate.release();
            }
            expectIOException(engine::compact);
            engine.closeAbruptly();
            assertEquals(List.of(table(dir, 1), table(dir, 2)), tables(dir),
                    "failed compaction removes its output and retains both inputs");
            try (LSMEngine reopened = LSMEngine.open(dir, config)) {
                assertNull(reopened.get("deleted"), "the retained tombstone still shadows its value");
                assertArrayEquals(value(2), reopened.get("kept"), "the retained input still has its live value");
            }
        } finally {
            deleteTree(dir);
        }
    }

    private static void closeStopsWorkersBeforeUnlocking(boolean abrupt) throws Exception {
        Path dir = Files.createTempDirectory("flashkv-background");
        Gate gate = new Gate();
        LSMEngine.Config config = new LSMEngine.Config();
        config.memtableFlushBytes = 512;
        try (LSMEngine engine = LSMEngine.open(dir, config, (file, sequence) -> {
            if (sequence == 1) {
                gate.pause();
            }
        })) {
            try {
                engine.put("pending", new byte[512]);
                gate.awaitEntered();
                engine.put("active", value(1));
                FutureTask<Void> close = new FutureTask<>(() -> {
                    if (abrupt) {
                        engine.closeAbruptly();
                    } else {
                        engine.close();
                    }
                    return null;
                });
                Thread closing = start(close, "waiting-close");
                awaitWaiting(closing, close);
                expectIOException(() -> LSMEngine.open(dir).close());
                gate.release();
                close.get(10, TimeUnit.SECONDS);
            } finally {
                gate.release();
            }
            try (LSMEngine reopened = LSMEngine.open(dir, config)) {
                assertEquals(abrupt ? 1 : 2, tables(dir).size(), "only normal close flushes the active buffer");
                assertArrayEquals(value(1), reopened.get("active"), "active data survives reopen");
                assertArrayEquals(new byte[512], reopened.get("pending"), "the in-flight flush completed");
            }
        } finally {
            deleteTree(dir);
        }
    }

    private static void corruptOutput(Gate gate, Path file) throws IOException {
        gate.pause();
        Files.write(file, new byte[0], StandardOpenOption.TRUNCATE_EXISTING);
    }

    private static void awaitDeletion(Path file) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!Files.notExists(file) && System.nanoTime() < deadline) {
            Thread.sleep(1);
        }
        assertTrue(Files.notExists(file), "compaction reached input cleanup");
    }

    private static Path table(Path dir, long sequence) {
        return dir.resolve(String.format(Locale.ROOT, "sstable-%016d.db", sequence));
    }

    private static List<Path> tables(Path dir) throws IOException {
        try (var paths = Files.list(dir)) {
            return paths.filter(path -> path.toString().endsWith(".db")).sorted().toList();
        }
    }

    private static List<Path> logs(Path dir) throws IOException {
        try (var paths = Files.list(dir)) {
            return paths.filter(path -> path.toString().endsWith(".log")).sorted().toList();
        }
    }

    private static void deleteTree(Path dir) throws IOException {
        try (var paths = Files.walk(dir)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(path);
            }
        }
    }

    private static byte[] value(int n) {
        return new byte[]{(byte) n};
    }

    private static Thread start(FutureTask<Void> task, String name) {
        Thread thread = new Thread(task, name);
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    // The gated worker cannot finish. State confirms the caller actually reached its monitor wait.
    private static void awaitWaiting(Thread thread, FutureTask<Void> task) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (thread.getState() != Thread.State.WAITING && !task.isDone()
                && System.nanoTime() < deadline) {
            Thread.yield();
        }
        if (task.isDone()) {
            task.get();
            throw new AssertionError(thread.getName() + " returned before the worker was released");
        }
        assertEquals(Thread.State.WAITING, thread.getState(), thread.getName() + " waits for the worker");
    }

    @FunctionalInterface
    private interface IOAction {
        void run() throws IOException;
    }

    private static IOException expectIOException(IOAction action) throws IOException {
        try {
            action.run();
        } catch (IOException expected) {
            return expected;
        }
        throw new AssertionError("expected an IOException");
    }

    private static final class Gate {
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);

        void pause() throws IOException {
            entered.countDown();
            try {
                if (!released.await(10, TimeUnit.SECONDS)) {
                    throw new IOException("test did not release gated worker");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException(e);
            }
        }

        void awaitEntered() throws InterruptedException {
            assertTrue(entered.await(10, TimeUnit.SECONDS), "worker reached the table opener");
        }

        void release() {
            released.countDown();
        }
    }

    private BackgroundMaintenanceTest() {}
}
