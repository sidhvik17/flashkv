package com.sidhvik.flashkv.test;

import com.sidhvik.flashkv.engine.LSMEngine;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static com.sidhvik.flashkv.test.Asserts.*;

public final class ConcurrencyTest {

    private static final long TIMEOUT_MS = 10_000;

    private static final ThreadMXBean THREADS =
            ManagementFactory.getThreadMXBean();

    @FunctionalInterface
    private interface Operation {
        void run(LSMEngine engine) throws Exception;
    }

    public static void run() throws Exception {
        assertBlocks("put",
                engine -> engine.put("key", new byte[]{1}));

        assertBlocks("get",
                engine -> engine.get("key"));

        assertBlocks("delete",
                engine -> engine.delete("key"));

        assertBlocks("scan",
                engine -> engine.scan("a", "z"));

        assertBlocks("iterator",
                engine -> engine.iterator("a", "z").close());

        assertBlocks("flush", LSMEngine::flush);

        assertBlocks("compact", LSMEngine::compact);

        assertBlocks("stats", LSMEngine::stats);

        assertBlocks("close", LSMEngine::close);

        verifyWorkerException();
    }

    private static void verifyWorkerException() throws Exception {
        try {
            assertBlocks("get(null)", engine -> engine.get(null));
        } catch (AssertionError error) {
            assertTrue(
                    error.getCause() instanceof IllegalArgumentException,
                    "get(null): worker exception was not propagated");

            assertTrue(
                    error.getMessage().contains("get(null)"),
                    "Worker failure must identify the operation");

            return;
        }

        throw new AssertionError(
                "get(null): worker exception was silently ignored");
    }

    private static void assertBlocks(
            String method, Operation operation) throws Exception {

        Path dir = Files.createTempDirectory(
                "flashkv-monitor-" + method + "-");

        AtomicBoolean cleanupSafe = new AtomicBoolean(true);

        try {
            LSMEngine engine = LSMEngine.open(dir);

            try (AutoCloseable cleanup = () -> {
                if (cleanupSafe.get()) {
                    engine.close();
                }
            }) {

                CountDownLatch started = new CountDownLatch(1);
                CountDownLatch finished = new CountDownLatch(1);

                AtomicReference<Throwable> failure =
                        new AtomicReference<>();

                Thread worker = new Thread(() -> {
                    started.countDown();

                    try {
                        operation.run(engine);
                    } catch (Throwable error) {
                        failure.set(error);
                    } finally {
                        finished.countDown();
                    }
                }, "monitor-test-" + method);

                worker.setDaemon(true);

                boolean blocked = false;
                long ownerId = Thread.currentThread().threadId();

                try {
                    synchronized (engine) {
                        cleanupSafe.set(false);
                        worker.start();

                        assertTrue(
                                started.await(
                                        TIMEOUT_MS,
                                        TimeUnit.MILLISECONDS),
                                method + ": worker did not start");

                        long deadline = System.nanoTime()
                                + TimeUnit.MILLISECONDS.toNanos(
                                        TIMEOUT_MS);

                        while (System.nanoTime() < deadline) {

                            if (finished.getCount() == 0) {
                                break;
                            }

                            ThreadInfo info = THREADS.getThreadInfo(
                                    worker.threadId());

                            if (info != null
                                    && info.getThreadState()
                                        == Thread.State.BLOCKED
                                    && info.getLockOwnerId() == ownerId
                                    && info.getLockInfo() != null
                                    && info.getLockInfo()
                                        .getIdentityHashCode()
                                        == System.identityHashCode(engine)
                                    && info.getLockInfo()
                                        .getClassName()
                                        .equals(engine.getClass().getName())) {

                                blocked = true;
                                break;
                            }

                            Thread.yield();
                        }
                    }
                } finally {
                    boolean completed = finished.await(
                            TIMEOUT_MS, TimeUnit.MILLISECONDS);

                    cleanupSafe.set(completed);

                    assertTrue(completed,
                            method + ": worker did not finish");
                }

                if (failure.get() != null) {
                    throw new AssertionError(
                            method + ": worker threw an exception",
                            failure.get());
                }

                assertTrue(blocked,
                        method + ": did not block on the engine monitor");

            }
        } finally {
            if (cleanupSafe.get()) {
                try (Stream<Path> paths = Files.walk(dir)) {
                    for (Path path : paths
                            .sorted(Comparator.reverseOrder()).toList()) {
                        Files.deleteIfExists(path);
                    }
                }
            }
        }
    }

    private ConcurrencyTest() {
    }
}
