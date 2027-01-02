package com.sidhvik.flashkv.test;

import com.sidhvik.flashkv.compaction.MergedIterator;
import com.sidhvik.flashkv.core.Entry;
import com.sidhvik.flashkv.core.EntryIterator;
import com.sidhvik.flashkv.engine.LSMEngine;
import com.sidhvik.flashkv.sstable.SSTableWriter;

import java.io.IOException;
import java.io.SyncFailedException;
import java.io.UncheckedIOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static com.sidhvik.flashkv.test.Asserts.*;

public final class EngineTest {

    public static void run() throws Exception {
        basicPutGetDelete();
        updateCountsFromSeveralThreads();
        putFromAnotherThreadWaitsForUpdate();
        updateGetsNullForAMissingKey();
        updateReturningNullDeletesTheKey();
        updateThatThrowsLeavesTheValueAsItWas();
        updateRejectsNullArguments();
        callerMutatingTheValueUpdateReturnsDoesNotChangeStore();
        callerMutatingPutValueDoesNotChangeStore();
        callerMutatingGetValueDoesNotChangeStore();
        callerMutatingScanValueDoesNotChangeStore();
        reopenedTableGetReturnsDefensiveCopy();
        reopenedMemtableGetReturnsDefensiveCopy();
        walRecoveryAfterReopen();
        syncOnWriteSurvivesRotationAndReopen();
        flushRecoversAfterFailedFirstWrite();
        writesSurviveTornWalRecovery();
        deletedKeyStaysDeletedAfterCrash();
        recoveryKeepsOnlyCompleteWalRecords();
        flushedDataSurvivesReopen();
        walRecoveryKeepsNewestWriteAfterCrash();
        overwriteAfterCompactionAndReopenWins();
        deleteShadowsOlderSSTable();
        compactionShrinksTablesAndKeepsData();
        compactionReducesSSTableBytes();
        statsReportsWalBytes();
        compactingSingleTableDropsTombstones();
        compactionKeepsNoEmptyTable();
        compactionLeavesNoOldValueOnDisk();
        compactAndCrashWritesTheMemtableFirst();
        compactingCleanSingleTableLeavesItAlone();
        scanMergesAllLayers();
        iteratorEmptyAndBoundaryCases();
        iteratorMergesOverlappingLayersAndTombstones();
        iteratorCopiesValuesSafely();
        iteratorSeesSnapshotAcrossWritesFlushAndCompaction();
        mergedIteratorIsLazyAndClosesOnError();
        iteratorRejectsInvalidBoundsAndClosedEngine();
        directoryLockRejectsSecondEngine();
        failedCloseReleasesLockAndRecoversData();
        openRejectsInvalidConfigBeforeCreatingDirectory();
        openAcceptsMinimumConfig();
        changingConfigAfterOpenDoesNotAffectStore();
        configCopyCopiesAllFields();
        getRejectsNullKey();
        deleteRejectsNullKey();
        scanRejectsNullBounds();
        crashDuringCompactionCleanupKeepsDeletedKeysDeleted();
        crashWhileRemovingAnEmptyCompactionKeepsEverythingDeleted();
        strayFileWithATableLikeNameIsIgnored();
        failedOpenReleasesTheLockAndEveryTable();
        failedOpenAfterTheTablesLoadReleasesEverything();
        tableNamesAndCommandsDoNotDependOnTheComputersLanguage();
        otherDigitsCopyOfAPlainTableIsLeftAlone();
        signedTableNameIsOpenedWithoutRenaming();
        repeatedOverwritesKeepWalBounded();
        explicitWalLimitTriggersFlush();
        defaultWalLimitPreservesMemtableFlushBehaviour();
        oversizedWalFlushesOnNextWrite();
        putRejectsInvalidUnicodeKey();
        getRejectsInvalidUnicodeKey();
        deleteRejectsInvalidUnicodeKey();
        scanRejectsInvalidUnicodeBounds();
        validSurrogatePairsWorkAcrossFlush();
        keysUseStringOrderAcrossCompaction();
        tableLeftHalfWrittenByACrashIsRemovedOnOpen();
        flushAndCompactionLeaveNoTemporaryFile();
        failedTableWriteLeavesNoFile();
        damagedTableWithItsFinalNameStillFails();
        failedNewTableOpenDeletesFile();
        flushWorksWhileTheThreadIsInterrupted();
        cacheRespectsByteLimitAndEvictsMultipleSmallEntries();
        cacheCountsReplacedLargerValueAndMultibyteKeys();
        defaultCacheLimitBoundsLargeValues();
    }

    private static void failedCloseReleasesLockAndRecoversData() throws IOException {
        Path dir = tempDir();
        Path blocker = dir.resolve(String.format(Locale.ROOT, "sstable-%016d.db", 1));
        byte[] value = "v".getBytes(StandardCharsets.UTF_8);

        try (LSMEngine engine = LSMEngine.open(dir)) {
            engine.put("k", value);

            // A directory at the first SSTable path makes the flush fail.
            Files.createDirectory(blocker);
            try {
                engine.close();
                throw new AssertionError("close must report the flush failure");
            } catch (IOException expected) {
                assertTrue(expected.getMessage() != null
                                && expected.getMessage().contains(blocker.getFileName().toString()),
                        "close must preserve the SSTable write error");
            }
            Files.delete(blocker);

            // Reopen first: retrying close could hide a leaked lock.
            try (LSMEngine reopened = LSMEngine.open(dir)) {
                assertArrayEquals(value, reopened.get("k"),
                        "data must survive a failed close");

                try {
                    engine.get("k");
                    throw new AssertionError("the old engine must be closed");
                } catch (IllegalStateException expected) {
                    // The failed close still closed the engine.
                }

                engine.close();
                assertEquals(0L, tableCount(dir),
                        "a second close must not retry the flush");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void directoryLockRejectsSecondEngine() throws IOException {
        Path dir = tempDir();
        try (LSMEngine first = LSMEngine.open(dir)) {
            boolean rejected = false;
            try {
                LSMEngine.open(dir).close();
            } catch (IOException expected) {
                rejected = true;
            }
            assertTrue(rejected, "second engine on the same directory must be rejected");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void basicPutGetDelete() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            for (int i = 0; i < 100; i++) {
                engine.put(key(i), value(i));
            }
            for (int i = 0; i < 100; i++) {
                assertArrayEquals(value(i), engine.get(key(i)), "read back " + key(i));
            }

            engine.put(key(5), "overwritten".getBytes(StandardCharsets.UTF_8));
            assertArrayEquals("overwritten".getBytes(StandardCharsets.UTF_8),
                    engine.get(key(5)), "overwrite wins");

            engine.delete(key(6));
            assertNull(engine.get(key(6)), "deleted key gone");
            assertNull(engine.get("never-written"), "absent key null");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void updateCountsFromSeveralThreads() throws Exception {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            engine.put("home", "0".getBytes(StandardCharsets.UTF_8));

            int threads = 4;
            int viewsPerThread = 2_000;
            CountDownLatch start = new CountDownLatch(1);
            List<Throwable> failures = Collections.synchronizedList(new ArrayList<>());
            List<Thread> workers = new ArrayList<>();

            for (int t = 0; t < threads; t++) {
                Thread worker = new Thread(() -> {
                    try {
                        start.await();
                        for (int i = 0; i < viewsPerThread; i++) {
                            engine.update("home", old -> {
                                long views = old == null ? 0 : Long.parseLong(new String(old, StandardCharsets.UTF_8));
                                return Long.toString(views + 1).getBytes(StandardCharsets.UTF_8);
                            });
                        }
                    } catch (Throwable e) {
                        failures.add(e);
                    }
                });
                workers.add(worker);
                worker.start();
            }

            start.countDown();
            for (Thread worker : workers) {
                worker.join(60_000);
                assertTrue(!worker.isAlive(), "every counting thread finished");
            }
            assertTrue(failures.isEmpty(), "no counting thread failed: " + failures);

            long total = Long.parseLong(new String(engine.get("home"), StandardCharsets.UTF_8));
            assertEquals((long) threads * viewsPerThread, total, "every view counted exactly once");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void putFromAnotherThreadWaitsForUpdate() throws Exception {
        Path dir = tempDir();
        byte[] one = "1".getBytes(StandardCharsets.UTF_8);
        byte[] two = "2".getBytes(StandardCharsets.UTF_8);
        byte[] three = "3".getBytes(StandardCharsets.UTF_8);
        try (LSMEngine engine = LSMEngine.open(dir)) {
            engine.put("counter", one);

            CountDownLatch putStarted = new CountDownLatch(1);
            AtomicReference<String> seenByTheFunction = new AtomicReference<>();
            Thread other = new Thread(() -> {
                try {
                    putStarted.await();
                    engine.put("counter", two);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            });
            other.start();

            byte[] returned = engine.update("counter", old -> {
                putStarted.countDown();
                try {
                    // Give the other thread every chance to write between the read and the write.
                    Thread.sleep(200);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                try {
                    seenByTheFunction.set(new String(engine.get("counter"), StandardCharsets.UTF_8));
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
                return three;
            });

            other.join(10_000);
            assertTrue(!other.isAlive(), "the put from the other thread finished");
            assertEquals("1", seenByTheFunction.get(), "the put from the other thread waited for update");
            assertArrayEquals(three, returned, "update returns what it stored");
            assertArrayEquals(two, engine.get("counter"), "the put from the other thread is not lost");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void updateGetsNullForAMissingKey() throws IOException {
        Path dir = tempDir();
        byte[] created = "created".getBytes(StandardCharsets.UTF_8);
        try (LSMEngine engine = LSMEngine.open(dir)) {
            byte[] returned = engine.update("absent", old -> {
                assertNull(old, "the function gets null for a missing key");
                return created;
            });

            assertArrayEquals(created, returned, "update returns the value it stored");
            assertArrayEquals(created, engine.get("absent"), "the key now holds what the function returned");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void updateReturningNullDeletesTheKey() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            engine.put("k", "v".getBytes(StandardCharsets.UTF_8));

            byte[] returned = engine.update("k", old -> null);

            assertNull(returned, "update returns null when the function deletes the key");
            assertNull(engine.get("k"), "the key is gone");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void updateThatThrowsLeavesTheValueAsItWas() throws IOException {
        Path dir = tempDir();
        byte[] original = "original".getBytes(StandardCharsets.UTF_8);
        try (LSMEngine engine = LSMEngine.open(dir)) {
            engine.put("k", original);

            try {
                engine.update("k", old -> {
                    Arrays.fill(old, (byte) 'x');
                    throw new IllegalStateException("the change failed");
                });
                assertTrue(false, "the failure of the function reaches the caller");
            } catch (IllegalStateException expected) {
                // The function's own failure, unchanged.
            }

            assertArrayEquals(original, engine.get("k"), "a failed change leaves the stored value alone");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void updateRejectsNullArguments() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            engine.put("k", "v".getBytes(StandardCharsets.UTF_8));

            assertRejectsIllegalArg(() -> engine.update(null, old -> old), "key", "update(null, change)");
            assertRejectsIllegalArg(() -> engine.update("k", null), "change", "update(key, null)");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void callerMutatingTheValueUpdateReturnsDoesNotChangeStore() throws IOException {
        Path dir = tempDir();
        byte[] stored = "stored".getBytes(StandardCharsets.UTF_8);
        try (LSMEngine engine = LSMEngine.open(dir)) {
            engine.put("k", stored);

            byte[] returned = engine.update("k", old -> "changed".getBytes(StandardCharsets.UTF_8));
            returned[0] = (byte) 'X';

            assertArrayEquals("changed".getBytes(StandardCharsets.UTF_8), engine.get("k"),
                    "changing the array update returned does not change the store");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void callerMutatingPutValueDoesNotChangeStore() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            byte[] value = "one".getBytes(StandardCharsets.UTF_8);
            engine.put("a", value);
            value[0] = 'X';

            assertArrayEquals("one".getBytes(StandardCharsets.UTF_8),
                    engine.get("a"),
                    "mutating put input must not change cached value");

            List<Entry> scanned = engine.scan("a", "z");
            assertEquals(1, scanned.size(), "scan returns one entry after put");
            assertArrayEquals("one".getBytes(StandardCharsets.UTF_8),
                    scanned.get(0).value(),
                    "mutating put input must not change memtable value");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void callerMutatingGetValueDoesNotChangeStore() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            engine.put("a", "one".getBytes(StandardCharsets.UTF_8));

            byte[] first = engine.get("a");
            first[0] = 'Y';

            assertArrayEquals("one".getBytes(StandardCharsets.UTF_8),
                    engine.get("a"), "mutating get result must not change cached value");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void callerMutatingScanValueDoesNotChangeStore() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            engine.put("a", "one".getBytes(StandardCharsets.UTF_8));

            List<Entry> firstScan = engine.scan("a", "z");
            assertEquals(1, firstScan.size(), "scan returns one entry");
            firstScan.get(0).value()[0] = 'Y';

            List<Entry> secondScan = engine.scan("a", "z");
            assertEquals(1, secondScan.size(), "second scan returns one entry");
            assertArrayEquals("one".getBytes(StandardCharsets.UTF_8),
                    secondScan.get(0).value(),
                    "mutating scan result must not change stored value");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void reopenedTableGetReturnsDefensiveCopy() throws IOException {
        Path dir = tempDir();
        try {
            try (LSMEngine engine = LSMEngine.open(dir)) {
                engine.put("a", "one".getBytes(StandardCharsets.UTF_8));
                engine.flush();
            }

            try (LSMEngine reopened = LSMEngine.open(dir)) {
                byte[] tableValue = reopened.get("a");
                tableValue[0] = 'Y';

                assertArrayEquals("one".getBytes(StandardCharsets.UTF_8),
                        reopened.get("a"), "mutating SSTable get result must not change cache or store");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void reopenedMemtableGetReturnsDefensiveCopy() throws IOException {
        Path dir = tempDir();
        try {
            LSMEngine engine = LSMEngine.open(dir);
            engine.put("a", "one".getBytes(StandardCharsets.UTF_8));
            engine.closeAbruptly();

            try (LSMEngine reopened = LSMEngine.open(dir)) {
                byte[] memtableValue = reopened.get("a");
                memtableValue[0] = 'Y';

                assertArrayEquals("one".getBytes(StandardCharsets.UTF_8),
                        reopened.get("a"),
                        "mutating WAL-recovered memtable get result must not change store");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void flushRecoversAfterFailedFirstWrite() throws IOException {
        String os = System.getProperty("os.name");
        boolean linux = os.equals("Linux");
        if (!linux && !os.startsWith("Windows")) {
            return;
        }

        Path dir = tempDir();
        try {
            Path log = dir.resolve("wal.log");
            LSMEngine.Config config = new LSMEngine.Config();
            if (linux) {
                // The null device accepts writes but rejects sync.
                Files.createSymbolicLink(log, Path.of("/dev/null"));
                config.syncOnWrite = true;
            }
            try (LSMEngine engine = LSMEngine.open(dir, config)) {
                if (linux) {
                    try {
                        engine.put("first", value(1));
                        throw new AssertionError("sync on the null device succeeded");
                    } catch (SyncFailedException expected) {
                        // The failed put left the memtable empty.
                    }
                } else {
                    // Windows enforces the lock against writes from other handles.
                    try (FileChannel other = FileChannel.open(log, StandardOpenOption.WRITE);
                         FileLock lock = other.lock()) {
                        try {
                            engine.put("first", value(1));
                            throw new AssertionError("write to locked WAL succeeded");
                        } catch (IOException expected) {
                            // Release the lock before flushing.
                        }
                    }
                }

                try {
                    engine.put("blocked", value(2));
                    throw new AssertionError("write after failure succeeded");
                } catch (IOException e) {
                    assertTrue(e.getMessage().contains("flush()"), "error explains how to recover");
                }
                engine.flush();
                engine.put("later", value(3));
                engine.closeAbruptly();
            }
            try (LSMEngine reopened = LSMEngine.open(dir)) {
                assertNull(reopened.get("first"), "discard failed write");
                assertNull(reopened.get("blocked"), "discard blocked write");
                assertArrayEquals(value(3), reopened.get("later"), "write after flush survives a crash");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void syncOnWriteSurvivesRotationAndReopen() throws IOException {
        LSMEngine.Config config = new LSMEngine.Config();
        assertTrue(!config.syncOnWrite, "WAL sync is opt-in");
        config.syncOnWrite = true;
        Path dir = tempDir();
        try {
            LSMEngine engine = LSMEngine.open(dir, config);
            try {
                engine.put("old", value(1));
                engine.flush();
                // Both mutations must use the new WAL descriptor after rotation.
                engine.delete("old");
                engine.put("new", value(2));
            } finally {
                engine.closeAbruptly();
            }

            try (LSMEngine reopened = LSMEngine.open(dir, config)) {
                assertNull(reopened.get("old"), "synced tombstone shadows the flushed value");
                assertArrayEquals(value(2), reopened.get("new"), "synced put survives reopen");
                reopened.put("later", value(3));
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void walRecoveryAfterReopen() throws IOException {
        Path dir = tempDir();
        try {
            // Large flush threshold: nothing hits disk except the WAL.
            LSMEngine.Config config = new LSMEngine.Config();
            config.memtableFlushBytes = 64L << 20;

            LSMEngine engine = LSMEngine.open(dir, config);
            engine.put("crash-key", "crash-value".getBytes(StandardCharsets.UTF_8));
            engine.delete("crash-deleted");
            // Simulate a crash: no flush, no WAL rotation — the only copy of
            // the data is the WAL.
            engine.closeAbruptly();
            try (LSMEngine reopened = LSMEngine.open(dir, config)) {
                assertArrayEquals("crash-value".getBytes(StandardCharsets.UTF_8),
                        reopened.get("crash-key"), "WAL replay restores put");
                assertNull(reopened.get("crash-deleted"), "WAL replay restores tombstone");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void deletedKeyStaysDeletedAfterCrash() throws IOException {
        Path dir = tempDir();
        try {
            LSMEngine.Config config = new LSMEngine.Config();
            config.memtableFlushBytes = 64L << 20;

            byte[] liveValue = "live-value".getBytes(StandardCharsets.UTF_8);

            try (LSMEngine engine = LSMEngine.open(dir, config)) {
                engine.put("crash-key", "crash-value".getBytes(StandardCharsets.UTF_8));
                engine.put("live-key", liveValue);
                engine.flush();
                engine.delete("crash-key");
                engine.closeAbruptly();
            }

            try (LSMEngine reopened = LSMEngine.open(dir, config)) {
                List<Entry> results = reopened.scan("a", "z");

                assertEquals(1, results.size(),
                        "scan must return exactly one live key");
                assertEquals("live-key", results.get(0).key(),
                        "scan must exclude the deleted key");
                assertArrayEquals(liveValue, results.get(0).value(),
                        "scan must preserve the live value");

                assertNull(reopened.get("crash-key"),
                        "deleted key stays deleted after crash");
                assertArrayEquals(liveValue, reopened.get("live-key"),
                        "live key survives the crash");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void writesSurviveTornWalRecovery() throws IOException {
        Path dir = tempDir();
        try {
            LSMEngine engine = LSMEngine.open(dir);
            engine.put("before", value(1));
            engine.closeAbruptly();
            Files.write(dir.resolve("wal.log"), new byte[]{0, 0, 0, 20, 1, 2, 3}, StandardOpenOption.APPEND);

            engine = LSMEngine.open(dir);
            engine.put("after", value(2));
            engine.closeAbruptly();

            try (LSMEngine reopened = LSMEngine.open(dir)) {
                assertArrayEquals(value(1), reopened.get("before"), "original write survives");
                assertArrayEquals(value(2), reopened.get("after"), "write after torn record survives");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void recoveryKeepsOnlyCompleteWalRecords() throws IOException {
        Path dir = tempDir();
        try {
            Path path = dir.resolve("wal.log");
            LSMEngine engine = LSMEngine.open(dir);
            engine.put("é", value(1));
            engine.delete("deleted");
            byte[] prefix = Files.readAllBytes(path);
            engine.put("last", new byte[]{42});
            engine.closeAbruptly();
            byte[] intact = Files.readAllBytes(path);

            checkWalRecovery(dir, intact, intact, "clean log");
            checkWalRecovery(dir, new byte[0], new byte[0], "empty log");
            checkWalRecovery(dir, new byte[]{0, 0}, new byte[0], "torn first record");
            for (int end = prefix.length + 1; end < intact.length; end++) {
                checkWalRecovery(dir, Arrays.copyOf(intact, end), prefix, "torn record at " + end);
            }
            intact[intact.length - 1] ^= 1;
            checkWalRecovery(dir, intact, prefix, "bad checksum");
            intact[intact.length - 1] ^= 1; // restore the checksum before damaging the length
            intact[prefix.length] = -1;
            checkWalRecovery(dir, intact, prefix, "invalid length");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void checkWalRecovery(Path dir, byte[] input, byte[] expected, String message) throws IOException {
        Path path = dir.resolve("wal.log");
        Files.write(path, input);
        LSMEngine.open(dir).closeAbruptly();
        assertArrayEquals(expected, Files.readAllBytes(path), message);
    }

    private static void flushedDataSurvivesReopen() throws IOException {
        Path dir = tempDir();
        try {
            try (LSMEngine engine = LSMEngine.open(dir)) {
                for (int i = 0; i < 500; i++) {
                    engine.put(key(i), value(i));
                }
                engine.flush();
            }
            try (LSMEngine engine = LSMEngine.open(dir)) {
                for (int i = 0; i < 500; i++) {
                    assertArrayEquals(value(i), engine.get(key(i)), "sstable read after reopen " + i);
                }
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void walRecoveryKeepsNewestWriteAfterCrash() throws IOException {
        Path dir = tempDir();
        try {
            LSMEngine engine = LSMEngine.open(dir);
            engine.put("a", "1".getBytes(StandardCharsets.UTF_8));
            engine.delete("a");
            engine.put("b", "1".getBytes(StandardCharsets.UTF_8));
            engine.delete("b");
            engine.put("b", "2".getBytes(StandardCharsets.UTF_8));
            engine.closeAbruptly();

            try (LSMEngine reopened = LSMEngine.open(dir)) {
                assertNull(reopened.get("a"), "deleted key stays deleted after WAL recovery");
                assertArrayEquals("2".getBytes(StandardCharsets.UTF_8),
                        reopened.get("b"), "put after delete wins after WAL recovery");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void overwriteAfterCompactionAndReopenWins() throws IOException {
        Path dir = tempDir();
        try {
            try (LSMEngine engine = LSMEngine.open(dir)) {
                engine.put("k", "old".getBytes(StandardCharsets.UTF_8));
                engine.flush();
                engine.put("other", "1".getBytes(StandardCharsets.UTF_8));
                engine.flush();
                engine.compact();
            }
            try (LSMEngine engine = LSMEngine.open(dir)) {
                engine.put("k", "new".getBytes(StandardCharsets.UTF_8));
            }
            try (LSMEngine engine = LSMEngine.open(dir)) {
                assertArrayEquals("new".getBytes(StandardCharsets.UTF_8),
                        engine.get("k"), "overwrite after compaction and reopen wins");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void deleteShadowsOlderSSTable() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            engine.put("shadowed", "alive".getBytes(StandardCharsets.UTF_8));
            engine.flush();               // value now lives in an SSTable
            engine.delete("shadowed");
            engine.flush();               // tombstone lives in a NEWER SSTable
            assertNull(engine.get("shadowed"), "tombstone in newer table shadows older value");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void compactionShrinksTablesAndKeepsData() throws IOException {
        Path dir = tempDir();
        try {
            LSMEngine.Config config = new LSMEngine.Config();
            config.memtableFlushBytes = 8 * 1024; // tiny: force many flushes
            config.compactionThreshold = 3;

            try (LSMEngine engine = LSMEngine.open(dir, config)) {
                for (int i = 0; i < 2000; i++) {
                    engine.put(key(i), value(i));
                }
                engine.delete(key(0));
                engine.flush();
                engine.compact();

                try (Stream<Path> files = Files.list(dir)) {
                    long tableCount = files
                            .filter(p -> p.getFileName().toString().startsWith("sstable-"))
                            .count();
                    assertEquals(1L, tableCount, "compaction leaves exactly one table");
                }
                assertNull(engine.get(key(0)), "tombstone dropped but key stays deleted");
                for (int i = 1; i < 2000; i++) {
                    assertArrayEquals(value(i), engine.get(key(i)), "data intact after compaction " + i);
                }
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void compactionReducesSSTableBytes() throws IOException {
        Path dir = tempDir();

        try (LSMEngine engine = LSMEngine.open(dir)) {
            for (int i = 0; i < 2; i++) {
                for (int j = 0; j < 2000; j++) {
                    engine.put(key(j), value(i + j));
                }
                engine.flush();
            }
            long bytesBefore = extractSSTableBytes(engine.stats());
            engine.compact();
            long bytesAfter = extractSSTableBytes(engine.stats());

            assertTrue(bytesBefore > bytesAfter,
                    "Compaction should reduce the total SSTable size");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void statsReportsWalBytes() throws IOException {
        Path dir = tempDir();

        try (LSMEngine engine = LSMEngine.open(dir)) {

            assertTrue(engine.stats().contains("wal: 0 bytes"), "WAL should be empty initially");

            engine.put(key(1), value(1));
            long expectedBytes = Files.size(dir.resolve("wal.log"));
            assertTrue(expectedBytes>0,"WAL should contain data after put");
            assertTrue(engine.stats().contains("wal: "+expectedBytes+" bytes"),"Stats should display the correct WAL size");

            engine.flush();
            assertTrue(engine.stats().contains("wal: 0 bytes"), "WAL should be empty after flush");

        } finally {
            deleteRecursively(dir);
        }
    }

    private static void cacheRespectsByteLimitAndEvictsMultipleSmallEntries() throws IOException {
        Path dir = tempDir();
        try {
            LSMEngine.Config config = new LSMEngine.Config();
            config.cacheMaxBytes = 800;

            try (LSMEngine engine = LSMEngine.open(dir, config)) {
                byte[] small = new byte[40];
                for (int i = 0; i < 4; i++) {
                    engine.put("k" + i, small); // 4 * (2 + 40 + 150) = 768 bytes
                }
                assertEquals(4L, extractCacheEntries(engine.stats()), "all four small entries fit");
                assertEquals(768L, extractCacheBytes(engine.stats()), "cache bytes match small entries");

                byte[] big = new byte[640]; // 3 + 640 + 150 = 793 bytes -> evicts all four small entries
                engine.put("big", big);
                assertEquals(1L, extractCacheEntries(engine.stats()), "big entry evicts small entries");
                assertEquals(793L, extractCacheBytes(engine.stats()), "cache bytes match big entry");

                byte[] oversized = new byte[648]; // 3 + 648 + 150 = 801 bytes -> exceeds limit
                engine.put("big", oversized); // exceeds limit -> removes stale cached "big"
                assertEquals(0L, extractCacheEntries(engine.stats()), "oversized overwrite not cached");
                assertEquals(0L, extractCacheBytes(engine.stats()), "cache bytes drop to zero");
                assertArrayEquals(oversized, engine.get("big"), "oversized value still readable from memtable");
                assertEquals(0L, extractCacheEntries(engine.stats()), "oversized read is not cached");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void cacheCountsReplacedLargerValueAndMultibyteKeys() throws IOException {
        Path dir = tempDir();
        try {
            LSMEngine.Config config = new LSMEngine.Config();
            config.cacheMaxBytes = 400;
            String emojiKey = "\uD83D\uDE00"; // 4 UTF-8 bytes, 2 UTF-16 chars

            try (LSMEngine engine = LSMEngine.open(dir, config)) {
                engine.put(emojiKey, new byte[10]); // 4 + 10 + 150 = 164 bytes
                engine.put("b", new byte[30]);      // 1 + 30 + 150 = 181 bytes (total 345)
                assertEquals(345L, extractCacheBytes(engine.stats()), "UTF-8 key bytes and overhead included");

                byte[] larger = new byte[80];
                engine.put(emojiKey, larger); // 4 + 80 + 150 = 234 bytes -> evicts "b"
                assertEquals(1L, extractCacheEntries(engine.stats()), "b evicted when emojiKey grows");
                assertEquals(234L, extractCacheBytes(engine.stats()), "cache bytes track grown entry");
                assertArrayEquals(larger, engine.get(emojiKey), "grown value read back");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void defaultCacheLimitBoundsLargeValues() throws IOException {
        Path dir = tempDir();
        try {
            long defaultLimit = new LSMEngine.Config().cacheMaxBytes;
            byte[] hundredKb = new byte[100 * 1024];
            try (LSMEngine engine = LSMEngine.open(dir)) {
                for (int i = 0; i < 60; i++) {
                    engine.put(key(i), hundredKb);
                }
                long cachedBytes = extractCacheBytes(engine.stats());
                assertTrue(cachedBytes <= defaultLimit,
                        "default cache must stay within " + defaultLimit + " bytes, got " + cachedBytes);
                assertTrue(cachedBytes > 0, "default cache still holds recent large values");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static long extractCacheEntries(String stats) {
        String cacheSection = stats.split("\\|")[3].trim(); // "cache: N entries / M bytes"
        return Long.parseLong(cacheSection.split(" ")[1]);
    }

    private static long extractCacheBytes(String stats) {
        String cacheSection = stats.split("\\|")[3].trim(); // "cache: N entries / M bytes"
        return Long.parseLong(cacheSection.split("/")[1].trim().split(" ")[0]);
    }

    private static long extractSSTableBytes(String stats) {
        String[] sections = stats.split("\\|");
        String[] sstableParts = sections[1].split("/");
        String byteText = sstableParts[1].trim().split(" ")[0];

        return Long.parseLong(byteText);

    }


    private static void compactingSingleTableDropsTombstones() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
            engine.put("kept", "v".getBytes(StandardCharsets.UTF_8));
            engine.delete("k");
            engine.flush();
            engine.compact();
            assertEquals(List.of("kept"), tableKeys(dir), "single-table compaction drops the tombstone");
            assertNull(engine.get("k"), "deleted key stays deleted");
            assertArrayEquals("v".getBytes(StandardCharsets.UTF_8), engine.get("kept"), "live key kept");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void compactionKeepsNoEmptyTable() throws IOException {
        Path dir = tempDir();
        try {
            try (LSMEngine engine = LSMEngine.open(dir)) {
                engine.put("a", "1".getBytes(StandardCharsets.UTF_8));
                engine.flush();
                engine.delete("a");
                engine.flush();
                engine.compact();
                assertEquals(0L, tableCount(dir), "no table left when every key is deleted");
                assertNull(engine.get("a"), "deleted key stays deleted");
                assertTrue(engine.stats().contains("sstables: 0 (0 entries)"), "stats show no tables");

                engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
                engine.delete("k");
                engine.flush();
                engine.compact();
                assertEquals(0L, tableCount(dir), "single table of tombstones leaves nothing");
            }
            try (LSMEngine reopened = LSMEngine.open(dir)) {
                assertNull(reopened.get("a"), "still deleted after reopen");
                reopened.put("b", "2".getBytes(StandardCharsets.UTF_8));
                reopened.flush();
                assertArrayEquals("2".getBytes(StandardCharsets.UTF_8), reopened.get("b"), "store usable after empty compaction");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void compactionLeavesNoOldValueOnDisk() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            engine.put("deleted", "value-of-deleted-key".getBytes(StandardCharsets.UTF_8));
            engine.put("overwritten", "value-before-overwrite".getBytes(StandardCharsets.UTF_8));
            engine.flush();
            engine.delete("deleted");
            engine.put("overwritten", "value-after-overwrite".getBytes(StandardCharsets.UTF_8));
            engine.put("unflushed", "value-never-flushed".getBytes(StandardCharsets.UTF_8));
            engine.delete("unflushed");
            engine.compact();

            // Checked while the store is open: close() writes the memtable too.
            List<Path> files = new java.util.ArrayList<>(tableFiles(dir));
            files.add(dir.resolve("wal.log"));
            StringBuilder disk = new StringBuilder();
            for (Path file : files) {
                disk.append(new String(Files.readAllBytes(file), StandardCharsets.ISO_8859_1));
            }
            assertTrue(disk.indexOf("value-after-overwrite") >= 0, "the search finds a live value");
            assertTrue(disk.indexOf("value-of-deleted-key") < 0, "deleted value is gone");
            assertTrue(disk.indexOf("value-before-overwrite") < 0, "overwritten value is gone");
            assertTrue(disk.indexOf("value-never-flushed") < 0, "value deleted before any flush is gone");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void compactAndCrashWritesTheMemtableFirst() throws IOException {
        Path dir = tempDir();
        try {
            LSMEngine engine = LSMEngine.open(dir);
            engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
            engine.flush();
            engine.delete("k");
            engine.compactAndCrash(0);
            // The old table, the one written from the memtable and the merged one.
            assertEquals(3L, tableCount(dir), "tables left when nothing is deleted");

            try (LSMEngine reopened = LSMEngine.open(dir)) {
                assertNull(reopened.get("k"), "k stays deleted after reopen");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void compactingCleanSingleTableLeavesItAlone() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            engine.put("a", "1".getBytes(StandardCharsets.UTF_8));
            engine.flush();
            List<Path> before = tableFiles(dir);
            engine.compact();
            assertEquals(before, tableFiles(dir), "a table with nothing to clean is not rewritten");
            assertArrayEquals("1".getBytes(StandardCharsets.UTF_8), engine.get("a"), "data intact");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static List<Path> tableFiles(Path dir) throws IOException {
        try (Stream<Path> files = Files.list(dir)) {
            return files.filter(p -> p.getFileName().toString().startsWith("sstable-")).sorted().toList();
        }
    }

    private static long tableCount(Path dir) throws IOException {
        return tableFiles(dir).size();
    }

    private static List<String> tableKeys(Path dir) throws IOException {
        List<Path> files = tableFiles(dir);
        assertEquals(1, files.size(), "exactly one table");
        List<String> keys = new java.util.ArrayList<>();
        try (com.sidhvik.flashkv.sstable.SSTableReader reader =
                     com.sidhvik.flashkv.sstable.SSTableReader.open(files.get(0), 0);
             com.sidhvik.flashkv.sstable.SSTableReader.DataIterator entries = reader.iterator()) {
            while (entries.hasNext()) {
                keys.add(entries.next().key());
            }
        }
        return keys;
    }

    /**
     * The example from #15: table 1 holds k, table 2 its tombstone. The cleanup deletes two
     * files; a crash before the first, between the two, or after both must not bring k back.
     */
    private static void crashDuringCompactionCleanupKeepsDeletedKeysDeleted() throws IOException {
        for (int deletes = 0; deletes <= 2; deletes++) {
            Path dir = tempDir();
            try {
                LSMEngine engine = LSMEngine.open(dir);
                engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
                engine.flush();
                engine.delete("k");
                engine.put("other", "x".getBytes(StandardCharsets.UTF_8));
                engine.flush();
                engine.compactAndCrash(deletes);
                assertEquals(3L - deletes, tableCount(dir), "tables left after " + deletes + " deletes");

                try (LSMEngine reopened = LSMEngine.open(dir)) {
                    assertNull(reopened.get("k"), "k stays deleted after " + deletes + " deletes");
                    List<Entry> all = reopened.scan("a", "z");
                    assertEquals(1, all.size(), "scan sees one key after " + deletes + " deletes");
                    assertEquals("other", all.get(0).key(), "scan keeps the live key after " + deletes + " deletes");
                }
            } finally {
                deleteRecursively(dir);
            }
        }
    }

    /**
     * Every key is deleted, so the merged table is empty and is removed last in the same
     * loop (#29). Four crash points: before any delete, after one, after both old tables,
     * and after the empty table too.
     */
    private static void crashWhileRemovingAnEmptyCompactionKeepsEverythingDeleted() throws IOException {
        for (int deletes = 0; deletes <= 3; deletes++) {
            Path dir = tempDir();
            try {
                LSMEngine engine = LSMEngine.open(dir);
                engine.put("a", "1".getBytes(StandardCharsets.UTF_8));
                engine.put("b", "2".getBytes(StandardCharsets.UTF_8));
                engine.flush();
                engine.delete("a");
                engine.delete("b");
                engine.flush();
                engine.compactAndCrash(deletes);
                assertEquals(3L - deletes, tableCount(dir), "tables left after " + deletes + " deletes");

                try (LSMEngine reopened = LSMEngine.open(dir)) {
                    assertNull(reopened.get("a"), "a stays deleted after " + deletes + " deletes");
                    assertNull(reopened.get("b"), "b stays deleted after " + deletes + " deletes");
                    assertEquals(0, reopened.scan("a", "z").size(), "scan is empty after " + deletes + " deletes");
                }
            } finally {
                deleteRecursively(dir);
            }
        }
    }

    private static void strayFileWithATableLikeNameIsIgnored() throws IOException {
        Path dir = tempDir();
        try {
            try (LSMEngine engine = LSMEngine.open(dir)) {
                engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
                engine.flush();
            }
            Path stray = dir.resolve("sstable-copy.db");
            Files.write(stray, new byte[1]);

            try (LSMEngine reopened = LSMEngine.open(dir)) {
                assertArrayEquals("v".getBytes(StandardCharsets.UTF_8), reopened.get("k"), "data still readable");
                assertTrue(reopened.stats().contains("sstables: 1 "), "the stray file is not a table");
            }
            assertTrue(Files.exists(stray), "the stray file is left alone");
        } finally {
            deleteRecursively(dir);
        }
    }

    /**
     * One good table, then two damaged ones: one fails with an IOException (bad magic),
     * the other with a RuntimeException (a negative index size). Whichever the directory
     * lists first, open must fail, release the lock and close every table it opened.
     */
    private static void failedOpenReleasesTheLockAndEveryTable() throws IOException {
        for (String damage : List.of("bad magic", "negative index size")) {
            Path dir = tempDir();
            try {
                try (LSMEngine engine = LSMEngine.open(dir)) {
                    engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
                    engine.flush();
                }
                List<Path> good = tableFiles(dir);
                Path damaged = dir.resolve("sstable-0000000000000099.db");
                Files.write(damaged, damagedTable(damage.equals("bad magic")));

                boolean failed = false;
                try (LSMEngine ignored = LSMEngine.open(dir)) {
                    // must not get here
                } catch (IOException | RuntimeException expected) {
                    failed = true;
                }
                assertTrue(failed, "open fails on a table with " + damage);

                // Every reader was closed: on Windows an open file cannot be deleted.
                Path moved = dir.resolve("moved.bin");
                Files.move(good.get(0), moved);
                Files.move(moved, good.get(0));
                Files.delete(damaged);
                // The lock was released, so the same process can open the store again.
                try (LSMEngine reopened = LSMEngine.open(dir)) {
                    assertArrayEquals("v".getBytes(StandardCharsets.UTF_8), reopened.get("k"),
                            "store opens after a failed open with " + damage);
                }
            } finally {
                deleteRecursively(dir);
            }
        }
    }

    private static void failedOpenAfterTheTablesLoadReleasesEverything() throws IOException {
        Path dir = tempDir();
        try {
            try (LSMEngine engine = LSMEngine.open(dir)) {
                engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
                engine.flush();
            }
            List<Path> good = tableFiles(dir);
            Path wal = dir.resolve("wal.log");
            Files.deleteIfExists(wal);
            Files.createDirectory(wal);

            boolean failed = false;
            try (LSMEngine ignored = LSMEngine.open(dir)) {
                // must not get here
            } catch (IOException | RuntimeException expected) {
                failed = true;
            }
            assertTrue(failed, "open fails when wal.log is a folder");

            Path moved = dir.resolve("moved.bin");
            Files.move(good.get(0), moved);
            Files.move(moved, good.get(0));
            Files.delete(wal);
            try (LSMEngine reopened = LSMEngine.open(dir)) {
                assertArrayEquals("v".getBytes(StandardCharsets.UTF_8), reopened.get("k"),
                        "store opens after the WAL failed to open");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void tableNamesAndCommandsDoNotDependOnTheComputersLanguage() throws Exception {
        Locale before = Locale.getDefault();
        Path dir = tempDir();
        try {
            Locale.setDefault(Locale.forLanguageTag("mr-IN"));
            try (LSMEngine engine = LSMEngine.open(dir)) {
                engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
                engine.flush();
            }
            Path table = tableFiles(dir).get(0);
            String name = table.getFileName().toString();
            assertTrue(name.equals("sstable-0000000000000001.db"),
                    "the table name must not depend on the computer's language: " + name);

            // A table already named in Devanagari digits is loaded under its own name.
            Path other = dir.resolve("sstable-" + devanagariDigits("0000000000000001") + ".db");
            Files.move(table, other);
            try (LSMEngine reopened = LSMEngine.open(dir)) {
                assertArrayEquals("v".getBytes(StandardCharsets.UTF_8), reopened.get("k"),
                        "a table named in other digits is read back");
            }
            assertTrue(Files.exists(other) && !Files.exists(table),
                    "a table named in other digits is opened under its own name, not renamed");

            Locale.setDefault(Locale.forLanguageTag("tr-TR"));
            try (LSMEngine engine = LSMEngine.open(dir)) {
                java.io.ByteArrayOutputStream bytes = new java.io.ByteArrayOutputStream();
                java.io.PrintStream out = new java.io.PrintStream(bytes, true, StandardCharsets.UTF_8);
                assertTrue(!com.sidhvik.flashkv.cli.FlashKV.execute(engine, "EXIT", out),
                        "EXIT must end the session when the language is Turkish");
            }
        } finally {
            Locale.setDefault(before);
            deleteRecursively(dir);
        }
    }

    private static String devanagariDigits(String ascii) {
        StringBuilder digits = new StringBuilder();
        for (char c : ascii.toCharArray()) {
            digits.append((char) (c - '0' + 0x0966));
        }
        return digits.toString();
    }

    private static void otherDigitsCopyOfAPlainTableIsLeftAlone() throws IOException {
        Path dir = tempDir();
        try {
            try (LSMEngine engine = LSMEngine.open(dir)) {
                engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
                engine.flush();
            }
            Path plain = tableFiles(dir).get(0);
            Path other = dir.resolve("sstable-" + devanagariDigits("0000000000000001") + ".db");
            Files.copy(plain, other);
            try (LSMEngine reopened = LSMEngine.open(dir)) {
                assertArrayEquals("v".getBytes(StandardCharsets.UTF_8), reopened.get("k"),
                        "a store with both names still opens and reads its data");
                assertTrue(Files.exists(plain) && Files.exists(other),
                        "the copy under the other name is left alone when the plain name is taken");
                reopened.delete("k");
                reopened.flush();
                reopened.compact();
            }
            try (LSMEngine reopened = LSMEngine.open(dir)) {
                assertTrue(reopened.get("k") == null,
                        "a key deleted in a store with both names stays deleted after compaction");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void signedTableNameIsOpenedWithoutRenaming() throws IOException {
        Path dir = tempDir();
        try {
            try (LSMEngine engine = LSMEngine.open(dir)) {
                engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
                engine.flush();
            }
            Path signed = dir.resolve("sstable-+1.db");
            Files.move(tableFiles(dir).get(0), signed);
            try (LSMEngine reopened = LSMEngine.open(dir)) {
                assertArrayEquals("v".getBytes(StandardCharsets.UTF_8), reopened.get("k"),
                        "a table named with a sign is read back");
            }
            assertTrue(Files.exists(signed),
                    "a table named with a sign is opened under its own name, not renamed");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void tableLeftHalfWrittenByACrashIsRemovedOnOpen() throws IOException {
        Path dir = tempDir();
        try {
            LSMEngine engine = LSMEngine.open(dir);
            engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
            engine.closeAbruptly();
            // A crash in the middle of a flush: the table was never renamed.
            Path leftover = dir.resolve("sstable-0000000000000001.db.tmp");
            Files.write(leftover, new byte[100]);

            try (LSMEngine reopened = LSMEngine.open(dir)) {
                assertArrayEquals("v".getBytes(StandardCharsets.UTF_8), reopened.get("k"),
                        "the WAL still holds the record");
                // Checked while the store is open: close() writes a table with the same number.
                assertTrue(!Files.exists(leftover), "the half-written table is removed on open");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void flushAndCompactionLeaveNoTemporaryFile() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            for (int i = 0; i < 3; i++) {
                engine.put(key(i), value(i));
                engine.flush();
            }
            assertEquals(0L, temporaryFileCount(dir), "flush leaves no temporary file");
            engine.compact();
            assertEquals(0L, temporaryFileCount(dir), "compaction leaves no temporary file");
            assertArrayEquals(value(2), engine.get(key(2)), "data intact after compaction");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void failedTableWriteLeavesNoFile() throws IOException {
        Path dir = tempDir();
        try {
            Path table = dir.resolve("sstable-0000000000000001.db");
            Iterator<Entry> failing = new Iterator<>() {
                private int given = 0;

                @Override
                public boolean hasNext() {
                    return true;
                }

                @Override
                public Entry next() {
                    if (given == 3) {
                        throw new IllegalStateException("source failed");
                    }
                    given++;
                    return new Entry(key(given), value(given));
                }
            };
            boolean failed = false;
            try {
                SSTableWriter.write(table, failing, 10);
            } catch (IllegalStateException expected) {
                failed = true;
            }
            assertTrue(failed, "the write fails");
            assertTrue(!Files.exists(table), "no half-written table under the final name");
            assertEquals(0L, temporaryFileCount(dir), "the temporary file is deleted");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void damagedTableWithItsFinalNameStillFails() throws IOException {
        Path dir = tempDir();
        try {
            try (LSMEngine engine = LSMEngine.open(dir)) {
                engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
            }
            Files.write(dir.resolve("sstable-0000000000000099.db"), new byte[100]);
            String message = null;
            try (LSMEngine ignored = LSMEngine.open(dir)) {
                // must not get here
            } catch (IOException expected) {
                message = expected.getMessage();
            }
            assertTrue(message != null && message.contains("magic"),
                    "a damaged table still gives an error: " + message);
            assertTrue(Files.exists(dir.resolve("sstable-0000000000000099.db")),
                    "a damaged table present at open is never deleted");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void failedNewTableOpenDeletesFile() throws IOException {
        for (String damage : List.of("bad magic", "negative index size", "oversized index")) {
            Path dir = tempDir();
            try {
                Path damaged = dir.resolve("sstable-0000000000000001.db");
                byte[] bytes = switch (damage) {
                    case "bad magic" -> damagedTable(true);
                    case "negative index size" -> damagedTable(false);
                    default -> damagedTable(com.sidhvik.flashkv.sstable.SSTableWriter.MAGIC, Integer.MAX_VALUE);
                };
                Files.write(damaged, bytes);

                Throwable caught = null;
                try (com.sidhvik.flashkv.sstable.SSTableReader ignored = LSMEngine.openNewTable(damaged, 1)) {
                    // must not get here
                } catch (Throwable e) {
                    caught = e;
                }
                assertNotNull(caught, "openNewTable must rethrow for " + damage);
                switch (damage) {
                    case "bad magic" -> assertTrue(caught instanceof IOException
                                    && caught.getMessage() != null
                                    && caught.getMessage().contains("magic"),
                            "original IOException preserved for " + damage + ", got: " + caught);
                    case "negative index size" -> assertTrue(caught instanceof RuntimeException,
                            "original RuntimeException preserved for " + damage + ", got: " + caught);
                    default -> assertTrue(caught instanceof OutOfMemoryError,
                            "original OutOfMemoryError preserved for " + damage + ", got: " + caught);
                }
                assertTrue(!Files.exists(damaged),
                        "new table file must be deleted when opening fails for " + damage);
            } finally {
                deleteRecursively(dir);
            }
        }
    }

    private static void flushWorksWhileTheThreadIsInterrupted() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
            Thread.currentThread().interrupt();
            try {
                engine.flush();
                assertTrue(Thread.currentThread().isInterrupted(), "the interrupt flag is set again after the flush");
            } finally {
                Thread.interrupted();
            }
            assertArrayEquals("v".getBytes(StandardCharsets.UTF_8), engine.get("k"), "the flushed record reads back");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static long temporaryFileCount(Path dir) throws IOException {
        try (Stream<Path> files = Files.list(dir)) {
            return files.filter(p -> p.getFileName().toString().endsWith(SSTableWriter.TEMP_SUFFIX)).count();
        }
    }

    /** A table footer pointing at an index that fails to read. */
    private static byte[] damagedTable(boolean badMagic) throws IOException {
        return damagedTable(badMagic ? 0 : com.sidhvik.flashkv.sstable.SSTableWriter.MAGIC, -1);
    }

    private static byte[] damagedTable(int magic, int indexSize) throws IOException {
        java.io.ByteArrayOutputStream bytes = new java.io.ByteArrayOutputStream();
        java.io.DataOutputStream out = new java.io.DataOutputStream(bytes);
        out.writeInt(indexSize);    // index size
        out.writeLong(0);           // index offset
        out.writeLong(4);           // bloom offset
        out.writeInt(0);            // entry count
        out.writeInt(magic);
        out.flush();
        return bytes.toByteArray();
    }

    private static void scanMergesAllLayers() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            // Layer 1 (oldest sstable): keys 0-9.
            for (int i = 0; i < 10; i++) {
                engine.put(key(i), value(i));
            }
            engine.flush();
            // Layer 2 (newer sstable): overwrite key 3, delete key 4.
            engine.put(key(3), "new-3".getBytes(StandardCharsets.UTF_8));
            engine.delete(key(4));
            engine.flush();
            // Layer 3 (memtable): key 10 plus delete of key 7.
            engine.put(key(10), value(10));
            engine.delete(key(7));

            List<Entry> results = engine.scan(key(0), key(10));
            assertEquals(9, results.size(), "scan size: 11 keys - 2 deleted");
            for (Entry entry : results) {
                assertTrue(!entry.key().equals(key(4)) && !entry.key().equals(key(7)),
                        "deleted keys absent from scan");
            }
            assertArrayEquals("new-3".getBytes(StandardCharsets.UTF_8),
                    results.get(3).value(), "scan sees newest version of overwritten key");
            String previous = null;
            for (Entry entry : results) {
                if (previous != null) {
                    assertTrue(previous.compareTo(entry.key()) < 0, "scan sorted");
                }
                previous = entry.key();
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void iteratorEmptyAndBoundaryCases() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            try (EntryIterator it = engine.iterator("a", "z")) {
                assertTrue(!it.hasNext(), "empty store yields no entries");
            }
            try (EntryIterator it = engine.iterator("z", "a")) {
                assertTrue(!it.hasNext(), "inverted range on empty store yields no entries");
            }

            engine.put(key(10), value(10));
            engine.put(key(20), value(20));
            engine.flush();
            engine.put(key(30), value(30));

            try (EntryIterator it = engine.iterator(key(30), key(10))) {
                assertTrue(!it.hasNext(), "inverted range yields no entries");
            }
            try (EntryIterator it = engine.iterator(key(11), key(19))) {
                assertTrue(!it.hasNext(), "empty gap range yields no entries");
            }
            try (EntryIterator it = engine.iterator(key(10), key(10))) {
                assertTrue(it.hasNext(), "single-key hit in SSTable");
                assertEquals(new Entry(key(10), value(10)), it.next(), "single-key SSTable entry");
                assertTrue(!it.hasNext(), "single-key SSTable exhausted");
            }
            try (EntryIterator it = engine.iterator(key(30), key(30))) {
                assertTrue(it.hasNext(), "single-key hit in memtable");
                assertEquals(new Entry(key(30), value(30)), it.next(), "single-key memtable entry");
                assertTrue(!it.hasNext(), "single-key memtable exhausted");
            }
            try (EntryIterator it = engine.iterator(key(15), key(15))) {
                assertTrue(!it.hasNext(), "single-key miss yields no entries");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void iteratorMergesOverlappingLayersAndTombstones() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            for (int i = 0; i < 10; i++) {
                engine.put(key(i), value(i));
            }
            engine.flush();

            engine.put(key(3), "sst2-3".getBytes(StandardCharsets.UTF_8));
            engine.delete(key(4));
            engine.put(key(11), value(11));
            engine.flush();

            engine.put(key(3), "mem-3".getBytes(StandardCharsets.UTF_8));
            engine.delete(key(7));
            engine.put(key(10), value(10));

            List<Entry> streamed = new java.util.ArrayList<>();
            try (EntryIterator it = engine.iterator(key(0), key(11))) {
                while (it.hasNext()) {
                    streamed.add(it.next());
                }
            }

            List<Entry> expected = List.of(
                    new Entry(key(0), value(0)),
                    new Entry(key(1), value(1)),
                    new Entry(key(2), value(2)),
                    new Entry(key(3), "mem-3".getBytes(StandardCharsets.UTF_8)),
                    new Entry(key(5), value(5)),
                    new Entry(key(6), value(6)),
                    new Entry(key(8), value(8)),
                    new Entry(key(9), value(9)),
                    new Entry(key(10), value(10)),
                    new Entry(key(11), value(11))
            );
            assertEquals(expected, streamed, "iterator returns exact merged keys and values in order");
            assertEquals(expected, engine.scan(key(0), key(11)), "scan matches iterator");

            try (EntryIterator it = engine.iterator(key(4), key(4))) {
                assertTrue(!it.hasNext(), "deleted SSTable key excluded from iterator");
            }
            try (EntryIterator it = engine.iterator(key(7), key(7))) {
                assertTrue(!it.hasNext(), "memtable tombstone excluded from iterator");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void iteratorCopiesValuesSafely() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            engine.put("a", "one".getBytes(StandardCharsets.UTF_8));
            engine.flush();
            engine.put("b", "two".getBytes(StandardCharsets.UTF_8));

            try (EntryIterator it = engine.iterator("a", "z")) {
                Entry first = it.next();
                Entry second = it.next();
                first.value()[0] = 'X';
                second.value()[0] = 'Y';
                assertTrue(!it.hasNext(), "two entries scanned");
            }

            assertArrayEquals("one".getBytes(StandardCharsets.UTF_8), engine.get("a"),
                    "mutating SSTable entry from iterator does not affect store");
            assertArrayEquals("two".getBytes(StandardCharsets.UTF_8), engine.get("b"),
                    "mutating memtable entry from iterator does not affect store");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void iteratorSeesSnapshotAcrossWritesFlushAndCompaction() throws IOException {
        Path dir = tempDir();
        LSMEngine.Config config = new LSMEngine.Config();
        config.compactionThreshold = 100;
        try (LSMEngine engine = LSMEngine.open(dir, config)) {
            // SSTable 1: keys 0..2.
            engine.put(key(0), "sst1-0".getBytes(StandardCharsets.UTF_8));
            engine.put(key(1), "sst1-1".getBytes(StandardCharsets.UTF_8));
            engine.put(key(2), "sst1-2".getBytes(StandardCharsets.UTF_8));
            engine.flush();

            // SSTable 2: overwrite key 1, add key 3.
            engine.put(key(1), "sst2-1".getBytes(StandardCharsets.UTF_8));
            engine.put(key(3), "sst2-3".getBytes(StandardCharsets.UTF_8));
            engine.flush();

            // Memtable: delete key 2, add key 4.
            engine.delete(key(2));
            engine.put(key(4), "mem-4".getBytes(StandardCharsets.UTF_8));
            assertEquals(2L, tableCount(dir), "two uncompacted SSTables before opening iterator");

            List<Entry> expectedSnapshot = List.of(
                    new Entry(key(0), "sst1-0".getBytes(StandardCharsets.UTF_8)),
                    new Entry(key(1), "sst2-1".getBytes(StandardCharsets.UTF_8)),
                    new Entry(key(3), "sst2-3".getBytes(StandardCharsets.UTF_8)),
                    new Entry(key(4), "mem-4".getBytes(StandardCharsets.UTF_8))
            );

            // Open iterator, then mutate, delete, flush, and compact while it is still open.
            try (EntryIterator it = engine.iterator(key(0), key(5))) {
                // Later writes and deletes must not appear in the open iterator.
                engine.put(key(0), "after-0".getBytes(StandardCharsets.UTF_8));
                engine.delete(key(1));
                engine.put(key(4), "after-4".getBytes(StandardCharsets.UTF_8));
                engine.put(key(5), "after-5".getBytes(StandardCharsets.UTF_8));

                // Flush and compact while iterator is open (deletes superseded SSTables on Windows too).
                engine.flush();
                assertEquals(3L, tableCount(dir), "three tables after flush");
                engine.compact();
                assertEquals(1L, tableCount(dir), "compaction removed old tables while iterator was open");

                List<Entry> actual = new java.util.ArrayList<>();
                while (it.hasNext()) {
                    actual.add(it.next());
                }
                assertEquals(expectedSnapshot, actual,
                        "open iterator sees exact snapshot across writes, flush, and compaction");
            }

            // A new iterator sees the updated state.
            List<Entry> after = engine.scan(key(0), key(5));
            assertEquals(List.of(
                    new Entry(key(0), "after-0".getBytes(StandardCharsets.UTF_8)),
                    new Entry(key(3), "sst2-3".getBytes(StandardCharsets.UTF_8)),
                    new Entry(key(4), "after-4".getBytes(StandardCharsets.UTF_8)),
                    new Entry(key(5), "after-5".getBytes(StandardCharsets.UTF_8))
            ), after, "new scan sees writes made after the snapshot");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void mergedIteratorIsLazyAndClosesOnError() throws IOException {
        final int totalPerSource = 1_000;
        int[] pulls = new int[2];
        boolean[] closed = new boolean[2];

        EntryIterator sourceA = countingIterator("a", totalPerSource, 0, pulls, closed, -1, false);
        EntryIterator sourceB = countingIterator("b", totalPerSource, 1, pulls, closed, -1, false);

        try (MergedIterator merged = new MergedIterator(List.of(
                new MergedIterator.Source(sourceA, 2),
                new MergedIterator.Source(sourceB, 1)), true)) {
            assertTrue(merged.hasNext(), "merged has first entry");
            Entry first = merged.next();
            assertEquals("a-0000", first.key(), "first merged entry");

            assertTrue(pulls[0] <= 3, "source A pulled lazily, got " + pulls[0]);
            assertTrue(pulls[1] <= 2, "source B pulled lazily, got " + pulls[1]);
        }
        assertTrue(closed[0], "source A closed on early exit");
        assertTrue(closed[1], "source B closed on early exit");
    }

    private static EntryIterator countingIterator(String prefix, int count, int id,
                                                  int[] pulls, boolean[] closed,
                                                  int failAt, boolean failOnClose) {
        return new EntryIterator() {
            private int index = 0;

            @Override
            public boolean hasNext() {
                return index < count;
            }

            @Override
            public Entry next() {
                if (index == failAt) {
                    throw new IllegalStateException("boom");
                }
                int current = index++;
                pulls[id]++;
                return new Entry(String.format("%s-%04d", prefix, current), value(current));
            }

            @Override
            public void close() throws IOException {
                closed[id] = true;
                if (failOnClose) {
                    throw new IOException("close failed");
                }
            }
        };
    }

    private static void iteratorRejectsInvalidBoundsAndClosedEngine() throws IOException {
        Path dir = tempDir();
        LSMEngine closedEngine;
        try (LSMEngine engine = LSMEngine.open(dir)) {
            assertRejectsIllegalArg(() -> engine.iterator(null, "z"), "from", "iterator(null, z)");
            assertRejectsIllegalArg(() -> engine.iterator("a", null), "to", "iterator(a, null)");
            for (String bad : INVALID_UNICODE_KEYS) {
                assertRejectsIllegalArg(() -> engine.iterator(bad, "z"), "from", "iterator(invalid, z)");
                assertRejectsIllegalArg(() -> engine.iterator("a", bad), "to", "iterator(a, invalid)");
            }
            engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
            assertRejectsIllegalArg(() -> engine.iterator(null, "z"), "from", "iterator(null, z) non-empty");
            assertRejectsIllegalArg(() -> engine.iterator("a", null), "to", "iterator(a, null) non-empty");
            closedEngine = engine;
        }
        try {
            boolean threw = false;
            try (EntryIterator ignored = closedEngine.iterator("a", "z")) {
                // must not get here
            } catch (IllegalStateException expected) {
                threw = true;
            }
            assertTrue(threw, "iterator on closed engine throws IllegalStateException");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void openRejectsInvalidConfigBeforeCreatingDirectory() throws IOException {
        for (int value : new int[]{0, -1}) {
            LSMEngine.Config config = new LSMEngine.Config();
            config.memtableFlushBytes = value;
            assertInvalidConfig(config, "memtableFlushBytes must be at least 1: " + value);

            config = new LSMEngine.Config();
            config.compactionThreshold = value;
            assertInvalidConfig(config, "compactionThreshold must be at least 1: " + value);

            config = new LSMEngine.Config();
            config.cacheMaxBytes = value;
            assertInvalidConfig(config, "cacheMaxBytes must be at least 1: " + value);
        }
        LSMEngine.Config config = new LSMEngine.Config();
        config.walFlushBytes = -1;
        assertInvalidConfig(config, "walFlushBytes must be at least 0: " + config.walFlushBytes);

        assertInvalidConfig(null, "config is null");
    }

    private static void assertInvalidConfig(LSMEngine.Config config, String expectedMessage) throws IOException {
        Path parent = tempDir();
        Path dir = parent.resolve("store");
        try {
            LSMEngine.open(dir, config).close();
            throw new AssertionError("open should have rejected the config: " + expectedMessage);
        } catch (IllegalArgumentException e) {
            assertEquals(expectedMessage, e.getMessage(), "invalid config message");
            assertTrue(Files.notExists(dir), "invalid config must not create the store directory");
        } finally {
            deleteRecursively(parent);
        }
    }

    private static void openAcceptsMinimumConfig() throws IOException {
        LSMEngine.Config config = new LSMEngine.Config();
        config.memtableFlushBytes = 1;
        config.compactionThreshold = 1;
        config.cacheMaxBytes = 1;
        config.walFlushBytes = 0;

        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir, config)) {
            engine.put("a", value(1));
            engine.put("b", value(2));
            assertEquals(1L, tableCount(dir), "threshold 1 keeps a single table");
            assertArrayEquals(value(1), engine.get("a"), "first value survives eviction and compaction");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void changingConfigAfterOpenDoesNotAffectStore() throws IOException {
        LSMEngine.Config config = new LSMEngine.Config();
        config.memtableFlushBytes = 10_000;
        config.walFlushBytes = 40_000;
        config.compactionThreshold = 4;

        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir, config)) {
            config.memtableFlushBytes = 1;
            config.walFlushBytes = 1;
            config.compactionThreshold = 1;

            engine.put("a", value(10));
            engine.flush();
            engine.put("b", value(10));
            engine.flush();
            assertEquals(2L, tableCount(dir), "post-open config changes must not trigger compaction");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void configCopyCopiesAllFields() {
        LSMEngine.Config config = new LSMEngine.Config();
        try {
            for (var field : LSMEngine.Config.class.getFields()) {
                Class<?> type = field.getType();
                if (type == long.class) {
                    field.setLong(config, field.getLong(config) + 7L);
                } else if (type == int.class) {
                    field.setInt(config, field.getInt(config) + 3);
                } else if (type == boolean.class) {
                    field.setBoolean(config, !field.getBoolean(config));
                } else {
                    throw new AssertionError("Unsupported Config field type: " + type.getName());
                }
            }
            LSMEngine.Config copy = config.copy();
            for (var field : LSMEngine.Config.class.getFields()) {
                assertEquals(field.get(config), field.get(copy), "copied field " + field.getName());
            }
        } catch (IllegalAccessException e) {
            throw new AssertionError(e);
        }
    }

    private static void getRejectsNullKey() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            assertRejectsIllegalArg(() -> engine.get(null), "key", "get(null) on empty store");
            engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
            assertRejectsIllegalArg(() -> engine.get(null), "key", "get(null) on non-empty store");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void deleteRejectsNullKey() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            assertRejectsIllegalArg(() -> engine.delete(null), "key", "delete(null) on empty store");
            engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
            assertRejectsIllegalArg(() -> engine.delete(null), "key", "delete(null) on non-empty store");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void scanRejectsNullBounds() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            assertRejectsIllegalArg(() -> engine.scan(null, "z"), "from", "scan(null, z) on empty store");
            assertRejectsIllegalArg(() -> engine.scan("a", null), "to", "scan(a, null) on empty store");
            engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
            assertRejectsIllegalArg(() -> engine.scan(null, "z"), "from", "scan(null, z) on non-empty store");
            assertRejectsIllegalArg(() -> engine.scan("a", null), "to", "scan(a, null) on non-empty store");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static final String[] INVALID_UNICODE_KEYS = {
            "\uD800",                 // lone high surrogate
            "\uDC00",                 // lone low surrogate
            "\uD800x",                // high surrogate followed by ASCII
            "\uDE00\uD83D",           // reversed surrogate pair
            "\uD83D\uDE00\uD800",     // valid emoji followed by lone high surrogate
            "\uD800\uD83D\uDE00"      // lone high surrogate followed by valid emoji
    };

    private static void putRejectsInvalidUnicodeKey() throws IOException {
        Path dir = tempDir();
        Path walPath = dir.resolve("wal.log");
        try {
            LSMEngine engine = LSMEngine.open(dir);
            long walBefore = Files.exists(walPath) ? Files.size(walPath) : 0L;
            for (String bad : INVALID_UNICODE_KEYS) {
                assertRejectsIllegalArg(() -> engine.put(bad, "v".getBytes(StandardCharsets.UTF_8)),
                        "key", "put(invalid) on empty store");
            }
            long walAfter = Files.exists(walPath) ? Files.size(walPath) : 0L;
            assertEquals(walBefore, walAfter, "rejected put must not append to WAL");
            engine.closeAbruptly();

            try (LSMEngine reopened = LSMEngine.open(dir)) {
                assertNull(reopened.get("?"), "rejected surrogate must not appear as '?' after reopen");
                assertEquals(0, reopened.scan("", "\uFFFF").size(),
                        "store must stay empty after rejected puts");

                reopened.put("k", "v".getBytes(StandardCharsets.UTF_8));
                long walNonEmptyBefore = Files.exists(walPath) ? Files.size(walPath) : 0L;
                for (String bad : INVALID_UNICODE_KEYS) {
                    assertRejectsIllegalArg(() -> reopened.put(bad, "v".getBytes(StandardCharsets.UTF_8)),
                            "key", "put(invalid) on non-empty store");
                }
                long walNonEmptyAfter = Files.exists(walPath) ? Files.size(walPath) : 0L;
                assertEquals(walNonEmptyBefore, walNonEmptyAfter,
                        "rejected put on non-empty store must not append to WAL");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void getRejectsInvalidUnicodeKey() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            for (String bad : INVALID_UNICODE_KEYS) {
                assertRejectsIllegalArg(() -> engine.get(bad), "key", "get(invalid) on empty store");
            }
            engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
            for (String bad : INVALID_UNICODE_KEYS) {
                assertRejectsIllegalArg(() -> engine.get(bad), "key", "get(invalid) on non-empty store");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void deleteRejectsInvalidUnicodeKey() throws IOException {
        Path dir = tempDir();
        Path walPath = dir.resolve("wal.log");
        try (LSMEngine engine = LSMEngine.open(dir)) {
            long walBefore = Files.exists(walPath) ? Files.size(walPath) : 0L;
            for (String bad : INVALID_UNICODE_KEYS) {
                assertRejectsIllegalArg(() -> engine.delete(bad), "key", "delete(invalid) on empty store");
            }
            long walAfter = Files.exists(walPath) ? Files.size(walPath) : 0L;
            assertEquals(walBefore, walAfter, "rejected delete must not append to WAL");

            engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
            long walNonEmptyBefore = Files.exists(walPath) ? Files.size(walPath) : 0L;
            for (String bad : INVALID_UNICODE_KEYS) {
                assertRejectsIllegalArg(() -> engine.delete(bad), "key", "delete(invalid) on non-empty store");
            }
            long walNonEmptyAfter = Files.exists(walPath) ? Files.size(walPath) : 0L;
            assertEquals(walNonEmptyBefore, walNonEmptyAfter,
                    "rejected delete on non-empty store must not append to WAL");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void scanRejectsInvalidUnicodeBounds() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            for (String bad : INVALID_UNICODE_KEYS) {
                assertRejectsIllegalArg(() -> engine.scan(bad, "z"), "from", "scan(invalid, z) on empty store");
                assertRejectsIllegalArg(() -> engine.scan("a", bad), "to", "scan(a, invalid) on empty store");
            }
            engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
            for (String bad : INVALID_UNICODE_KEYS) {
                assertRejectsIllegalArg(() -> engine.scan(bad, "z"), "from", "scan(invalid, z) on non-empty store");
                assertRejectsIllegalArg(() -> engine.scan("a", bad), "to", "scan(a, invalid) on non-empty store");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void validSurrogatePairsWorkAcrossFlush() throws IOException {
        Path dir = tempDir();
        String emoji = "\uD83D\uDE00";              // U+1F600 grinning face
        String prefixed = "user:\uD83D\uDE80:end";  // U+1F680 rocket inside ASCII
        byte[] emojiVal = "grin".getBytes(StandardCharsets.UTF_8);
        byte[] prefixedVal = "rocket".getBytes(StandardCharsets.UTF_8);
        try {
            try (LSMEngine engine = LSMEngine.open(dir)) {
                engine.put(emoji, emojiVal);
                engine.put(prefixed, prefixedVal);
                assertArrayEquals(emojiVal, engine.get(emoji), "emoji get before flush");
                assertArrayEquals(prefixedVal, engine.get(prefixed), "prefixed emoji get before flush");
                engine.flush();
            }
            try (LSMEngine reopened = LSMEngine.open(dir)) {
                assertArrayEquals(emojiVal, reopened.get(emoji), "emoji survives flush and reopen");
                assertArrayEquals(prefixedVal, reopened.get(prefixed), "prefixed emoji survives flush and reopen");

                List<Entry> scanned = reopened.scan(emoji, emoji);
                assertEquals(1, scanned.size(), "scan with valid surrogate-pair bounds finds emoji key");
                assertTrue(emoji.equals(scanned.get(0).key()), "scanned key matches emoji");

                reopened.delete(emoji);
                reopened.flush();
            }
            try (LSMEngine reopened = LSMEngine.open(dir)) {
                assertNull(reopened.get(emoji), "deleted emoji stays deleted after reopen");
                assertArrayEquals(prefixedVal, reopened.get(prefixed), "other emoji key remains intact");
            }
        } finally {
            deleteRecursively(dir);
        }
    }


    private static void keysUseStringOrderAcrossCompaction() throws IOException {
        Path dir = tempDir();
        var expected = new java.util.TreeMap<String, byte[]>();
        var prefixes = List.of("\uD83D\uDE00", "\uFF01");
        try {
            try (LSMEngine engine = LSMEngine.open(dir)) {
                for (int table = 0; table < 2; table++) {
                    for (String prefix : prefixes) {
                        for (int i = table; i < 40; i += 2) {
                            String key = prefix + i;
                            byte[] value = key.getBytes(StandardCharsets.UTF_8);
                            engine.put(key, value);
                            expected.put(key, value);
                        }
                    }
                    engine.flush();
                }
            }
            for (int pass = 0; pass < 2; pass++) {
                try (LSMEngine engine = LSMEngine.open(dir)) {
                    for (String prefix : prefixes) {
                        for (String suffix : List.of("0", "1", "40")) {
                            String key = prefix + suffix;
                            byte[] value = ("updated" + pass + key).getBytes(StandardCharsets.UTF_8);
                            engine.put(key, value);
                            expected.put(key, value);
                        }
                    }
                    for (var entry : expected.entrySet()) {
                        assertArrayEquals(entry.getValue(), engine.get(entry.getKey()),
                                "get in String order: " + entry.getKey());
                    }
                    for (String prefix : List.of("", prefixes.get(0), prefixes.get(1))) {
                        var keys = expected.keySet().stream().filter(k -> k.startsWith(prefix)).toList();
                        var actual = engine.scan(keys.getFirst(), keys.getLast()).stream()
                                .map(Entry::key).toList();
                        assertTrue(keys.equals(actual), "wrong scan order for prefix [" + prefix + "]");
                    }
                    if (pass == 0) {
                        engine.compact();
                    }
                }
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void repeatedOverwritesKeepWalBounded() throws IOException {

        Path dir = tempDir();
        try {
            LSMEngine.Config config = new LSMEngine.Config();
            config.memtableFlushBytes = 1024;

            byte[] expected = new byte[100];
            expected[0] = 99;

            long largest = 0;
            try (LSMEngine engine = LSMEngine.open(dir, config)) {
                for (int i = 0; i < 100; i++) {
                    byte[] value = new byte[100];
                    value[0] = (byte) i;
                    engine.put("counter", value);

                    long walSize = Files.size(dir.resolve("wal.log"));
                    assertTrue(walSize / 4 < config.memtableFlushBytes, "WAL must stay bounded after write " + i + ", actual size: " + walSize);
                    largest = Math.max(largest, walSize);
                }
                engine.closeAbruptly();
            }

            assertTrue(largest > 3 * config.memtableFlushBytes,
                    "the default limit is four times memtableFlushBytes, largest log: " + largest);

            try (LSMEngine engine = LSMEngine.open(dir, config)) {
                byte[] actual = engine.get("counter");
                assertArrayEquals(expected, actual, "latest overwritten value survives reopen");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void explicitWalLimitTriggersFlush() throws IOException {
        Path dir = tempDir();
        try {
            LSMEngine.Config config = new LSMEngine.Config();
            config.memtableFlushBytes = 1L << 20;
            config.walFlushBytes = 1024;

            try (LSMEngine engine = LSMEngine.open(dir, config)) {
                for (int i = 0; i < 8; i++) {
                    byte[] value = new byte[100];
                    value[0] = (byte) i;
                    engine.put("counter", value);
                }

                assertEquals(984L, Files.size(dir.resolve("wal.log")), "WAL size before reaching threshold");
                assertEquals(0L, tableCount(dir), "WAL must not trigger premature flush");
                engine.put("counter", new byte[100]);
                assertEquals(0L, Files.size(dir.resolve("wal.log")), "WAL must rotate after reaching explicit threshold");
                assertEquals(1L, tableCount(dir), "explicit WAL threshold triggers memtable flush");
                engine.put("counter", new byte[100]);
                assertEquals(123L, Files.size(dir.resolve("wal.log")), "WAL starts accumulating again after rotation");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void defaultWalLimitPreservesMemtableFlushBehaviour() throws IOException {
        Path dir = tempDir();
        try {
            LSMEngine.Config config = new LSMEngine.Config();
            config.memtableFlushBytes = 2L << 20;
            // Default WAL limit is used (no explicit walFlushBytes set)

            byte[] value = new byte[100];

            int entrySize = key(0).getBytes(StandardCharsets.UTF_8).length + value.length + 64;
            long entriesToFlush = Math.ceilDiv(config.memtableFlushBytes, entrySize);

            try (LSMEngine engine = LSMEngine.open(dir, config)) {
                for (int i = 0; i < entriesToFlush - 1; i++) {
                    engine.put(key(i), value);
                }

                assertEquals(0L, tableCount(dir), "default WAL limit must not trigger premature flush");
                engine.put(key((int) entriesToFlush - 1), value);
                assertEquals(1L, tableCount(dir), "memtable threshold triggers flush");
                assertEquals(0L, Files.size(dir.resolve("wal.log")), "WAL resets after memtable flush");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void oversizedWalFlushesOnNextWrite() throws IOException {
        Path dir = tempDir();

        try {
            LSMEngine.Config config = new LSMEngine.Config();
            config.memtableFlushBytes = 2L << 20;
            config.walFlushBytes = 4096;

            try (LSMEngine engine = LSMEngine.open(dir, config)) {
                for (int i = 0; i < 20; i++) {
                    byte[] value = new byte[100];
                    value[0] = (byte) i;
                    engine.put("counter", value);
                }

                assertEquals(2460L, Files.size(dir.resolve("wal.log")),"WAL accumulates records before crash");
                assertEquals(0L, tableCount(dir),"memtable has not been flushed");
                engine.closeAbruptly();
            }

            config.walFlushBytes = 1024;

            byte[] latest = new byte[100];
            latest[0] = 20;

            try (LSMEngine reopened = LSMEngine.open(dir, config)) {
                assertEquals(2460L, Files.size(dir.resolve("wal.log")),"existing WAL survives reopening");
                assertEquals(0L, tableCount(dir),"reopening does not trigger premature flush");
                reopened.put("counter", latest);
                assertEquals(0L, Files.size(dir.resolve("wal.log")), "oversized WAL triggers flush on next write");
                assertEquals(1L, tableCount(dir), "recovered memtable is flushed to SSTable");
                reopened.closeAbruptly();
            }

            try (LSMEngine reopened = LSMEngine.open(dir, config)) {
                assertArrayEquals(latest, reopened.get("counter"), "latest value survives recovery and flush");
            }

        } finally {
            deleteRecursively(dir);
        }
    }


    @FunctionalInterface
    private interface IOAction {
        void run() throws IOException;
    }

    private static void assertRejectsIllegalArg(IOAction action, String argName, String context) throws IOException {
        try {
            action.run();
        } catch (IllegalArgumentException e) {
            assertNotNull(e.getMessage(), context + " exception message");
            assertTrue(e.getMessage().contains(argName),
                    context + " message must name '" + argName + "', got: " + e.getMessage());
            return;
        }
        throw new AssertionError(context + " must throw IllegalArgumentException");
    }
    private static Path tempDir() throws IOException {
        return Files.createTempDirectory("flashkv-engine-test");
    }

    private static void deleteRecursively(Path dir) throws IOException {
        if (!Files.exists(dir)) {
            return;
        }
        try (Stream<Path> paths = Files.walk(dir)) {
            paths.sorted(Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (IOException ignored) {
                    // Best effort cleanup.
                }
            });
        }
    }

    private static String key(int n) {
        return String.format("key-%05d", n);
    }

    private static byte[] value(int n) {
        return ("value-" + n).getBytes(StandardCharsets.UTF_8);
    }

    private EngineTest() {
    }
}
