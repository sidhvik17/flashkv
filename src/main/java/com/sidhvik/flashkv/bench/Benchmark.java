package com.sidhvik.flashkv.bench;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Locale;
import java.util.Random;
import java.util.stream.Stream;

import com.sidhvik.flashkv.engine.LSMEngine;

/**
 * Throughput and latency benchmark. Usage: java ... Benchmark [numOps] [--sync]
 *
 * With --sync every write is forced to disk before it is acknowledged, so
 * the default is 1,000 operations instead of 100,000.
 *
 * Phases:
 *   1. writes      — N puts with ~100-byte values (exercises WAL, memtable,
 *                    flushes and compactions)
 *   2. random hits — N gets of existing keys (cache + bloom + sparse index)
 *   3. misses      — N/10 gets of absent keys, at least 1 (bloom filter fast path)
 *   4. range scans — N/100 scans of up to 100 consecutive keys (at least 1)
 */
public final class Benchmark {

    private static final int VALUE_SIZE = 100;
    private static final long SEED = 42;
    private static final int DEFAULT_OPS = 100_000;
    /** Smaller because each write waits for the disk. */
    private static final int DEFAULT_SYNC_OPS = 1_000;

    public static void main(String[] args) throws Exception {
        int numOps;
        boolean sync = args.length > 0 && args[args.length - 1].equals("--sync");
        try {
            int numberArgs = sync ? args.length - 1 : args.length;
            if (numberArgs > 1) {
                throw new IllegalArgumentException();
            }
            int defaultOps = sync ? DEFAULT_SYNC_OPS : DEFAULT_OPS;
            numOps = numberArgs == 0 ? defaultOps : Integer.parseInt(args[0]);
            if (numOps <= 0) {
                throw new IllegalArgumentException();
            }
        } catch (IllegalArgumentException e) {
            System.err.println("Usage: java ... Benchmark [positive-number] [--sync]");
            System.exit(1);
            return;
        }

        Path dir = Files.createTempDirectory("flashkv-bench");

        LSMEngine.Config config = new LSMEngine.Config();
        config.syncOnWrite = sync;

        try (LSMEngine engine = LSMEngine.open(dir, config)) {
            Random random = new Random(SEED);
            byte[] value = new byte[VALUE_SIZE];
            random.nextBytes(value);

            int[] order = shuffledRange(numOps, random);

            // Phase 1: writes.
            long[] writeLatencies = new long[numOps];
            long writeStart = System.nanoTime();
            for (int i = 0; i < numOps; i++) {
                long opStart = System.nanoTime();
                engine.put(key(order[i]), value);
                writeLatencies[i] = System.nanoTime() - opStart;
            }
            long writeElapsed = System.nanoTime() - writeStart;

            // Phase 2: random reads of existing keys.
            long[] readLatencies = new long[numOps];
            long readStart = System.nanoTime();
            for (int i = 0; i < numOps; i++) {
                long opStart = System.nanoTime();
                byte[] result = engine.get(key(random.nextInt(numOps)));
                readLatencies[i] = System.nanoTime() - opStart;
                if (result == null) {
                    throw new IllegalStateException("lost a key!");
                }
            }
            long readElapsed = System.nanoTime() - readStart;

            // Phase 3: reads of absent keys (bloom filter shows off here).
            engine.flush();
            int missOps = Math.max(1, numOps / 10);
            String[] missingKeys = new String[missOps];
            for (int i = 0; i < missOps; i++) {
                missingKeys[i] = missingKey(i);
            }
            long missStart = System.nanoTime();
            for (int i = 0; i < missOps; i++) {
                if (engine.get(missingKeys[i]) != null) {
                    throw new IllegalStateException("phantom key!");
                }
            }
            long missElapsed = System.nanoTime() - missStart;

            // Phase 4: range scans.
            int scanOps = Math.max(1, numOps / 100);
            String[] scanFrom = new String[scanOps];
            String[] scanTo = new String[scanOps];
            int[] expectedCounts = new int[scanOps];

            // Precompute scan ranges before timing.
            for (int i = 0; i < scanOps; i++) {
                int start = random.nextInt(numOps);
                int end = Math.min(start + 99, numOps - 1);

                scanFrom[i] = key(start);
                scanTo[i] = key(end);
                expectedCounts[i] = end - start + 1;
            }

            long[] scanLatencies = new long[scanOps];
            long scanElapsed = 0;

            for (int i = 0; i < scanOps; i++) {
                long opStart = System.nanoTime();
                int found = engine.scan(scanFrom[i], scanTo[i]).size();
                scanLatencies[i] = System.nanoTime() - opStart;

                scanElapsed += scanLatencies[i];

                if (found != expectedCounts[i]) {
                    throw new IllegalStateException(
                            "range scan returned wrong number of keys!");
                }
            }

            System.out.println("FlashKV benchmark — " + numOps + " ops, "
                    + VALUE_SIZE + "-byte values, sync on write: " + (config.syncOnWrite ? "on" : "off"));
            System.out.println(engine.stats());
            System.out.println();
            report("writes      ", numOps, writeElapsed, writeLatencies);
            report("random reads", numOps, readElapsed, readLatencies);
            report("read misses ", missOps, missElapsed, null);
            report("range scans ", scanOps, scanElapsed, scanLatencies);
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void report(String label, int ops, long elapsedNanos, long[] latencies) {
        double opsPerSecond = ops / (elapsedNanos / 1_000_000_000.0);
        StringBuilder line = new StringBuilder(String.format(
                "%s : %,10.0f ops/s", label, opsPerSecond));
        if (latencies != null) {
            long[] sorted = latencies.clone();
            Arrays.sort(sorted);
            line.append(String.format("   p50 %(,d ns   p99 %(,d ns   p999 %(,d ns",
                    sorted[(int) (sorted.length * 0.50)],
                    sorted[(int) (sorted.length * 0.99)],
                    sorted[(int) (sorted.length * 0.999)]));
        }
        System.out.println(line);
    }

    private static String key(int i) {
        return String.format(Locale.ROOT, "user:%012d", i);
    }

    public static String missingKey(int i) {
        return key(i) + "x";
    }

    private static int[] shuffledRange(int n, Random random) {
        int[] values = new int[n];
        for (int i = 0; i < n; i++) {
            values[i] = i;
        }
        for (int i = n - 1; i > 0; i--) {
            int j = random.nextInt(i + 1);
            int tmp = values[i];
            values[i] = values[j];
            values[j] = tmp;
        }
        return values;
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
                    // Best effort cleanup of the temp directory.
                }
            });
        }
    }
}
