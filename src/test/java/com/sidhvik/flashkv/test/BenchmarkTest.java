package com.sidhvik.flashkv.test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.sidhvik.flashkv.bench.Benchmark;
import static com.sidhvik.flashkv.test.Asserts.assertEquals;
import static com.sidhvik.flashkv.test.Asserts.assertTrue;

public final class BenchmarkTest {

    private static final Pattern MISS_RATE =
            Pattern.compile("read misses\\s*:\\s*([\\d,]+) ops/s");
    private static final Pattern SCAN_RATE =
            Pattern.compile("range scans\\s*:\\s*([\\d,]+) ops/s");

    public static void run() throws Exception {
        rangeScansWorkForDifferentOperationCounts();
        invalidArgumentsPrintUsageAndDoNotCreateTempDirectories();
        missingKeysLieBetweenStoredKeysAndReadsUseSSTables();
        oneOperationRunsMissPhaseAndCleansUp();
        syncFlagEnablesSyncedWrites();
    }

    private static void rangeScansWorkForDifferentOperationCounts()
            throws IOException, InterruptedException {
        assertRangeScansWork(1);
        assertRangeScansWork(50);
        assertRangeScansWork(2000);
    }

    private static void assertRangeScansWork(int numOps)
            throws IOException, InterruptedException {
        ProcessResult result = runBenchmark(String.valueOf(numOps));

        assertEquals(0, result.exitCode(),
                "range-scan benchmark succeeds with " + numOps
                        + " operations: " + result.output());

        Matcher scanRate = SCAN_RATE.matcher(result.output());
        assertTrue(scanRate.find(),
                "benchmark reports range scans: " + result.output());

        assertTrue(Long.parseLong(scanRate.group(1).replace(",", "")) > 0,
                "range scans perform operations: " + result.output());
    }

    private static void invalidArgumentsPrintUsageAndDoNotCreateTempDirectories()
            throws IOException, InterruptedException {
        for (String[] args : new String[][]{
                {"0"}, {"-3"}, {"abc"}, {"1", "2"},
                {"0", "--sync"}, {"abc", "--sync"}, {"1", "2", "--sync"},
                {"--sync", "--sync"}, {"--fsync"}}) {
            ProcessResult result = runBenchmark(args);
            assertEquals(1, result.exitCode(), "invalid arguments exit with code 1");
            assertTrue(result.output().contains("Usage:"),
                    "invalid arguments print usage: " + result.output());
            assertTrue(!result.output().contains("Exception"),
                    "invalid arguments do not print a stack trace: " + result.output());
        }
    }

    private static void missingKeysLieBetweenStoredKeysAndReadsUseSSTables()
            throws IOException, InterruptedException {
        String missingKey = Benchmark.missingKey(5);
        assertTrue("user:000000000005".compareTo(missingKey) < 0
                        && missingKey.compareTo("user:000000000006") < 0,
                "missing key lies between stored keys: " + missingKey);

        ProcessResult result = runBenchmark("20");
        assertEquals(0, result.exitCode(), "benchmark succeeds: " + result.output());
        assertTrue(result.output().contains("sstables: 1 (20 entries)"),
                "benchmark flushes to an SSTable before misses: " + result.output());
    }

    private static void oneOperationRunsMissPhaseAndCleansUp()
            throws IOException, InterruptedException {
        ProcessResult result = runBenchmark("1");

        assertEquals(0, result.exitCode(), "one-operation benchmark succeeds: " + result.output());
        Matcher missRate = MISS_RATE.matcher(result.output());
        assertTrue(missRate.find(), "benchmark reports the absent-key phase");
        assertTrue(Long.parseLong(missRate.group(1).replace(",", "")) > 0,
                "absent-key phase performs at least one operation: " + result.output());
        assertTrue(result.output().contains("sync on write: off"),
                "sync is off by default: " + result.output());
    }

    private static void syncFlagEnablesSyncedWrites()
            throws IOException, InterruptedException {
        ProcessResult explicitCount = runBenchmark("5", "--sync");
        assertEquals(0, explicitCount.exitCode(),
                "sync benchmark succeeds: " + explicitCount.output());
        assertTrue(explicitCount.output().contains(" 5 ops, "),
                "sync benchmark keeps the given count: " + explicitCount.output());
        assertTrue(explicitCount.output().contains("sync on write: on"),
                "sync benchmark reports its mode: " + explicitCount.output());
    }

    private static ProcessResult runBenchmark(String... args)
            throws IOException, InterruptedException {
        String javaExecutable = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        // Concurrent benchmark runs must not affect the cleanup check.
        Path tempDir = Files.createTempDirectory("benchmark-test");
        try {
            ProcessBuilder builder = new ProcessBuilder(javaExecutable, "-Duser.language=en",
                    "-Djava.io.tmpdir=" + tempDir, "-cp", System.getProperty("java.class.path"),
                    Benchmark.class.getName());
            builder.command().addAll(java.util.List.of(args));
            Process process = builder.redirectErrorStream(true).start();
            String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            return new ProcessResult(process.waitFor(), output);
        } finally {
            Files.delete(tempDir); // Fails if the benchmark left any files behind.
        }
    }

    private record ProcessResult(int exitCode, String output) {
    }

    private BenchmarkTest() {
    }
}
