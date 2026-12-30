package com.sidhvik.flashkv.test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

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
        oneOperationRunsMissPhaseAndCleansUp();
    }

    private static void rangeScansWorkForDifferentOperationCounts()
            throws IOException, InterruptedException {
        assertRangeScansWork(1);
        assertRangeScansWork(50);
        assertRangeScansWork(2000);
    }

    private static void invalidArgumentsPrintUsageAndDoNotCreateTempDirectories()
            throws IOException, InterruptedException {
        Set<String> tempDirs = benchmarkTempDirectories();
        for (String[] args : new String[][]{{"0"}, {"-3"}, {"abc"}, {"1", "2"}}) {
            ProcessResult result = runBenchmark(args);
            assertEquals(1, result.exitCode(), "invalid arguments exit with code 1");
            assertTrue(result.output().contains("Usage:"),
                    "invalid arguments print usage: " + result.output());
            assertTrue(!result.output().contains("Exception"),
                    "invalid arguments do not print a stack trace: " + result.output());
            assertEquals(tempDirs, benchmarkTempDirectories(),
                    "invalid arguments do not leave temporary directories");
        }
    }

    private static void assertRangeScansWork(int numOps)
            throws IOException, InterruptedException {
        Set<String> tempDirs = benchmarkTempDirectories();
        ProcessResult result = runBenchmark(String.valueOf(numOps));

        assertEquals(0, result.exitCode(),
                "range-scan benchmark succeeds with " + numOps
                        + " operations: " + result.output());

        Matcher scanRate = SCAN_RATE.matcher(result.output());
        assertTrue(scanRate.find(),
                "benchmark reports range scans: " + result.output());

        assertTrue(Long.parseLong(scanRate.group(1).replace(",", "")) > 0,
                "range scans perform operations: " + result.output());

        assertEquals(tempDirs, benchmarkTempDirectories(),
                "range-scan benchmark cleans up temporary directories");
    }

    private static void oneOperationRunsMissPhaseAndCleansUp()
            throws IOException, InterruptedException {
        Set<String> tempDirs = benchmarkTempDirectories();
        ProcessResult result = runBenchmark("1");

        assertEquals(0, result.exitCode(), "one-operation benchmark succeeds: " + result.output());
        Matcher missRate = MISS_RATE.matcher(result.output());
        assertTrue(missRate.find(), "benchmark reports the absent-key phase");
        assertTrue(Long.parseLong(missRate.group(1).replace(",", "")) > 0,
                "absent-key phase performs at least one operation: " + result.output());
        assertEquals(tempDirs, benchmarkTempDirectories(),
                "successful benchmark removes its temporary directory");
    }

    private static ProcessResult runBenchmark(String... args)
            throws IOException, InterruptedException {
        String javaExecutable = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        ProcessBuilder builder = new ProcessBuilder(javaExecutable, "-Duser.language=en", "-cp",
                System.getProperty("java.class.path"), Benchmark.class.getName());
        builder.command().addAll(java.util.List.of(args));
        Process process = builder.redirectErrorStream(true).start();
        String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        return new ProcessResult(process.waitFor(), output);
    }

    private static Set<String> benchmarkTempDirectories() throws IOException {
        Path tempDir = Path.of(System.getProperty("java.io.tmpdir"));
        try (Stream<Path> paths = Files.list(tempDir)) {
            return paths.map(path -> path.getFileName().toString())
                    .filter(name -> name.startsWith("flashkv-bench"))
                    .collect(Collectors.toSet());
        }
    }

    private record ProcessResult(int exitCode, String output) {
    }

    private BenchmarkTest() {
    }
}
