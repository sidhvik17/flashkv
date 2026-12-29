package com.sidhvik.flashkv.test;

import com.sidhvik.flashkv.bench.Benchmark;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.sidhvik.flashkv.test.Asserts.*;

public final class BenchmarkTest {

    private static final Pattern MISS_RATE =
            Pattern.compile("read misses\\s*:\\s*([\\d,]+) ops/s");

    public static void run() throws Exception {
        invalidArgumentsPrintUsageAndDoNotCreateTempDirectories();
        missingKeysLieBetweenStoredKeysAndReadsUseSSTables();
        oneOperationRunsMissPhaseAndCleansUp();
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
