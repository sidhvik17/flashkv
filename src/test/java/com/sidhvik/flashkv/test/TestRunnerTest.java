package com.sidhvik.flashkv.test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static com.sidhvik.flashkv.test.Asserts.*;
import static java.nio.charset.StandardCharsets.UTF_8;

public final class TestRunnerTest {

    public static void run() {
        selectsNamedSuites();
        rejectsUnknownNamesBeforeRunning();
        runsAllWithoutNames();
        reportsFailures();
        selectsRegisteredSuites();
    }

    private static void selectsNamedSuites() {
        AtomicInteger first = new AtomicInteger();
        AtomicInteger second = new AtomicInteger();
        Map<String, TestRunner.TestCase> tests = new LinkedHashMap<>();
        tests.put("First", first::incrementAndGet);
        tests.put("Second", second::incrementAndGet);

        Result result = run(new String[]{"Second", "Second"}, tests);
        assertEquals(0, result.code(), "selected suite exit code");
        assertEquals(0, first.get(), "unselected suite did not run");
        assertEquals(1, second.get(), "selected suite ran once");
        assertTrue(result.output().contains("1 of 2 test suites ran and passed."), "partial summary");
        assertTrue(!result.output().contains("All "), "partial run is not reported as all");
    }

    private static void rejectsUnknownNamesBeforeRunning() {
        AtomicInteger calls = new AtomicInteger();
        Map<String, TestRunner.TestCase> tests = Map.of("EntryTest", calls::incrementAndGet);
        for (String unknown : new String[]{"entrytest", ""}) {
            Result result = run(new String[]{"EntryTest", unknown}, tests);
            assertEquals(1, result.code(), "unknown suite exit code");
            assertEquals(0, calls.get(), "no suites run for an invalid selection");
            assertTrue(result.output().contains("Unknown test suite: '" + unknown + "'"), "unknown name");
            assertTrue(result.output().contains("Available suites: EntryTest"), "available names");
        }
    }

    private static void runsAllWithoutNames() {
        AtomicInteger calls = new AtomicInteger();
        Map<String, TestRunner.TestCase> tests = new LinkedHashMap<>();
        tests.put("First", calls::incrementAndGet);
        tests.put("Second", calls::incrementAndGet);
        Result result = run(new String[0], tests);
        assertEquals(0, result.code(), "all suites exit code");
        assertEquals(2, calls.get(), "all suites ran");
        assertTrue(result.output().contains("All 2 test suites passed."), "full summary");
    }

    private static void reportsFailures() {
        Map<String, TestRunner.TestCase> tests = Map.of("Broken", () -> {
            throw new IllegalStateException("broken");
        });
        Result result = run(new String[]{"Broken"}, tests);
        assertEquals(1, result.code(), "failed suite exit code");
        assertTrue(result.output().contains("FAIL  Broken"), "failed suite name");
        assertTrue(result.output().contains("IllegalStateException: broken"), "failure details");
        assertTrue(result.output().contains("1 of 1 test suites FAILED."), "failure summary");
    }

    private static void selectsRegisteredSuites() {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (PrintStream out = new PrintStream(bytes, true, UTF_8)) {
            assertEquals(0, TestRunner.run(new String[]{"EntryTest"}, out), "registered suite");
        }
        assertTrue(bytes.toString(UTF_8).contains("1 of "), "registered partial run");
    }

    private static Result run(String[] names, Map<String, TestRunner.TestCase> tests) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        int code;
        try (PrintStream out = new PrintStream(bytes, true, UTF_8)) {
            code = TestRunner.run(names, out, tests);
        }
        return new Result(code, bytes.toString(UTF_8));
    }

    private record Result(int code, String output) {
    }
}
