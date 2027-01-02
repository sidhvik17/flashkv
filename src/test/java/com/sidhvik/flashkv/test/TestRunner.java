package com.sidhvik.flashkv.test;

import com.sidhvik.flashkv.engine.BackgroundMaintenanceTest;

import java.io.PrintStream;
import java.util.LinkedHashMap;
import java.util.Map;

/** Zero-dependency test runner: java -cp out com.sidhvik.flashkv.test.TestRunner */
public final class TestRunner {

    interface TestCase {
        void run() throws Exception;
    }

    public static void main(String[] args) {
        System.exit(run(args, System.out));
    }

    static int run(String[] names, PrintStream out) {
        Map<String, TestCase> tests = new LinkedHashMap<>();
        tests.put("EntryTest", EntryTest::run);
        tests.put("TestRunnerTest", TestRunnerTest::run);
        tests.put("SkipListTest", SkipListTest::run);
        tests.put("BloomFilterTest", BloomFilterTest::run);
        tests.put("MurmurHash3Test", MurmurHash3Test::run);
        tests.put("LRUCacheTest", LRUCacheTest::run);
        tests.put("WALTest", WALTest::run);
        tests.put("SSTableTest", SSTableTest::run);
        tests.put("ScanTest", ScanTest::run);
        tests.put("EngineTest", EngineTest::run);
        tests.put("OldStoreTest", OldStoreTest::run);
        tests.put("BenchmarkTest", BenchmarkTest::run);
        tests.put("ConcurrencyTest", ConcurrencyTest::run);
        tests.put("BackgroundMaintenanceTest", BackgroundMaintenanceTest::run);
        tests.put("FlashKVTest", FlashKVTest::run);

        return run(names, out, tests);
    }

    static int run(String[] names, PrintStream out, Map<String, TestCase> tests) {
        Map<String, TestCase> selected = tests;
        if (names.length > 0) {
            selected = new LinkedHashMap<>();
            for (String name : names) {
                if (!tests.containsKey(name)) {
                    out.println("Unknown test suite: '" + name + "'");
                    out.println("Available suites: " + String.join(", ", tests.keySet()));
                    return 1;
                }
                selected.put(name, tests.get(name));
            }
        }

        int failures = 0;
        for (Map.Entry<String, TestCase> test : selected.entrySet()) {
            long start = System.nanoTime();
            try {
                test.getValue().run();
                long millis = (System.nanoTime() - start) / 1_000_000;
                out.printf("PASS  %-16s (%d ms)%n", test.getKey(), millis);
            } catch (Throwable t) {
                failures++;
                out.printf("FAIL  %-16s : %s%n", test.getKey(), t);
                t.printStackTrace(out);
            }
        }

        out.println();
        if (failures == 0) {
            if (names.length == 0) {
                out.println("All " + tests.size() + " test suites passed.");
            } else {
                out.println(selected.size() + " of " + tests.size() + " test suites ran and passed.");
            }
        } else {
            out.println(failures + " of " + selected.size() + " test suites FAILED.");
        }
        return failures == 0 ? 0 : 1;
    }

    private TestRunner() {
    }
}
