package com.sidhvik.flashkv.test;

import java.util.LinkedHashMap;
import java.util.Map;

/** Zero-dependency test runner: java -cp out com.sidhvik.flashkv.test.TestRunner */
public final class TestRunner {

    interface TestCase {
        void run() throws Exception;
    }

    public static void main(String[] args) {
        Map<String, TestCase> tests = new LinkedHashMap<>();
        tests.put("EntryTest", EntryTest::run);
        tests.put("SkipListTest", SkipListTest::run);
        tests.put("BloomFilterTest", BloomFilterTest::run);
        tests.put("LRUCacheTest", LRUCacheTest::run);
        tests.put("WALTest", WALTest::run);
        tests.put("BlockCompressionTest", BlockCompressionTest::run);
        tests.put("SSTableTest", SSTableTest::run);
        tests.put("EngineTest", EngineTest::run);
        tests.put("BenchmarkTest", BenchmarkTest::run);
        tests.put("FlashKVTest", FlashKVTest::run);

        int failures = 0;
        for (Map.Entry<String, TestCase> test : tests.entrySet()) {
            long start = System.nanoTime();
            try {
                test.getValue().run();
                long millis = (System.nanoTime() - start) / 1_000_000;
                System.out.printf("PASS  %-16s (%d ms)%n", test.getKey(), millis);
            } catch (Throwable t) {
                failures++;
                System.out.printf("FAIL  %-16s : %s%n", test.getKey(), t);
                t.printStackTrace(System.out);
            }
        }

        System.out.println();
        if (failures == 0) {
            System.out.println("All " + tests.size() + " test suites passed.");
        } else {
            System.out.println(failures + " of " + tests.size() + " test suites FAILED.");
        }
        System.exit(failures == 0 ? 0 : 1);
    }

    private TestRunner() {
    }
}
