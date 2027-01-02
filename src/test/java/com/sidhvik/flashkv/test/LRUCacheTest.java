package com.sidhvik.flashkv.test;

import com.sidhvik.flashkv.cache.LRUCache;

import static com.sidhvik.flashkv.test.Asserts.*;

public final class LRUCacheTest {

    public static void run() {
        evictsLeastRecentlyUsed();
        getRefreshesRecency();
        updateDoesNotGrow();
        removeWorks();
        largeValueEvictsMultipleSmallOnes();
        valueAboveLimitIsNotCachedAndRemovesStaleEntry();
        replacingWithLargerValueAccountsAndEvictsLru();
        replacingWithSmallerValueFreesBytes();
        removeFreesBytes();
        zeroWeightEntriesAllowed();
        maxLongWeightLimitDoesNotOverflow();
        rejectsInvalidMaxWeightWeigherAndNegativeWeight();
    }

    private static void evictsLeastRecentlyUsed() {
        LRUCache<String, Integer> cache = new LRUCache<>(3);
        cache.put("a", 1);
        cache.put("b", 2);
        cache.put("c", 3);
        cache.put("d", 4); // evicts "a"
        assertNull(cache.get("a"), "a evicted");
        assertEquals(2, cache.get("b"), "b survives");
        assertEquals(3, cache.size(), "size capped at capacity");
    }

    private static void getRefreshesRecency() {
        LRUCache<String, Integer> cache = new LRUCache<>(3);
        cache.put("a", 1);
        cache.put("b", 2);
        cache.put("c", 3);
        cache.get("a");     // refresh: "b" is now least recent
        cache.put("d", 4);  // evicts "b"
        assertEquals(1, cache.get("a"), "refreshed a survives");
        assertNull(cache.get("b"), "b evicted after refresh of a");
    }

    private static void updateDoesNotGrow() {
        LRUCache<String, Integer> cache = new LRUCache<>(2);
        cache.put("a", 1);
        cache.put("a", 10);
        cache.put("b", 2);
        assertEquals(2, cache.size(), "update reuses slot");
        assertEquals(10, cache.get("a"), "updated value read back");
    }

    private static void removeWorks() {
        LRUCache<String, Integer> cache = new LRUCache<>(2);
        cache.put("a", 1);
        cache.remove("a");
        assertNull(cache.get("a"), "removed key gone");
        assertEquals(0, cache.size(), "size back to zero");
    }

    private static void largeValueEvictsMultipleSmallOnes() {
        LRUCache<String, byte[]> cache = new LRUCache<>(10, (k, v) -> v.length);
        cache.put("a", new byte[3]);
        cache.put("b", new byte[3]);
        cache.put("c", new byte[3]);
        assertEquals(9L, cache.weight(), "three 3-byte entries");

        cache.put("big", new byte[8]); // must evict "a", "b", and "c"
        assertNull(cache.get("a"), "a evicted");
        assertNull(cache.get("b"), "b evicted");
        assertNull(cache.get("c"), "c evicted");
        assertEquals(8, cache.get("big").length, "big survives");
        assertEquals(1, cache.size(), "only big remains");
        assertEquals(8L, cache.weight(), "weight tracks big only");
    }

    private static void valueAboveLimitIsNotCachedAndRemovesStaleEntry() {
        LRUCache<String, byte[]> cache = new LRUCache<>(10, (k, v) -> v.length);
        cache.put("a", new byte[4]);
        cache.put("b", new byte[4]);

        cache.put("too-big", new byte[11]);
        assertNull(cache.get("too-big"), "oversized new entry is not cached");
        assertEquals(8L, cache.weight(), "existing entries stay intact");
        assertEquals(4, cache.get("a").length, "a survives oversized insert");
        assertEquals(4, cache.get("b").length, "b survives oversized insert");

        cache.put("a", new byte[11]);
        assertNull(cache.get("a"), "oversized overwrite removes stale cached entry");
        assertEquals(4, cache.get("b").length, "b stays intact");
        assertEquals(1, cache.size(), "stale entry removed");
        assertEquals(4L, cache.weight(), "weight reduced by removed stale entry");
    }

    private static void replacingWithLargerValueAccountsAndEvictsLru() {
        LRUCache<String, byte[]> cache = new LRUCache<>(10, (k, v) -> v.length);
        cache.put("a", new byte[3]);
        cache.put("b", new byte[3]);
        cache.put("c", new byte[3]);
        assertEquals(9L, cache.weight(), "initial weight");

        cache.put("a", new byte[7]); // refreshes "a", adds +4 (total would be 13) -> evicts LRU "b", keeps "c" (7 + 3 = 10)
        assertEquals(7, cache.get("a").length, "replaced larger entry survives");
        assertNull(cache.get("b"), "b evicted to fit larger a");
        assertEquals(3, cache.get("c").length, "more recent c survives alongside larger a");
        assertEquals(2, cache.size(), "a and c remain");
        assertEquals(10L, cache.weight(), "weight reflects new size");

        cache.put("a", new byte[7]); // same size overwrite does not grow weight
        assertEquals(10L, cache.weight(), "same-size overwrite keeps weight");
        assertEquals(2, cache.size(), "same-size overwrite keeps size");

        cache.put("a", new byte[8]); // 8 + 3 = 11 > 10 -> evicts remaining LRU "c"
        assertEquals(8, cache.get("a").length, "larger replacement survives");
        assertNull(cache.get("c"), "c evicted when a grows to 8");
        assertEquals(1, cache.size(), "only a remains");
        assertEquals(8L, cache.weight(), "weight matches 8-byte replacement");
    }

    private static void replacingWithSmallerValueFreesBytes() {
        LRUCache<String, byte[]> cache = new LRUCache<>(10, (k, v) -> v.length);
        cache.put("a", new byte[8]);
        cache.put("a", new byte[2]);
        assertEquals(2L, cache.weight(), "shrinking entry frees weight");

        cache.put("b", new byte[8]);
        assertEquals(2, cache.get("a").length, "a fits alongside b");
        assertEquals(8, cache.get("b").length, "b fits alongside shrunk a");
        assertEquals(10L, cache.weight(), "weight matches combined entries");
    }

    private static void removeFreesBytes() {
        LRUCache<String, byte[]> cache = new LRUCache<>(10, (k, v) -> v.length);
        cache.put("a", new byte[6]);
        cache.remove("missing");
        assertEquals(6L, cache.weight(), "removing absent key keeps weight");
        cache.remove("a");
        assertEquals(0L, cache.weight(), "removing entry frees its bytes");
        assertEquals(0, cache.size(), "cache empty");

        cache.put("b", new byte[4]);
        cache.put("c", new byte[6]);
        cache.remove("b");
        cache.put("d", new byte[4]);
        cache.put("e", new byte[4]); // too much: "c" has to go
        assertNull(cache.get("c"), "c evicted");
        assertEquals(8L, cache.weight(), "only d and e are left");
    }

    private static void zeroWeightEntriesAllowed() {
        LRUCache<String, byte[]> cache = new LRUCache<>(5, (k, v) -> v.length);
        cache.put("empty", new byte[0]);
        cache.put("full", new byte[5]);
        assertEquals(5L, cache.weight(), "zero-weight entry adds zero bytes");
        assertEquals(2, cache.size(), "both entries fit");
        assertEquals(0, cache.get("empty").length, "empty entry readable");
        assertEquals(5, cache.get("full").length, "full entry readable");

        cache.put("next", new byte[5]); // evicts zero-weight LRU "empty", then "full"
        assertNull(cache.get("empty"), "zero-weight LRU evicted cleanly");
        assertNull(cache.get("full"), "full evicted cleanly");
        assertEquals(5L, cache.weight(), "weight matches next");
    }

    private static void maxLongWeightLimitDoesNotOverflow() {
        long half = Long.MAX_VALUE / 2;
        LRUCache<String, Long> cache = new LRUCache<>(Long.MAX_VALUE, (k, v) -> v);
        cache.put("a", half);
        cache.put("b", half);
        cache.put("c", 10L); // exceeds Long.MAX_VALUE (half + half + 10) -> evicts "a"
        assertNull(cache.get("a"), "a evicted without overflow");
        assertEquals(half, cache.get("b"), "b survives");
        assertEquals(10L, cache.get("c"), "c survives");
        assertEquals(half + 10L, cache.weight(), "exact weight without overflow");
    }

    private static void rejectsInvalidMaxWeightWeigherAndNegativeWeight() {
        assertThrowsIllegalArg(() -> new LRUCache<String, String>(0), "maxWeight=0");
        assertThrowsIllegalArg(() -> new LRUCache<String, String>(-5), "maxWeight=-5");
        assertThrowsIllegalArg(() -> new LRUCache<String, String>(10, null), "null weigher");

        LRUCache<String, Integer> cache = new LRUCache<>(10, (k, v) -> v);
        cache.put("good", 4);
        assertThrowsIllegalArg(() -> cache.put("bad", -1), "negative weight");
        assertEquals(4, cache.get("good"), "failed put leaves existing cache intact");
        assertEquals(4L, cache.weight(), "failed put leaves weight unchanged");
    }

    private static void assertThrowsIllegalArg(Runnable action, String context) {
        try {
            action.run();
        } catch (IllegalArgumentException expected) {
            return;
        }
        throw new AssertionError(context + " must throw IllegalArgumentException");
    }

    private LRUCacheTest() {
    }
}
