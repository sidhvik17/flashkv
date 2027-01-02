package com.sidhvik.flashkv.test;

import com.sidhvik.flashkv.sstable.BlockCompression;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Random;

import static com.sidhvik.flashkv.test.Asserts.*;

public final class BlockCompressionTest {

    public static void run() throws IOException {
        roundTrips();
        shrinksRepeatedText();
        rejectsDamagedBlocks();
    }

    private static void roundTrips() throws IOException {
        byte[] random = new byte[100_000];
        new Random(42).nextBytes(random);
        for (byte[] block : new byte[][] {new byte[0], new byte[] {7}, random}) {
            byte[] compressed = BlockCompression.compress(block);
            assertArrayEquals(block, BlockCompression.decompress(compressed, block.length),
                    "round trip of " + block.length + " bytes");
        }
    }

    private static void shrinksRepeatedText() throws IOException {
        byte[] text = "flashkv ".repeat(1000).getBytes(StandardCharsets.UTF_8);
        byte[] compressed = BlockCompression.compress(text);
        assertTrue(compressed.length < text.length / 10, "repeated text shrinks");
        assertArrayEquals(text, BlockCompression.decompress(compressed, text.length), "text");
    }

    private static void rejectsDamagedBlocks() {
        byte[] block = "some block of entries".getBytes(StandardCharsets.UTF_8);
        byte[] good = BlockCompression.compress(block);
        byte[] badHeader = good.clone();
        badHeader[0] ^= 0x55;

        assertRejected(badHeader, block.length, "bad header");
        assertRejected(Arrays.copyOf(good, good.length - 1), block.length, "truncated");
        assertRejected(Arrays.copyOf(good, good.length + 1), block.length, "trailing byte");
        assertRejected(new byte[0], 0, "no bytes");
        assertRejected(good, block.length - 1, "block longer than stated");
        assertRejected(good, block.length + 1, "block shorter than stated");
        assertRejected(good, -1, "negative length");
        // Must fail before allocating, not with OutOfMemoryError.
        assertRejected(good, Integer.MAX_VALUE, "impossible length");
    }

    private static void assertRejected(byte[] compressed, int length, String message) {
        try {
            BlockCompression.decompress(compressed, length);
        } catch (IOException expected) {
            return;
        }
        throw new AssertionError(message + " was accepted");
    }
}
