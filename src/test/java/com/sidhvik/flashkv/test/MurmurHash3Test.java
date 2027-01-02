package com.sidhvik.flashkv.test;

import com.sidhvik.flashkv.filter.MurmurHash3;
import java.util.Arrays;
import java.nio.charset.StandardCharsets;

import static com.sidhvik.flashkv.test.Asserts.*;

public final class MurmurHash3Test {

    public static void run() {
        byte[] data = {
            (byte) 0x80, (byte) 0x91,
            (byte) 0xa2, (byte) 0xb3,
            (byte) 0xc4, (byte) 0xd5,
            (byte) 0xe6, (byte) 0xfe
        };

        // Reference values generated using Python mmh3 5.3.1
        // MurmurHash3 x86_32, seed 0, for input lengths 0 to 8.
        int[] expected = {
            0x00000000, 0x0feb9e1d, 0x9426718e,
            0x249d6adc, 0x766586ed, 0x819b838f,
            0x2ff80db6, 0x1d072fd7, 0x144cb16f
        };

        for (int n = 0; n <= 8; n++) {
            byte[] input = Arrays.copyOf(data, n);
            assertEquals(expected[n], MurmurHash3.hash(input, 0),
                    "Hash mismatch for length " + n);
        }

        // Additional reference values from issue #23.
        assertEquals(0x514e28b7, MurmurHash3.hash(new byte[]{}, 1),
                "Empty input with seed 1");

        assertEquals(0x248bfa47,
                MurmurHash3.hash("hello".getBytes(StandardCharsets.UTF_8), 0),
                "ASCII input");
    }

    private MurmurHash3Test() {
    }
}