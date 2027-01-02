package com.sidhvik.flashkv.sstable;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.zip.DataFormatException;
import java.util.zip.Deflater;
import java.util.zip.Inflater;

/** Deflate compression of one SSTable data block. */
public final class BlockCompression {

    private BlockCompression() {
    }

    public static byte[] compress(byte[] block) {
        Deflater deflater = new Deflater();
        try {
            deflater.setInput(block);
            deflater.finish();
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            byte[] buffer = new byte[4096];
            while (!deflater.finished()) {
                out.write(buffer, 0, deflater.deflate(buffer));
            }
            return out.toByteArray();
        } finally {
            deflater.end();
        }
    }

    /** Inflates a block that must be exactly {@code length} bytes long once inflated. */
    public static byte[] decompress(byte[] compressed, int length) throws IOException {
        // Deflate shrinks data at most 1,032 times, so check before allocating.
        if (length < 0 || length > compressed.length * 1032L) {
            throw new IOException("Damaged compressed block: impossible length " + length);
        }
        Inflater inflater = new Inflater();
        try {
            inflater.setInput(compressed);
            byte[] block = new byte[length];
            int filled = 0;
            while (filled < length) {
                int read = inflater.inflate(block, filled, length - filled);
                if (read == 0) {
                    break;
                }
                filled += read;
            }
            // One spare byte tells a block of the right length from a longer one.
            if (filled != length || inflater.inflate(new byte[1]) != 0
                    || !inflater.finished() || inflater.getRemaining() != 0) {
                throw new IOException("Damaged compressed block: expected " + length + " bytes");
            }
            return block;
        } catch (DataFormatException e) {
            throw new IOException("Damaged compressed block", e);
        } finally {
            inflater.end();
        }
    }
}
