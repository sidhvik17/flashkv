package com.sidhvik.flashkv.wal;

import com.sidhvik.flashkv.core.FileSync;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.Closeable;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.function.BiConsumer;
import java.util.zip.CRC32;

/**
 * Write-ahead log: every mutation is appended here before it touches the
 * memtable, so a crash never loses acknowledged writes — on restart the log
 * is replayed to rebuild the memtable.
 *
 * Record layout: [payloadLen:int][crc32:int][payload]
 * Payload layout: [keyLen:int][keyBytes][valueLen:int][valueBytes]
 * where valueLen == -1 encodes a tombstone (delete).
 *
 * The CRC lets replay detect a torn write at the tail (crash mid-append) and
 * stop cleanly instead of reading garbage.
 */
public final class WriteAheadLog implements Closeable {

    private static final int MAX_SANE_RECORD_BYTES = 64 * 1024 * 1024;

    private final Path path;
    private final boolean syncOnWrite;
    private FileOutputStream fileOut;
    private DataOutputStream out;
    private long sizeBytes;
    private boolean appendFailed;

    public WriteAheadLog(Path path) throws IOException {
        this(path, false);
    }

    public WriteAheadLog(Path path, boolean syncOnWrite) throws IOException {
        this.path = path;
        this.syncOnWrite = syncOnWrite;
        openForAppend();
    }

    /** Append one mutation. A null value records a tombstone. */
    public void append(String key, byte[] value) throws IOException {
        if (appendFailed) {
            throw new IOException("WAL unavailable after a previous write or rotation failure. "
                    + "Call engine.flush() after resolving the storage error.");
        }
        byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
        long payloadSize = 2L * Integer.BYTES + keyBytes.length + (value == null ? 0 : value.length);
        if (payloadSize > MAX_SANE_RECORD_BYTES) {
            throw new IllegalArgumentException("WAL payload exceeds the limit of "
                    + MAX_SANE_RECORD_BYTES + " bytes");
        }

        int payloadLength = (int) payloadSize;
        int valueLength = value == null ? -1 : value.length;

        CRC32 crc = new CRC32();
        updateInt(crc, keyBytes.length);
        crc.update(keyBytes);
        updateInt(crc, valueLength);
        if (value != null) {
            crc.update(value);
        }

        // Never acknowledge a later record behind a possibly incomplete write.
        appendFailed = true;
        out.writeInt(payloadLength);
        out.writeInt((int) crc.getValue());
        out.writeInt(keyBytes.length);
        out.write(keyBytes);
        out.writeInt(valueLength);
        if (value != null) {
            out.write(value);
        }
        out.flush();
        sizeBytes += 2L * Integer.BYTES + payloadLength;
        if (syncOnWrite) {
            fileOut.getFD().sync();
        }
        appendFailed = false;
    }

    private static void updateInt(CRC32 crc, int value) {
        crc.update((value >>> 24) & 0xFF);
        crc.update((value >>> 16) & 0xFF);
        crc.update((value >>> 8) & 0xFF);
        crc.update(value & 0xFF);
    }

    /**
     * Replay all intact records into the consumer, stopping at the first
     * torn or corrupt record. Returns the number of records replayed.
     */
    public static int replay(Path path, BiConsumer<String, byte[]> consumer) throws IOException {
        return replay(path, consumer, false);
    }

    /** Replay and remove any torn or corrupt tail before the engine opens the log for append. */
    public static void recover(Path path, BiConsumer<String, byte[]> consumer) throws IOException {
        replay(path, consumer, true);
    }

    private static int replay(Path path, BiConsumer<String, byte[]> consumer, boolean repair) throws IOException {
        if (Files.notExists(path)) {
            return 0;
        }
        int replayed = 0;
        long fileSize = Files.size(path);
        long validBytes = 0;
        try (DataInputStream in = new DataInputStream(
                new BufferedInputStream(new FileInputStream(path.toFile())))) {
            while (true) {
                int length;
                try {
                    length = in.readInt();
                } catch (EOFException endOfLog) {
                    break;
                }
                if (length <= 0 || length > MAX_SANE_RECORD_BYTES
                        || length > fileSize - validBytes - 2L * Integer.BYTES) {
                    break;
                }
                int storedCrc;
                byte[] payload = new byte[length];
                try {
                    storedCrc = in.readInt();
                    in.readFully(payload);
                } catch (EOFException tornWrite) {
                    break;
                }
                CRC32 crc = new CRC32();
                crc.update(payload);
                if ((int) crc.getValue() != storedCrc) {
                    break;
                }

                DataInputStream record = new DataInputStream(new java.io.ByteArrayInputStream(payload));
                byte[] keyBytes = new byte[record.readInt()];
                record.readFully(keyBytes);
                int valueLength = record.readInt();
                byte[] value = null;
                if (valueLength >= 0) {
                    value = new byte[valueLength];
                    record.readFully(value);
                }
                consumer.accept(new String(keyBytes, StandardCharsets.UTF_8), value);
                replayed++;
                // Buffered reads can run ahead. Count only the length, CRC and payload we accepted.
                validBytes += 2L * Integer.BYTES + length;
            }
        }
        if (repair && validBytes < Files.size(path)) {
            try (FileChannel channel = FileChannel.open(path, StandardOpenOption.WRITE)) {
                channel.truncate(validBytes);
            }
        }
        return replayed;
    }

    /**
     * Discard the log and start a fresh one. Called after the memtable it
     * covers has been durably flushed to an SSTable.
     */
    public void rotate() throws IOException {
        appendFailed = true;
        out.close();
        Files.deleteIfExists(path);
        openForAppend();
    }

    /** True when a failed write or rotation blocks further appends. */
    public boolean needsRotation() {
        return appendFailed;
    }

    public long sizeBytes() {
        return sizeBytes;
    }

    @Override
    public void close() throws IOException {
        out.close();
    }

    private void openForAppend() throws IOException {
        sizeBytes = Files.exists(path) ? Files.size(path) : 0L;
        fileOut = new FileOutputStream(path.toFile(), true);
        if (syncOnWrite) {
            // An existing WAL may have been created with sync disabled.
            try {
                FileSync.syncDirectory(path.toAbsolutePath().getParent());
            } catch (IOException e) {
                try {
                    fileOut.close();
                } catch (IOException closeFailure) {
                    e.addSuppressed(closeFailure);
                }
                throw e;
            }
        }
        out = new DataOutputStream(new BufferedOutputStream(fileOut));
        appendFailed = false;
    }
}
