package com.sidhvik.flashkv.core;

import java.io.IOException;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

public final class FileSync {

    private FileSync() {
    }

    /** Makes directory entry changes durable. Windows cannot open a folder for this, so it is skipped there. */
    public static void syncDirectory(Path dir) throws IOException {
        if (dir == null || System.getProperty("os.name", "").startsWith("Windows")) {
            return;
        }
        // A FileChannel throws ClosedByInterruptException while the thread's interrupt flag is
        // set (for example after shutdownNow()), and also when the interrupt arrives during force.
        // Clear the flag and try again until the sync is done, then set the flag again.
        boolean interrupted = false;
        try {
            while (true) {
                interrupted |= Thread.interrupted();
                try (FileChannel channel = FileChannel.open(dir, StandardOpenOption.READ)) {
                    channel.force(true);
                    return;
                } catch (ClosedByInterruptException e) {
                    interrupted = true;
                }
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
