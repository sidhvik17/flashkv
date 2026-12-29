package com.sidhvik.flashkv.test;

import com.sidhvik.flashkv.engine.LSMEngine;

import java.io.IOException;
import java.nio.file.Files;
import java.util.Base64;
import java.util.TreeMap;

import static com.sidhvik.flashkv.test.Asserts.*;
import static java.nio.charset.StandardCharsets.UTF_8;

public final class OldStoreTest {

    // Written by a5a2acedcb5af1fcf18e9c23f7054e620c745777. Never replace these files.
    // When the format changes, add a second store alongside this one.
    private static final String FIRST_TABLE = """
            AAAAA2sxMAAAAAN2MTAAAAADazExAAAAA3YxMQAAAANrMTIAAAADdjEyAAAAA2sxMwAAAAN2MTMA
            AAADazE0AAAAA3YxNAAAAANrMTUAAAADdjE1AAAAA2sxNgAAAAN2MTYAAAADazE3AAAAA3YxNwAA
            AANrMTgAAAADdjE4AAAAA2sxOQAAAAN2MTkAAAADazIwAAAAA3YyMAAAAANrMjEAAAADdjIxAAAA
            A2syMgAAAAN2MjIAAAADazIzAAAAA3YyMwAAAANrMjQAAAADdjI0AAAAA2syNQAAAAN2MjUAAAAD
            azI2AAAAA3YyNgAAAANrMjcAAAADdjI3AAAAA2syOAAAAAN2MjgAAAADazI5AAAAA3YyOQAAAANr
            MzAAAAADdjMwAAAAA2szMQAAAAN2MzEAAAACAAAAA2sxMAAAAAAAAAAAAAAAA2syNgAAAAAAAADg
            AAAA3AAAAAcAAAAEhUIyDjsDUMbWyInDmM90ybfhQzilW6xIAAAAAApeXcMAAAAAAAABNAAAAAAA
            AAFWAAAAFvGlSwE=
            """;

    private static final String SECOND_TABLE = """
            AAAABWNhZsOpAAAAAAAAAANrMTEAAAAFdGFibGUAAAADazEy/////wAAAAEAAAAFY2Fmw6kAAAAA
            AAAAAAAAAEAAAAAHAAAAAUMAlCGIRkRkAAAAAAAAACgAAAAAAAAAPQAAAAPxpUsB
            """;

    private static final String LOG = """
            AAAADjGdfncAAAADazEzAAAAA2xvZwAAAAsphUS9AAAAA2sxNP////8AAAAONx167wAAAANrMzIA
            AAADbmV3
            """;

    public static void run() throws IOException {
        var dir = Files.createTempDirectory("flashkv-old-store");
        try {
            var decoder = Base64.getMimeDecoder();
            Files.write(dir.resolve("sstable-0000000000000001.db"), decoder.decode(FIRST_TABLE));
            Files.write(dir.resolve("sstable-0000000000000002.db"), decoder.decode(SECOND_TABLE));
            Files.write(dir.resolve("wal.log"), decoder.decode(LOG));

            var expected = new TreeMap<String, String>();
            for (int i = 10; i < 32; i++) {
                expected.put("k" + i, "v" + i);
            }
            expected.put("k11", "table");
            expected.remove("k12");
            expected.put("caf\u00e9", "");
            expected.put("k13", "log");
            expected.remove("k14");
            expected.put("k32", "new");

            try (var db = LSMEngine.open(dir)) {
                for (var entry : expected.entrySet()) {
                    String key = entry.getKey();
                    assertArrayEquals(entry.getValue().getBytes(UTF_8), db.get(key), "get " + key);
                }
                assertNull(db.get("k12"), "deleted in the second table");
                assertNull(db.get("k14"), "deleted in the log");

                var rows = db.scan("", "\uffff");
                assertEquals(expected.size(), rows.size(), "scan size");
                int index = 0;
                for (var entry : expected.entrySet()) {
                    var row = rows.get(index++);
                    assertEquals(entry.getKey(), row.key(), "scan key");
                    assertArrayEquals(entry.getValue().getBytes(UTF_8), row.value(), "scan " + row.key());
                }
            }
        } finally {
            try (var files = Files.list(dir)) {
                for (var file : files.toList()) {
                    Files.delete(file);
                }
            }
            Files.delete(dir);
        }
    }
}
