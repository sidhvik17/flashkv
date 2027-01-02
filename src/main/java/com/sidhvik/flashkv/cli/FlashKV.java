package com.sidhvik.flashkv.cli;

import com.sidhvik.flashkv.core.Entry;
import com.sidhvik.flashkv.engine.LSMEngine;

import java.io.IOException;
import java.io.InputStream;
import java.io.PrintStream;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Scanner;

/** Interactive REPL over the engine. Usage: java ... FlashKV [dataDir] */
public final class FlashKV {

    private static final String USAGE_MESSAGE = """
            Usage: java -cp out com.sidhvik.flashkv.cli.FlashKV [dataDir]
                   java -cp out com.sidhvik.flashkv.cli.FlashKV (-h | --help)
            """;

    private static final String HELP_MESSAGE = """
            Available commands:
              put <key> <value>  - Store a value
              get <key>          - Retrieve a value
              del <key>          - Delete a key
              scan <from> <to>   - Scan a key range
              stats              - Show database statistics
              flush              - Flush memtable
              compact            - Compact storage
              help               - Show available commands
              exit / quit        - Exit FlashKV
              Keys containing spaces must be enclosed in double quotes.
              Example: put "my key" hello world
            """;

    private static final int MAX_HEX_BYTES = 64;

    public static void main(String[] args) throws Exception {
        int exitCode = run(args, System.in, System.out, System.err);
        if (exitCode != 0) {
            System.exit(exitCode);
        }
    }

    public static int run(String[] args, InputStream in, PrintStream out, PrintStream err) throws Exception {
        if (args.length > 1) {
            err.print(USAGE_MESSAGE);
            return 1;
        }
        if (args.length == 1) {
            if (args[0].equals("--help") || args[0].equals("-h")) {
                out.print(USAGE_MESSAGE);
                return 0;
            }
            if (args[0].startsWith("-")) {
                err.print(USAGE_MESSAGE);
                return 1;
            }
        }

        String folder = args.length == 0 ? "flashkv-data" : args[0];
        Path dir;
        LSMEngine engine;
        boolean newStore;

        try {
            dir = Path.of(folder);
            newStore = !Files.isDirectory(dir) || isNewStore(dir);
            engine = LSMEngine.open(dir);
        } catch (Throwable e) {
            err.println(("Could not open store at " + folder + ": " + e).replaceAll("\\R", " "));
            return 1;
        }

        try (engine) {
            out.println("FlashKV ready at " + dir.toAbsolutePath());

            if (newStore) {
                out.println("This is a new, empty store.");
            }

            if (engine.damagedLog() != null) {
                out.println("Warning: a part of wal.log could not be read. "
                        + "The last changes can be missing. The old file is " + engine.damagedLog());
            }
            out.println("Type 'help' to see available commands.");

            Scanner scanner = new Scanner(in);
            long lineNumber = 0;
            long failures = 0;
            long firstFailureLine = 0;
            while (scanner.hasNextLine()) {
                String line = scanner.nextLine().trim();
                lineNumber++;
                if (line.isEmpty()) {
                    continue;
                }
                CommandResult result;
                try {
                    result = executeCommand(engine, line, out);
                } catch (Throwable t) {
                    out.println("error: " + String.valueOf(t).replaceAll("\\R", " "));
                    result = CommandResult.FAILED;
                }
                if (result == CommandResult.EXIT) {
                    break;
                }
                if (result == CommandResult.FAILED) {
                    if (failures == 0) {
                        firstFailureLine = lineNumber;
                    }
                    failures++;
                }
            }
            if (failures > 0) {
                err.println("Failed commands: " + failures + ", the first one in line " + firstFailureLine);
                return 1;
            }
        }
        return 0;
    }

    private static boolean isNewStore(Path dir) throws IOException {
        try (var files = Files.list(dir)) {
            return files.noneMatch(path -> {
                String name = path.getFileName().toString();
                return name.equals("wal.log") || name.startsWith("sstable-");
            });
        }
    }

    private record ParsedKey(String key, String rest) {}

    private static ParsedKey parseKey(String input) {
        input = input.stripLeading();

        if (input.isEmpty()) {
            return null;
        }

        if (input.startsWith("\"")) {
            int end = input.indexOf('"', 1);

            if (end == -1) {
                return null;
            }

            if (end + 1 < input.length()
                    && !Character.isWhitespace(input.charAt(end + 1))) {
                return null;
            }

            String key = input.substring(1, end);
            String rest = input.substring(end + 1).stripLeading();

            return new ParsedKey(key, rest);
        }

        int end = 0;

        while (end < input.length()
                && !Character.isWhitespace(input.charAt(end))) {
            end++;
        }

        return new ParsedKey(
                input.substring(0, end),
                input.substring(end).stripLeading()
        );
    }

    /** Returns the value as text, or as hex if it is not valid UTF-8 or has control characters other than tab. */
    private static String formatValue(byte[] value) {
        try {
            String text = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(value)).toString();
            if (text.chars().noneMatch(c -> c != '\t' && Character.isISOControl(c))) {
                return text;
            }
        } catch (CharacterCodingException e) {
            // Not valid UTF-8, so it is shown as hex below.
        }
        int shown = Math.min(value.length, MAX_HEX_BYTES);
        String hex = HexFormat.of().formatHex(value, 0, shown);
        return "(" + value.length + " bytes) 0x" + hex + (shown < value.length ? "..." : "");
    }

    private enum CommandResult { OK, FAILED, EXIT }

    public static boolean execute(LSMEngine engine, String line, PrintStream out) throws Exception {
        return executeCommand(engine, line, out) != CommandResult.EXIT;
    }

    private static CommandResult executeCommand(LSMEngine engine, String line, PrintStream out) throws Exception {
        String[] parts = line.trim().split("\\s+", 2);
        String command = parts[0].toLowerCase(Locale.ROOT);
        switch (command) {
            case "put" -> {
                ParsedKey parsed = parseKey(parts.length < 2 ? "" : parts[1]);
                if (parsed == null || parsed.rest().isBlank()) {
                    out.println("Usage: put <key> <value>");
                    return CommandResult.FAILED;
                }
                engine.put(parsed.key(), parsed.rest().getBytes(StandardCharsets.UTF_8));
                out.println("ok");
            }
            case "get" -> {
                ParsedKey parsed = parseKey(parts.length < 2 ? "" : parts[1]);
                if (parsed == null || !parsed.rest().isEmpty()) {
                    out.println("Usage: get <key>");
                    return CommandResult.FAILED;
                }
                byte[] value = engine.get(parsed.key());
                out.println(value == null ? "(nil)" : formatValue(value));
            }
            case "del" -> {
                ParsedKey parsed = parseKey(parts.length < 2 ? "" : parts[1]);
                if (parsed == null || !parsed.rest().isEmpty()) {
                    out.println("Usage: del <key>");
                    return CommandResult.FAILED;
                }

                if (engine.get(parsed.key()) == null) {
                    out.println("(not found)");
                } else {
                    engine.delete(parsed.key());
                    out.println("ok");
                }
            }
            case "scan" -> {
                ParsedKey from = parseKey(parts.length < 2 ? "" : parts[1]);
                ParsedKey to = from == null ? null : parseKey(from.rest());
                if (to == null || !to.rest().isEmpty()) {
                    out.println("Usage: scan <from> <to>");
                    return CommandResult.FAILED;
                }
                List<Entry> entries = engine.scan(from.key(), to.key());
                for (Entry entry : entries) {
                    out.println(entry.key() + " = " + formatValue(entry.value()));
                }
                out.println("(" + entries.size() + " entries)");
            }
            case "stats" -> out.println(engine.stats());
            case "flush" -> {
                engine.flush();
                out.println("ok");
            }
            case "compact" -> {
                engine.compact();
                out.println("ok");
            }
            case "help" -> out.println(HELP_MESSAGE);
            case "exit", "quit" -> {
                out.println("bye");
                return CommandResult.EXIT;
            }
            default -> {
                out.println("Unknown command: " + command + ". Type 'help' to see available commands.");
                return CommandResult.FAILED;
            }
        }
        return CommandResult.OK;
    }

}
