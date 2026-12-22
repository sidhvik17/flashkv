package com.sidhvik.flashkv.cli;

import com.sidhvik.flashkv.core.Entry;
import com.sidhvik.flashkv.engine.LSMEngine;

import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Scanner;

/** Interactive REPL over the engine. Usage: java ... FlashKV [dataDir] */
public final class FlashKV {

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
            """;

    public static void main(String[] args) throws Exception {
        Path dir = Path.of(args.length > 0 ? args[0] : "flashkv-data");
        try (LSMEngine engine = LSMEngine.open(dir)) {
            System.out.println("FlashKV ready at " + dir.toAbsolutePath());
            System.out.println("Type 'help' to see available commands.");
            Scanner scanner = new Scanner(System.in);
            while (scanner.hasNextLine()) {
                String line = scanner.nextLine().trim();
                if (line.isEmpty()) {
                    continue;
                }
                try {
                    if (!execute(engine, line)) {
                        break;
                    }
                } catch (Exception e) {
                    System.out.println("error: " + e.getMessage());
                }
            }
        }
    }

    public static boolean execute(LSMEngine engine, String line, PrintStream out) throws Exception {
        String[] parts = line.trim().split("\\s+", 2);
        String command = parts[0].toLowerCase();
        switch (command) {
            case "put" -> {
                if (parts.length < 2) {
                    out.println("Usage: put <key> <value>");
                    break;
                }
                String[] keyValue = parts[1].split("\\s+", 2);
                if (keyValue.length < 2 || keyValue[0].isBlank() || keyValue[1].isBlank()) {
                    out.println("Usage: put <key> <value>");
                    break;
                }
                engine.put(keyValue[0], keyValue[1].getBytes(StandardCharsets.UTF_8));
                out.println("ok");
            }
            case "get" -> {
                if (parts.length < 2 || parts[1].isBlank()) {
                    out.println("Usage: get <key>");
                    break;
                }
                byte[] value = engine.get(parts[1].trim());
                out.println(value == null ? "(nil)" : new String(value, StandardCharsets.UTF_8));
            }
            case "del" -> {
                if (parts.length < 2 || parts[1].isBlank()) {
                    out.println("Usage: del <key>");
                    break;
                }
                engine.delete(parts[1].trim());
                out.println("ok");
            }
            case "scan" -> {
                if (parts.length < 2) {
                    out.println("Usage: scan <from> <to>");
                    break;
                }
                String[] range = parts[1].split("\\s+", 2);
                if (range.length < 2 || range[0].isBlank() || range[1].isBlank()) {
                    out.println("Usage: scan <from> <to>");
                    break;
                }
                List<Entry> entries = engine.scan(range[0], range[1]);
                for (Entry entry : entries) {
                    out.println(entry.key() + " = " + new String(entry.value(), StandardCharsets.UTF_8));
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
                return false;
            }
            default -> out.println("Unknown command: " + command + ". Type 'help' to see available commands.");
        }
        return true;
    }

    private static boolean execute(LSMEngine engine, String line) throws Exception {
        return execute(engine, line, System.out);
    }
}
