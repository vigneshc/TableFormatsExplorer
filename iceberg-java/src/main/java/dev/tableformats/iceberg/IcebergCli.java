package dev.tableformats.iceberg;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Minimal composable CLI for Iceberg operations in this repository.
 *
 * Examples:
 *   create --table users_v3_cli --rows 10 --format-version 3 --replace true
 *   delete-dv --table users_v3_cli --ids 3,5,8
 *   inspect --table users_v3_cli --limit 20
 */
public final class IcebergCli {
    private IcebergCli() {}

    public static void main(String[] args) throws Exception {
        if (args.length == 0 || "help".equals(args[0])) {
            printUsage();
            return;
        }

        String command = args[0];
        Args parsed = Args.parse(Arrays.copyOfRange(args, 1, args.length));
        Path repoRoot = Paths.get("").toAbsolutePath().normalize();
        IcebergTableOps ops = new IcebergTableOps(repoRoot);

        switch (command) {
            case "create" -> {
                String table = parsed.require("table");
                int rows = parsed.getInt("rows", 10);
                int formatVersion = parsed.getInt("format-version", 2);
                boolean replace = parsed.getBoolean("replace", true);
                ops.createTable(table, rows, formatVersion, replace);
            }
            case "append" -> {
                String table = parsed.require("table");
                int rows = parsed.getInt("rows", 1);
                ops.appendRows(table, rows);
            }
            case "delete-dv" -> {
                String table = parsed.require("table");
                List<Integer> ids = parsed.getIntList("ids");
                if (ids.isEmpty()) {
                    throw new IllegalArgumentException("delete-dv requires --ids 3,5,8");
                }
                ops.deleteRowsWithDv(table, ids);
            }
            case "delete-equality" -> {
                String table = parsed.require("table");
                List<Integer> ids = parsed.getIntList("ids");
                if (ids.isEmpty()) {
                    throw new IllegalArgumentException("delete-equality requires --ids 1,3");
                }
                ops.deleteRowsWithEquality(table, ids);
            }
            case "inspect" -> {
                String table = parsed.require("table");
                int limit = parsed.getInt("limit", 20);
                ops.inspectTable(table, limit);
            }
            case "export-scratch-java" -> {
                String table = parsed.require("table");
                String out = parsed.getString("output-dir", "demo_output/iceberg/scratch");
                ops.exportScratchJava(table, out);
            }
            default -> throw new IllegalArgumentException("Unknown command: " + command);
        }
    }

    private static void printUsage() {
        System.out.println("Iceberg CLI commands:");
        System.out.println("  create --table <name> --rows <n> --format-version <2|3> [--replace true|false]");
        System.out.println("  append --table <name> --rows <n>");
        System.out.println("  delete-equality --table <name> --ids <comma-separated-ids>");
        System.out.println("  delete-dv --table <name> --ids <comma-separated-ids>");
        System.out.println("  inspect --table <name> [--limit n]");
        System.out.println("  export-scratch-java --table <name> [--output-dir path]");
    }

    private static final class Args {
        private final java.util.Map<String, String> values;

        private Args(java.util.Map<String, String> values) {
            this.values = values;
        }

        static Args parse(String[] args) {
            java.util.Map<String, String> values = new java.util.HashMap<>();
            int i = 0;
            while (i < args.length) {
                String key = args[i];
                if (!key.startsWith("--")) {
                    throw new IllegalArgumentException("Expected --key but found: " + key);
                }
                if (i + 1 >= args.length) {
                    throw new IllegalArgumentException("Missing value for: " + key);
                }
                values.put(key.substring(2), args[i + 1]);
                i += 2;
            }
            return new Args(values);
        }

        String require(String key) {
            String value = values.get(key);
            if (value == null || value.isBlank()) {
                throw new IllegalArgumentException("Missing required --" + key);
            }
            return value;
        }

        int getInt(String key, int defaultValue) {
            String value = values.get(key);
            if (value == null) {
                return defaultValue;
            }
            return Integer.parseInt(value);
        }

        String getString(String key, String defaultValue) {
            String value = values.get(key);
            return value == null ? defaultValue : value;
        }

        boolean getBoolean(String key, boolean defaultValue) {
            String value = values.get(key);
            if (value == null) {
                return defaultValue;
            }
            return Boolean.parseBoolean(value);
        }

        List<Integer> getIntList(String key) {
            String value = values.get(key);
            if (value == null || value.isBlank()) {
                return List.of();
            }
            List<Integer> ints = new ArrayList<>();
            for (String token : value.split(",")) {
                String trimmed = token.trim();
                if (!trimmed.isEmpty()) {
                    ints.add(Integer.parseInt(trimmed));
                }
            }
            return ints;
        }
    }
}
