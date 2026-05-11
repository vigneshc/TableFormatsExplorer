package dev.tableformats.iceberg;

import java.io.IOException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;

public final class IcebergJavaDemo {
    private static final Path REPO_ROOT = Paths.get("").toAbsolutePath().normalize();
    private static final Path DEMO_OUTPUT = REPO_ROOT.resolve("demo_output");
    private static final Path ICEBERG_BASE = DEMO_OUTPUT.resolve("iceberg");

    private static final String NAMESPACE = "default";
    private static final String TABLE_NAME = "users_java_demo";

    private static final Schema USER_SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.required(2, "name", Types.StringType.get()),
            Types.NestedField.required(3, "value", Types.DoubleType.get()),
            Types.NestedField.required(4, "timestamp", Types.TimestampType.withoutZone()));

    private IcebergJavaDemo() {}

    public static void main(String[] args) throws Exception {
        clearDemoOutput();

        Configuration conf = new Configuration();
        conf.set("fs.defaultFS", "file:///");

        Files.createDirectories(ICEBERG_BASE);
        String warehouseLocation = ICEBERG_BASE.toUri().toString();

        try (HadoopCatalog catalog = new HadoopCatalog(conf, warehouseLocation)) {
            ensureNamespace(catalog);

            TableIdentifier tableId = TableIdentifier.of(NAMESPACE, TABLE_NAME);
            if (catalog.tableExists(tableId)) {
                catalog.dropTable(tableId, true);
            }

            Table table = catalog.createTable(tableId, USER_SCHEMA);

            appendRows(table, List.of(
                    row(1, "Alice", 100.0),
                    row(2, "Bob", 200.0),
                    row(3, "Charlie", 300.0)));

            appendRows(table, List.of(
                    row(4, "Diana", 400.0),
                    row(5, "Evan", 500.0)));

            updateValueById(table, 2, 260.0);
            deleteById(table, 4);
            performMaintenanceRewrite(table);

            createBranchReference(table, "feature_demo");

            printValidation(table);
        }
    }

    private static void clearDemoOutput() throws IOException {
        if (!Files.exists(DEMO_OUTPUT)) {
            Files.createDirectories(DEMO_OUTPUT);
            return;
        }

        try (var paths = Files.walk(DEMO_OUTPUT)) {
            paths.sorted(Comparator.reverseOrder())
                    .filter(path -> !path.equals(DEMO_OUTPUT))
                    .forEach(path -> {
                        try {
                            Files.deleteIfExists(path);
                        } catch (DirectoryNotEmptyException e) {
                            throw new RuntimeException("Directory not empty: " + path, e);
                        } catch (IOException e) {
                            throw new RuntimeException("Failed deleting path: " + path, e);
                        }
                    });
        }
    }

    private static void ensureNamespace(HadoopCatalog catalog) {
        try {
            catalog.createNamespace(org.apache.iceberg.catalog.Namespace.of(NAMESPACE));
        } catch (Exception ignored) {
            // Namespace may already exist.
        }
    }

    private static Record row(int id, String name, double value) {
        GenericRecord record = GenericRecord.create(USER_SCHEMA);
        record.setField("id", id);
        record.setField("name", name);
        record.setField("value", value);
        record.setField("timestamp", java.time.LocalDateTime.ofInstant(Instant.now(), java.time.ZoneOffset.UTC));
        return record;
    }

    private static void appendRows(Table table, List<Record> records) throws IOException {
        DataFile dataFile = writeDataFile(table, records, "append");
        table.newAppend().appendFile(dataFile).commit();
    }

    private static void updateValueById(Table table, int targetId, double newValue) throws IOException {
        List<Record> current = readAll(table);
        List<Record> rewritten = new ArrayList<>();

        for (Record record : current) {
            int id = (Integer) record.getField("id");
            String name = (String) record.getField("name");
            double value = (Double) record.getField("value");

            if (id == targetId) {
                rewritten.add(row(id, name, newValue));
            } else {
                rewritten.add(row(id, name, value));
            }
        }

        rewriteAllData(table, rewritten, "update");
    }

    private static void deleteById(Table table, int targetId) throws IOException {
        List<Record> current = readAll(table);
        List<Record> rewritten = new ArrayList<>();

        for (Record record : current) {
            int id = (Integer) record.getField("id");
            if (id != targetId) {
                String name = (String) record.getField("name");
                double value = (Double) record.getField("value");
                rewritten.add(row(id, name, value));
            }
        }

        rewriteAllData(table, rewritten, "delete");
    }

    private static void performMaintenanceRewrite(Table table) throws IOException {
        rewriteAllData(table, readAll(table), "maintenance");
    }

    private static void rewriteAllData(Table table, List<Record> records, String operation) throws IOException {
        DataFile newDataFile = writeDataFile(table, records, operation);

        Set<DataFile> existingFiles = new HashSet<>();
        table.newScan().planFiles().forEach(task -> existingFiles.add(task.file()));

        table.newRewrite().rewriteFiles(existingFiles, Set.of(newDataFile)).commit();
    }

    private static DataFile writeDataFile(Table table, List<Record> records, String prefix) throws IOException {
        String fileName = prefix + "-" + UUID.randomUUID() + ".parquet";
        Path dataDir = Paths.get(table.location().replace("file:", "")).resolve("data");
        Files.createDirectories(dataDir);
        Path dataPath = dataDir.resolve(fileName);

        OutputFile outputFile = table.io().newOutputFile(dataPath.toUri().toString());

        DataWriter<Record> writer = Parquet.writeData(outputFile)
                .forTable(table)
                .schema(table.schema())
                .createWriterFunc(type -> GenericParquetWriter.create(table.schema(), type))
                .overwrite()
                .build();
        try {
            for (Record record : records) {
                writer.write(record);
            }
        } finally {
            writer.close();
        }

        return writer.toDataFile();
    }

    private static List<Record> readAll(Table table) {
        List<Record> rows = new ArrayList<>();
        try (var closeable = IcebergGenerics.read(table).build()) {
            for (Record record : closeable) {
                rows.add(record.copy());
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed reading table records", e);
        }
        return rows;
    }

    private static void createBranchReference(Table table, String branchName) {
        if (table.currentSnapshot() == null) {
            return;
        }

        long snapshotId = table.currentSnapshot().snapshotId();
        table.manageSnapshots().createBranch(branchName, snapshotId).commit();
    }

    private static void printValidation(Table table) {
        List<Record> rows = readAll(table);
        rows.sort(Comparator.comparingInt(record -> (Integer) record.getField("id")));

        System.out.println("Validated table rows:");
        for (Record record : rows) {
            System.out.println("  id=" + record.getField("id")
                    + ", name=" + record.getField("name")
                    + ", value=" + record.getField("value")
                    + ", timestamp=" + record.getField("timestamp"));
        }

        System.out.println();
        System.out.println("Table location: " + table.location());
        System.out.println("Current snapshot id: " + (table.currentSnapshot() == null ? "none" : table.currentSnapshot().snapshotId()));
        System.out.println("Current manifest list: " + (table.currentSnapshot() == null ? "none" : table.currentSnapshot().manifestListLocation()));
        System.out.println("Branches: " + table.refs().keySet());
    }
}
