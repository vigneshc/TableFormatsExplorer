package dev.tableformats.iceberg;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

import org.apache.avro.file.DataFileReader;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.util.Utf8;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericAppenderFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.deletes.BaseDVFileWriter;
import org.apache.iceberg.deletes.DVFileWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.DeleteWriteResult;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.puffin.BlobMetadata;
import org.apache.iceberg.puffin.FileMetadata;
import org.apache.iceberg.puffin.Puffin;
import org.apache.iceberg.puffin.PuffinReader;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.Pair;
import org.yaml.snakeyaml.DumperOptions;
import org.yaml.snakeyaml.Yaml;

import com.fasterxml.jackson.databind.ObjectMapper;

final class IcebergTableOps {
    static final String DEFAULT_NAMESPACE = "default";

    private static final Schema USER_SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.required(2, "name", Types.StringType.get()),
            Types.NestedField.required(3, "value", Types.DoubleType.get()),
            Types.NestedField.required(4, "timestamp", Types.TimestampType.withoutZone()));

    private final Path warehousePath;
    private static final ObjectMapper JSON = new ObjectMapper();

    IcebergTableOps(Path repoRoot) {
        this.warehousePath = repoRoot.resolve("demo_output").resolve("iceberg");
    }

    private HadoopCatalog openCatalog() throws IOException {
        Files.createDirectories(warehousePath);
        Configuration conf = new Configuration();
        conf.set("fs.defaultFS", "file:///");
        return new HadoopCatalog(conf, warehousePath.toUri().toString());
    }

    void createTable(String tableName, int rows, int formatVersion, boolean replace) throws Exception {
        try (HadoopCatalog catalog = openCatalog()) {
            ensureNamespace(catalog, DEFAULT_NAMESPACE);
            TableIdentifier id = TableIdentifier.of(DEFAULT_NAMESPACE, tableName);

            if (replace && catalog.tableExists(id)) {
                catalog.dropTable(id, true);
            }

            Map<String, String> props = new HashMap<>();
            props.put(TableProperties.FORMAT_VERSION, Integer.toString(formatVersion));
            if (formatVersion >= 3) {
                props.put(TableProperties.DELETE_MODE, "merge-on-read");
            }

                Table table = catalog.createTable(id, USER_SCHEMA, PartitionSpec.unpartitioned(), props);
                int startId = 1;
                int endId = startId + rows - 1;
                DataFile dataFile = writeRowsToDataFile(
                    table,
                    generateRows(startId, rows),
                    "seed-rows",
                    startId,
                    endId);
            table.newAppend().appendFile(dataFile).commit();

            System.out.println("Created table: " + table.location());
            System.out.println("Seed rows: " + rows);
            printSnapshotSummary(table, "after-create");
        }
    }

    void appendRows(String tableName, int rows) throws Exception {
        try (HadoopCatalog catalog = openCatalog()) {
            Table table = catalog.loadTable(TableIdentifier.of(DEFAULT_NAMESPACE, tableName));
            int nextId = getNextId(table);
                int endId = nextId + rows - 1;
                DataFile dataFile = writeRowsToDataFile(
                    table,
                    generateRows(nextId, rows),
                    "append-rows",
                    nextId,
                    endId);
            table.newAppend().appendFile(dataFile).commit();
            System.out.println("Appended rows: " + rows + " (start-id=" + nextId + ")");
            printSnapshotSummary(table, "after-append");
        }
    }

    void deleteRowsWithDv(String tableName, List<Integer> ids) throws Exception {
        try (HadoopCatalog catalog = openCatalog()) {
            Table table = catalog.loadTable(TableIdentifier.of(DEFAULT_NAMESPACE, tableName));

            Map<Integer, DeleteTarget> idTargets = resolveDeleteTargets(table);
            List<Integer> missingIds = ids.stream()
                    .filter(id -> !idTargets.containsKey(id))
                    .collect(Collectors.toList());
            if (!missingIds.isEmpty()) {
                throw new IllegalArgumentException("IDs not found in table: " + missingIds);
            }

            OutputFileFactory fileFactory = OutputFileFactory
                    .builderFor(table, 1, 1L)
                    .format(org.apache.iceberg.FileFormat.PUFFIN)
                    .build();

            DVFileWriter dvWriter = new BaseDVFileWriter(fileFactory, path -> null);
            try {
                for (int id : ids) {
                    DeleteTarget target = idTargets.get(id);
                    dvWriter.delete(target.filePath, target.position, table.spec(), null);
                }
            } finally {
                dvWriter.close();
            }

            DeleteWriteResult dvResult = dvWriter.result();
            var rowDelta = table.newRowDelta();
            dvResult.deleteFiles().forEach(rowDelta::addDeletes);
            rowDelta.commit();

            System.out.println("Added DV delete files: " + dvResult.deleteFiles().size());
            dvResult.deleteFiles().forEach(file ->
                    System.out.println("  DV file: " + file.path() + " records=" + file.recordCount()));
            printSnapshotSummary(table, "after-delete-dv");
        }
    }

    void deleteRowsWithEquality(String tableName, List<Integer> ids) throws Exception {
        try (HadoopCatalog catalog = openCatalog()) {
            Table table = catalog.loadTable(TableIdentifier.of(DEFAULT_NAMESPACE, tableName));

            org.apache.iceberg.Schema eqDeleteSchema = table.schema().select("id");
            int[] equalityFieldIds = new int[] {1};

            GenericAppenderFactory appenderFactory = new GenericAppenderFactory(
                    table.schema(),
                    table.spec(),
                    equalityFieldIds,
                    eqDeleteSchema,
                    null);

            Path tablePath = Path.of(table.location().replace("file:", ""));
            Path dataDir = tablePath.resolve("data");
            Files.createDirectories(dataDir);

            String deleteName = "eq-delete-" + UUID.randomUUID() + ".parquet";
            Path deletePath = dataDir.resolve(deleteName);

            OutputFile outputFile = table.io().newOutputFile(deletePath.toUri().toString());
            var encryptedOutput = table.encryption().encrypt(outputFile);

            var eqWriter = appenderFactory.newEqDeleteWriter(
                    encryptedOutput,
                    org.apache.iceberg.FileFormat.PARQUET,
                    null);

            try {
                for (int id : ids) {
                    GenericRecord record = GenericRecord.create(eqDeleteSchema);
                    record.setField("id", id);
                    eqWriter.write(record);
                }
            } finally {
                eqWriter.close();
            }

            var rowDelta = table.newRowDelta();
            rowDelta.addDeletes(eqWriter.toDeleteFile());
            rowDelta.commit();

            System.out.println("Added equality delete file: " + eqWriter.toDeleteFile().path());
            System.out.println("Equality IDs deleted: " + ids);
            printSnapshotSummary(table, "after-delete-equality");
        }
    }

    void exportScratchJava(String tableName, String outputDir) throws Exception {
        try (HadoopCatalog catalog = openCatalog()) {
            Table table = catalog.loadTable(TableIdentifier.of(DEFAULT_NAMESPACE, tableName));
            Path tableRoot = Path.of(table.location().replace("file:", ""));
            Path metadataDir = tableRoot.resolve("metadata");
            Path dataDir = tableRoot.resolve("data");

            Path out = Path.of(outputDir);
            Files.createDirectories(out);

            List<String> exported = new ArrayList<>();

            if (Files.exists(metadataDir)) {
                try (var stream = Files.list(metadataDir)) {
                    for (Path src : stream.sorted().toList()) {
                        String name = src.getFileName().toString();
                        if (name.endsWith(".json")) {
                            Object node = JSON.readValue(src.toFile(), Object.class);
                            writeYaml(out.resolve(name + ".yaml"), node);
                            exported.add(name + ".yaml");
                        } else if (name.endsWith(".avro")) {
                            List<Object> records = avroToRecords(src);
                            Map<String, Object> payload = new HashMap<>();
                            payload.put("records", records);
                            writeYaml(out.resolve(name + ".yaml"), payload);
                            exported.add(name + ".yaml");
                        }
                    }
                }
            }

            if (Files.exists(dataDir)) {
                try (var stream = Files.list(dataDir)) {
                    for (Path src : stream.sorted().toList()) {
                        String name = src.getFileName().toString();
                        if (name.endsWith(".puffin")) {
                            Map<String, Object> payload = puffinToMap(table, src);
                            writeYaml(out.resolve(name + ".yaml"), payload);
                            exported.add(name + ".yaml");
                        }
                    }
                }
            }

            Map<String, Object> index = new HashMap<>();
            index.put("table", tableName);
            index.put("table_location", table.location());
            index.put("files", exported);
            writeYaml(out.resolve("iceberg_java_scratch_index.yaml"), index);

            System.out.println("Exported Java scratch files: " + exported.size());
            System.out.println("Output dir: " + out);
        }
    }

    void inspectTable(String tableName, int limit) throws Exception {
        try (HadoopCatalog catalog = openCatalog()) {
            Table table = catalog.loadTable(TableIdentifier.of(DEFAULT_NAMESPACE, tableName));
            printSnapshotSummary(table, "inspect");

            List<Record> rows = new ArrayList<>();
            try (var scan = IcebergGenerics.read(table).build()) {
                for (Record r : scan) {
                    rows.add(r.copy());
                }
            }
            rows.sort(Comparator.comparingInt(r -> (Integer) r.getField("id")));

            System.out.println("Live rows: " + rows.size());
            int shown = Math.min(limit, rows.size());
            for (int i = 0; i < shown; i++) {
                Record r = rows.get(i);
                System.out.println("  id=" + r.getField("id")
                        + " name=" + r.getField("name")
                        + " value=" + r.getField("value"));
            }
        }
    }

    private static void ensureNamespace(HadoopCatalog catalog, String namespace) {
        try {
            catalog.createNamespace(Namespace.of(namespace));
        } catch (Exception ignored) {
        }
    }

    private static int getNextId(Table table) {
        int max = 0;
        try (var scan = IcebergGenerics.read(table).build()) {
            for (Record r : scan) {
                max = Math.max(max, (Integer) r.getField("id"));
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to scan table rows", e);
        }
        return max + 1;
    }

    private static List<Record> generateRows(int startId, int count) {
        List<Record> rows = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            int id = startId + i;
            GenericRecord r = GenericRecord.create(USER_SCHEMA);
            r.setField("id", id);
            r.setField("name", "User-" + id);
            r.setField("value", id * 100.0);
            r.setField("timestamp", LocalDateTime.ofInstant(Instant.now(), ZoneOffset.UTC));
            rows.add(r);
        }
        return rows;
    }

    private static DataFile writeRowsToDataFile(
            Table table,
            List<Record> records,
            String prefix,
            int startId,
            int endId)
            throws IOException {
        String fileName = prefix + "-" + startId + "-" + endId + "-" + UUID.randomUUID() + ".parquet";
        Path dataDir = Path.of(table.location().replace("file:", "")).resolve("data");
        Files.createDirectories(dataDir);

        OutputFile outputFile = table.io().newOutputFile(dataDir.resolve(fileName).toUri().toString());

        DataWriter<Record> writer = Parquet.writeData(outputFile)
                .forTable(table)
                .schema(table.schema())
                .createWriterFunc((schema, type) -> GenericParquetWriter.create(schema, type))
                .overwrite()
                .build();

        try {
            for (Record r : records) {
                writer.write(r);
            }
        } finally {
            writer.close();
        }

        return writer.toDataFile();
    }

    private static void printSnapshotSummary(Table table, String label) {
        Snapshot snapshot = table.currentSnapshot();
        if (snapshot == null) {
            System.out.println("[" + label + "] no snapshot");
            return;
        }

        System.out.println("[" + label + "] snapshot=" + snapshot.snapshotId()
                + " operation=" + snapshot.operation());
        snapshot.summary().forEach((k, v) -> {
            if (k.startsWith("added") || k.startsWith("total") || k.equals("added-dvs")) {
                System.out.println("  " + k + "=" + v);
            }
        });
    }

    private static Map<Integer, DeleteTarget> resolveDeleteTargets(Table table) {
        List<FileRange> fileRanges = new ArrayList<>();
        table.newScan().planFiles().forEach(task -> {
            DataFile file = task.file();
            FileRange parsed = parseFileRange(file.path().toString(), file.recordCount());
            Integer lower = parsed == null ? null : parsed.lowerId;
            Integer upper = parsed == null ? null : parsed.upperId;
            if (lower != null && upper != null) {
                fileRanges.add(new FileRange(file.path().toString(), lower, upper, file.recordCount()));
            }
        });

        fileRanges.sort(Comparator.comparingInt(FileRange::lowerId));

        Map<Integer, DeleteTarget> targets = new HashMap<>();
        for (FileRange range : fileRanges) {
            for (int id = range.lowerId; id <= range.upperId; id++) {
                long position = id - (long) range.lowerId;
                if (position >= 0 && position < range.recordCount) {
                    targets.put(id, new DeleteTarget(range.filePath, position));
                }
            }
        }

        return targets;
    }

    private static FileRange parseFileRange(String path, long recordCount) {
        String name = Path.of(path.replace("file:", "")).getFileName().toString();
        java.util.regex.Pattern pattern = java.util.regex.Pattern.compile(
                "^(?:seed-rows|append-rows)-(\\d+)-(\\d+)-.+\\.parquet$");
        java.util.regex.Matcher matcher = pattern.matcher(name);
        if (!matcher.matches()) {
            return null;
        }

        int lower = Integer.parseInt(matcher.group(1));
        int upper = Integer.parseInt(matcher.group(2));

        long expectedCount = (long) upper - (long) lower + 1;
        if (expectedCount != recordCount) {
            return null;
        }

        return new FileRange(path, lower, upper, recordCount);
    }

    private static List<Object> avroToRecords(Path avroPath) throws IOException {
        List<Object> records = new ArrayList<>();
        GenericDatumReader<org.apache.avro.generic.GenericRecord> reader = new GenericDatumReader<>();
        try (DataFileReader<org.apache.avro.generic.GenericRecord> dataFileReader =
                new DataFileReader<>(avroPath.toFile(), reader)) {
            while (dataFileReader.hasNext()) {
                org.apache.avro.generic.GenericRecord record = dataFileReader.next();
                records.add(normalizeAvroValue(record));
            }
        }
        return records;
    }

    private static Map<String, Object> puffinToMap(Table table, Path puffinPath) throws IOException {
        Map<String, Object> result = new HashMap<>();
        result.put("file", puffinPath.getFileName().toString());
        result.put("path", puffinPath.toString());
        result.put("size_bytes", Files.size(puffinPath));

        var input = table.io().newInputFile(puffinPath.toUri().toString());
        try (PuffinReader reader = Puffin.read(input).build()) {
            FileMetadata meta = reader.fileMetadata();
            result.put("properties", meta.properties());

            List<Map<String, Object>> blobs = new ArrayList<>();
            Iterable<Pair<BlobMetadata, java.nio.ByteBuffer>> readAll = reader.readAll(meta.blobs());
            for (Pair<BlobMetadata, java.nio.ByteBuffer> pair : readAll) {
                BlobMetadata b = pair.first();
                java.nio.ByteBuffer buf = pair.second();

                Map<String, Object> entry = new HashMap<>();
                entry.put("type", b.type());
                entry.put("input_fields", b.inputFields());
                entry.put("snapshot_id", b.snapshotId());
                entry.put("sequence_number", b.sequenceNumber());
                entry.put("offset", b.offset());
                entry.put("length", b.length());
                entry.put("compression", b.compressionCodec());
                entry.put("properties", b.properties());
                entry.put("decoded_blob_bytes", buf.remaining());
                blobs.add(entry);
            }
            result.put("blobs", blobs);
        }

        return result;
    }

    private static Object normalizeAvroValue(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof Utf8 utf8) {
            return utf8.toString();
        }
        if (value instanceof org.apache.avro.generic.GenericRecord rec) {
            Map<String, Object> map = new HashMap<>();
            for (org.apache.avro.Schema.Field field : rec.getSchema().getFields()) {
                map.put(field.name(), normalizeAvroValue(rec.get(field.name())));
            }
            return map;
        }
        if (value instanceof Map<?, ?> mapValue) {
            Map<String, Object> map = new HashMap<>();
            for (Map.Entry<?, ?> e : mapValue.entrySet()) {
                map.put(String.valueOf(e.getKey()), normalizeAvroValue(e.getValue()));
            }
            return map;
        }
        if (value instanceof List<?> list) {
            List<Object> out = new ArrayList<>();
            for (Object item : list) {
                out.add(normalizeAvroValue(item));
            }
            return out;
        }
        if (value instanceof java.nio.ByteBuffer buf) {
            java.nio.ByteBuffer dup = buf.duplicate();
            byte[] bytes = new byte[dup.remaining()];
            dup.get(bytes);
            return java.util.Base64.getEncoder().encodeToString(bytes);
        }
        return value;
    }

    private static void writeYaml(Path path, Object payload) throws IOException {
        DumperOptions options = new DumperOptions();
        options.setDefaultFlowStyle(DumperOptions.FlowStyle.BLOCK);
        options.setPrettyFlow(true);
        Yaml yaml = new Yaml(options);
        Files.writeString(path, yaml.dump(payload));
    }

    private record DeleteTarget(String filePath, long position) {}

    private record FileRange(String filePath, int lowerId, int upperId, long recordCount) {}
}
