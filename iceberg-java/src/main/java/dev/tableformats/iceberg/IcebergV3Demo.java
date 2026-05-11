package dev.tableformats.iceberg;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.TableIdentifier;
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
import org.apache.iceberg.types.Types;

/**
 * Demonstrates Iceberg V3 tables with deletion vectors (DV).
 *
 * Key structural difference from the Python / baseline Java demos:
 *  - Table format-version is explicitly set to 3.
 *  - Deletes use merge-on-read (MOR): the original data file is NEVER rewritten.
 *  - A deletion vector is written into a Puffin (.puffin) blob file using Iceberg's
 *    BaseDVFileWriter, which encodes deleted row positions as a RoaringBitmap under the
 *    blob type "deletion-vector-v1" (DV_V1).
 *  - The snapshot that records the delete carries both data file manifests (unchanged)
 *    and a delete file manifest pointing to the new Puffin file.
 *
 * Output is written to demo_output/iceberg/default/users_v3_demo/.
 */
public final class IcebergV3Demo {
    private static final Path REPO_ROOT = Paths.get("").toAbsolutePath().normalize();
    private static final Path DEMO_OUTPUT = REPO_ROOT.resolve("demo_output");
    private static final Path ICEBERG_BASE = DEMO_OUTPUT.resolve("iceberg");

    private static final String NAMESPACE = "default";
    private static final String TABLE_NAME = "users_v3_demo";

    private static final Schema USER_SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.required(2, "name", Types.StringType.get()),
            Types.NestedField.required(3, "value", Types.DoubleType.get()),
            Types.NestedField.required(4, "timestamp", Types.TimestampType.withoutZone()));

    private IcebergV3Demo() {}

    public static void main(String[] args) throws Exception {
        // demo_output is already wiped by the bash step before this run
        Files.createDirectories(ICEBERG_BASE);

        Configuration conf = new Configuration();
        conf.set("fs.defaultFS", "file:///");

        String warehouseLocation = ICEBERG_BASE.toUri().toString();

        try (HadoopCatalog catalog = new HadoopCatalog(conf, warehouseLocation)) {
            ensureNamespace(catalog);

            TableIdentifier tableId = TableIdentifier.of(NAMESPACE, TABLE_NAME);
            if (catalog.tableExists(tableId)) {
                catalog.dropTable(tableId, true);
            }

            // -------------------------------------------------------------------
            // 1. Create a V3 table with merge-on-read deletes.
            //    format-version=3 enables the full Iceberg spec v3 feature set,
            //    including deletion vectors.  write.delete.mode=merge-on-read tells
            //    writers to produce delete files rather than rewrite data.
            // -------------------------------------------------------------------
            Table table = catalog.createTable(
                    tableId,
                    USER_SCHEMA,
                    PartitionSpec.unpartitioned(),
                    Map.of(
                            TableProperties.FORMAT_VERSION, "3",
                            TableProperties.DELETE_MODE, "merge-on-read"
                    ));

            System.out.println("Created V3 table: " + table.location());

            // -------------------------------------------------------------------
            // 2. Append 10 rows as a single data file (snapshot #1).
            //    All rows land in one Parquet file; note the path – we need it
            //    later when writing the deletion vector.
            // -------------------------------------------------------------------
            List<Record> allRows = generateRows(1, 10);
            DataFile dataFile = writeDataFile(table, allRows, "rows-1-to-10");
            table.newAppend().appendFile(dataFile).commit();

            String dataFilePath = dataFile.path().toString();
            System.out.println("Appended 10 rows in: " + dataFilePath);
            printSnapshot("After append (snapshot #1)", table);

            // -------------------------------------------------------------------
            // 3. Delete rows with id = 3, 5, 8 using a DV_V1 Puffin deletion vector.
            //
            //    BaseDVFileWriter uses Iceberg's internal RoaringPositionBitmap to
            //    track positions and writes them into a Puffin container.  The call
            //    signature is: delete(dataFilePath, rowPosition, spec, partition).
            //
            //    Row positions are 0-indexed physical positions in the data file.
            //    Rows with id=3, 5, 8 are at positions 2, 4, 7 respectively.
            // -------------------------------------------------------------------
            Map<Integer, Long> idToPosition = Map.of(3, 2L, 5, 4L, 8, 7L);

            OutputFileFactory fileFactory = OutputFileFactory
                    .builderFor(table, 1, 1L)
                    .format(org.apache.iceberg.FileFormat.PUFFIN)
                    .build();

            // DVFileWriter accumulates position deletes across data files and flushes
            // one Puffin file (with one DV_V1 blob per referenced data file).
            // The writer must be closed before result() can be read.
            DeleteWriteResult dvResult;
            DVFileWriter dvWriter = new BaseDVFileWriter(fileFactory, path -> null);
            try {
                for (Map.Entry<Integer, Long> entry : idToPosition.entrySet()) {
                    dvWriter.delete(dataFilePath, entry.getValue(), table.spec(), null);
                }
            } finally {
                dvWriter.close();
            }
            dvResult = dvWriter.result();
            {
                System.out.println("DV delete files written: " + dvResult.deleteFiles().size());
                for (var dvFile : dvResult.deleteFiles()) {
                    System.out.println("  DV file: " + dvFile.path()
                            + "  format=" + dvFile.format()
                            + "  content=" + dvFile.content()
                            + "  records=" + dvFile.recordCount());
                }

                // Commit the deletion as a RowDelta snapshot (snapshot #2).
                // The data file manifest is UNCHANGED; only a new delete manifest is added.
                var rowDelta = table.newRowDelta();
                dvResult.deleteFiles().forEach(rowDelta::addDeletes);
                rowDelta.commit();
            }

            printSnapshot("After DV delete (snapshot #2)", table);

            // -------------------------------------------------------------------
            // 4. Read back the live rows (MOR reader applies the deletion vector).
            //    Expect ids 1,2,4,6,7,9,10 – all except 3,5,8.
            // -------------------------------------------------------------------
            printAllRows(table);
        }
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    private static void ensureNamespace(HadoopCatalog catalog) {
        try {
            catalog.createNamespace(org.apache.iceberg.catalog.Namespace.of(NAMESPACE));
        } catch (Exception ignored) {}
    }

    private static List<Record> generateRows(int startId, int count) {
        List<Record> rows = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            GenericRecord r = GenericRecord.create(USER_SCHEMA);
            r.setField("id", startId + i);
            r.setField("name", "User-" + (startId + i));
            r.setField("value", (startId + i) * 100.0);
            r.setField("timestamp",
                    java.time.LocalDateTime.ofInstant(Instant.now(), java.time.ZoneOffset.UTC));
            rows.add(r);
        }
        return rows;
    }

    private static DataFile writeDataFile(Table table, List<Record> records, String prefix)
            throws IOException {
        String fileName = prefix + "-" + UUID.randomUUID() + ".parquet";
        Path dataDir = Paths.get(table.location().replace("file:", "")).resolve("data");
        Files.createDirectories(dataDir);

        OutputFile outputFile = table.io().newOutputFile(
                dataDir.resolve(fileName).toUri().toString());

        DataWriter<Record> writer = Parquet.writeData(outputFile)
                .forTable(table)
                .schema(table.schema())
                // BiFunction variant: receives (Schema, MessageType) so schema is in scope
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

    private static void printSnapshot(String label, Table table) {
        Snapshot snap = table.currentSnapshot();
        if (snap == null) {
            System.out.println(label + ": no snapshot");
            return;
        }
        System.out.println("\n" + label);
        System.out.println("  snapshot-id   : " + snap.snapshotId());
        System.out.println("  operation     : " + snap.operation());
        System.out.println("  manifest-list : " + snap.manifestListLocation());
        snap.summary().forEach((k, v) -> System.out.println("  " + k + " = " + v));
    }

    private static void printAllRows(Table table) {
        List<Record> rows = new ArrayList<>();
        try (var scan = IcebergGenerics.read(table).build()) {
            for (Record r : scan) {
                rows.add(r.copy());
            }
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
        rows.sort(Comparator.comparingInt(r -> (Integer) r.getField("id")));

        System.out.println("\nLive rows after DV delete (ids 3, 5, 8 removed):");
        for (Record r : rows) {
            System.out.println("  id=" + r.getField("id")
                    + "  name=" + r.getField("name")
                    + "  value=" + r.getField("value"));
        }
        System.out.println("\nTotal live rows: " + rows.size() + " (expected 7)");
    }
}
