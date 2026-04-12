"""Delta Lake table format implementation."""

import shutil
from datetime import datetime
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from table_formats_demo.base.models import (
    BranchMetadata,
    CloneMetadata,
    FileMetadata,
    OperationResult,
    OperationType,
    TableData,
    TableMetadata,
)
from table_formats_demo.base.table_format import TableFormat
from table_formats_demo.utils.logging_config import setup_logger
from table_formats_demo.utils.yaml_helpers import format_metadata_files

logger = setup_logger(__name__)


class DeltaFormat(TableFormat):
    """Delta Lake implementation of the table format interface.

    Delta Lake provides ACID transactions, time travel, and schema enforcement
    for data lakes.
    """

    def __init__(self, base_path: str | Path, table_name: str) -> None:
        """Initialize Delta Lake format.

        Args:
            base_path: Base directory for table storage
            table_name: Name of the table
        """
        super().__init__(base_path, table_name)
        self.delta_table: DeltaTable | None = None
        logger.info(f"Initialized Delta Lake format for table: {table_name}")

    def create_table(self, initial_data: TableData | None = None) -> OperationResult:
        """Create a new Delta Lake table.

        Args:
            initial_data: Optional initial data to populate the table

        Returns:
            Result of the create operation
        """
        try:
            self.ensure_directory()

            # Define schema
            schema = pa.schema(
                [
                    pa.field("id", pa.int64()),
                    pa.field("name", pa.string()),
                    pa.field("value", pa.float64()),
                    pa.field("timestamp", pa.timestamp("ns")),
                ]
            )

            if initial_data:
                df = pd.DataFrame(initial_data.to_records())
                # Convert to PyArrow Table with schema
                table = pa.Table.from_pandas(df, schema=schema)
            else:
                # Create empty PyArrow table with schema
                table = pa.Table.from_pydict(
                    {"id": [], "name": [], "value": [], "timestamp": []}, schema=schema
                )

            # Write initial data as Delta Lake table
            write_deltalake(
                str(self.table_path),
                table,
                mode="error",  # Fail if table already exists
            )

            self.delta_table = DeltaTable(str(self.table_path))
            num_rows = table.num_rows if table else 0
            logger.info(f"Created Delta Lake table at {self.table_path}")

            return OperationResult(
                operation=OperationType.CREATE,
                success=True,
                message=f"Delta table created at {self.table_path}",
                metadata={"version": 0, "num_rows": num_rows},
            )
        except Exception as e:
            logger.error(f"Failed to create Delta table: {e}")
            return OperationResult(
                operation=OperationType.CREATE,
                success=False,
                message=f"Failed to create table: {e}",
            )

    def append_data(self, data: TableData) -> OperationResult:
        """Append data to the Delta Lake table.

        Args:
            data: Data to append

        Returns:
            Result of the append operation
        """
        try:
            df = pd.DataFrame(data.to_records())

            write_deltalake(
                str(self.table_path),
                df,
                mode="append",
            )

            self.delta_table = DeltaTable(str(self.table_path))
            version = self.delta_table.version()
            logger.info(f"Appended {len(df)} rows to Delta table, version: {version}")

            return OperationResult(
                operation=OperationType.APPEND,
                success=True,
                message=f"Appended {len(df)} rows",
                metadata={"version": version, "num_rows": len(df)},
            )
        except Exception as e:
            logger.error(f"Failed to append data: {e}")
            return OperationResult(
                operation=OperationType.APPEND,
                success=False,
                message=f"Failed to append data: {e}",
            )

    def update_data(self, data: TableData, condition: str | None = None) -> OperationResult:
        """Update data in the Delta Lake table.

        Args:
            data: New data to write
            condition: Optional SQL condition for filtering rows to update

        Returns:
            Result of the update operation
        """
        try:
            self.delta_table = DeltaTable(str(self.table_path))

            # Use Delta Lake's update functionality
            # Build updates dictionary from data
            if len(data.rows) > 0:
                first_row = data.rows[0]
                updates = {
                    "name": f"'{first_row.name}'",
                    "value": str(first_row.value),
                }

                # Use condition if provided, otherwise update based on id
                if condition is None:
                    condition = f"id = {first_row.id}"

                self.delta_table.update(
                    updates=updates,
                    predicate=condition,
                )

            version = self.delta_table.version()
            logger.info(f"Updated data in Delta table, version: {version}")

            return OperationResult(
                operation=OperationType.UPDATE,
                success=True,
                message=f"Updated data (version {version})",
                metadata={"version": version, "num_rows": len(data.rows)},
            )
        except Exception as e:
            logger.error(f"Failed to update data: {e}")
            return OperationResult(
                operation=OperationType.UPDATE,
                success=False,
                message=f"Failed to update data: {e}",
            )

    def delete_data(self, condition: str) -> OperationResult:
        """Delete data from the Delta Lake table.

        Args:
            condition: SQL condition for filtering rows to delete (e.g., "id = 1")

        Returns:
            Result of the delete operation
        """
        try:
            self.delta_table = DeltaTable(str(self.table_path))

            # Use Delta Lake's delete functionality
            self.delta_table.delete(predicate=condition)

            version = self.delta_table.version()
            logger.info(f"Deleted data from Delta table, version: {version}")

            return OperationResult(
                operation=OperationType.DELETE,
                success=True,
                message=f"Deleted data matching condition: {condition}",
                metadata={"version": version, "condition": condition},
            )
        except Exception as e:
            logger.error(f"Failed to delete data: {e}")
            return OperationResult(
                operation=OperationType.DELETE,
                success=False,
                message=f"Failed to delete data: {e}",
            )

    def perform_maintenance(self) -> OperationResult:
        """Perform Delta Lake maintenance operations.

        Includes:
        - Checkpoint creation
        - Vacuum (removes old files)
        - Optimize (compaction)

        Returns:
            Result of the maintenance operation
        """
        try:
            self.delta_table = DeltaTable(str(self.table_path))

            operations_performed = []

            # Create checkpoint
            self.delta_table.create_checkpoint()
            operations_performed.append("checkpoint")
            logger.info("Created checkpoint for Delta table")

            # Try to run vacuum (may fail if table is too new)
            try:
                self.delta_table.vacuum(retention_hours=0, enforce_retention_duration=False)
                operations_performed.append("vacuum")
                logger.info("Vacuumed old files from Delta table")
            except Exception as e:
                logger.warning(f"Vacuum not performed: {e}")

            # Note: optimize() method compacts small files
            # It's available in the DeltaTable class
            try:
                self.delta_table.optimize.compact()
                operations_performed.append("optimize/compact")
                logger.info("Optimized Delta table (compaction)")
            except AttributeError:
                logger.warning("Optimize not available in this version of deltalake")

            return OperationResult(
                operation=OperationType.CHECKPOINT,
                success=True,
                message=f"Maintenance completed: {', '.join(operations_performed)}",
                metadata={
                    "version": self.delta_table.version(),
                    "operations": operations_performed,
                },
            )
        except Exception as e:
            logger.error(f"Failed to perform maintenance: {e}")
            return OperationResult(
                operation=OperationType.CHECKPOINT,
                success=False,
                message=f"Failed to perform maintenance: {e}",
            )

    def clone_table(self, destination: str | Path) -> CloneMetadata:
        """Clone the Delta Lake table to a new location.

        Delta Lake doesn't have built-in shallow clone in Python API,
        so we'll copy all files.

        Args:
            destination: Destination path for the clone

        Returns:
            Metadata about the clone operation
        """
        try:
            dest_path = Path(destination)
            dest_path.parent.mkdir(parents=True, exist_ok=True)

            # Copy entire table directory
            shutil.copytree(self.table_path, dest_path, dirs_exist_ok=False)

            # List all files copied
            files_copied = [
                str(f.relative_to(dest_path)) for f in dest_path.rglob("*") if f.is_file()
            ]

            logger.info(f"Cloned Delta table from {self.table_path} to {dest_path}")

            return CloneMetadata(
                source=str(self.table_path),
                destination=str(dest_path),
                files_copied=files_copied,
                success=True,
                message=f"Cloned {len(files_copied)} files",
            )
        except Exception as e:
            logger.error(f"Failed to clone table: {e}")
            return CloneMetadata(
                source=str(self.table_path),
                destination=str(destination),
                success=False,
                message=f"Failed to clone: {e}",
            )

    def create_branch(self, branch_name: str) -> BranchMetadata:
        """Create a branch of the Delta Lake table.

        Delta Lake doesn't have native branching in the Python API.

        Args:
            branch_name: Name of the branch to create

        Returns:
            Metadata about the created branch

        Raises:
            NotImplementedError: Delta Lake doesn't support branching
        """
        raise NotImplementedError(
            "Delta Lake does not support branching in the Python API. "
            "Use table cloning for similar functionality."
        )

    def merge_branch(self, branch_name: str, target: str | None = None) -> OperationResult:
        """Merge a branch into another branch or main.

        Delta Lake doesn't have native branching/merging.

        Args:
            branch_name: Name of the branch to merge
            target: Target branch (None for main)

        Returns:
            Result of the merge operation

        Raises:
            NotImplementedError: Delta Lake doesn't support branching
        """
        raise NotImplementedError(
            "Delta Lake does not support branching/merging in the Python API. "
            "Use table cloning for similar functionality."
        )

    def get_metadata(self) -> TableMetadata:
        """Get metadata about the Delta Lake table.

        Returns:
            Table metadata including file information
        """
        try:
            self.delta_table = DeltaTable(str(self.table_path))

            files: list[FileMetadata] = []
            for file_path in self.list_files():
                if file_path.is_file():
                    stat = file_path.stat()
                    files.append(
                        FileMetadata(
                            path=str(file_path.relative_to(self.table_path)),
                            size=stat.st_size,
                            format=file_path.suffix[1:] if file_path.suffix else "unknown",
                            created_at=datetime.fromtimestamp(stat.st_ctime),
                        )
                    )

            return TableMetadata(
                name=self.table_name,
                location=str(self.table_path),
                format="delta",
                version=self.delta_table.version(),
                files=files,
                properties={"schema": str(self.delta_table.schema())},
            )
        except Exception as e:
            logger.error(f"Failed to get metadata: {e}")
            return TableMetadata(
                name=self.table_name,
                location=str(self.table_path),
                format="delta",
                properties={"error": str(e)},
            )

    def visualize_structure(self) -> dict[str, str]:
        """Visualize the Delta Lake table structure as YAML.

        Returns:
            Dictionary mapping file paths to YAML representations
        """
        result: dict[str, str] = {}

        # Get transaction log files
        delta_log = self.table_path / "_delta_log"
        if delta_log.exists():
            result.update(format_metadata_files(delta_log, "*.json"))
            result.update(format_metadata_files(delta_log, "*.checkpoint.parquet"))

        return result

    def export_scratch(self, output_dir: str | Path) -> dict[str, Any]:
        """Export the Delta transaction log as YAML files to a scratch directory.

        Saves each transaction log .json entry as a paired .yaml file so agents
        and users can inspect commit history in a human-readable form without
        needing a binary reader.

        Args:
            output_dir: Directory where YAML explanation files are written.

        Returns:
            Dict with ``output_dir`` and ``file_count`` keys.
        """
        from table_formats_demo.utils.yaml_helpers import file_to_yaml, save_yaml

        out = Path(output_dir)
        out.mkdir(parents=True, exist_ok=True)

        delta_log = self.table_path / "_delta_log"
        exported: list[str] = []
        if delta_log.exists():
            for src in sorted(delta_log.iterdir()):
                if src.is_file() and (src.suffix == ".json" or src.name.endswith(".checkpoint.parquet")):
                    yaml_path = out / (src.name + ".yaml")
                    yaml_path.write_text(file_to_yaml(src), encoding="utf-8")
                    exported.append(src.name)

        save_yaml({"source": str(delta_log), "files": exported}, out / "delta_scratch_index.yaml")
        logger.info("Exported %d Delta log entries to %s", len(exported), out)
        return {"output_dir": str(out), "file_count": len(exported)}
