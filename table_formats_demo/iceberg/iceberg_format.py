"""Apache Iceberg table format implementation."""

import shutil
from datetime import datetime
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
from pyiceberg.catalog import load_catalog
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.types import DoubleType, IntegerType, NestedField, StringType, TimestampType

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


class IcebergFormat(TableFormat):
    """Apache Iceberg implementation of the table format interface.

    Iceberg provides high-performance table format with snapshot isolation,
    time travel, and schema evolution.
    """

    def __init__(self, base_path: str | Path, table_name: str) -> None:
        """Initialize Iceberg format.

        Args:
            base_path: Base directory for table storage
            table_name: Name of the table
        """
        super().__init__(base_path, table_name)
        self.catalog_path = self.base_path / "catalog"
        self.catalog_path.mkdir(parents=True, exist_ok=True)

        # Initialize catalog configuration
        self.catalog_config = {
            "type": "sql",
            "uri": f"sqlite:///{self.catalog_path}/catalog.db",
            "warehouse": str(self.base_path),
        }

        self.table: Table | None = None
        logger.info(f"Initialized Iceberg format for table: {table_name}")

    def _get_catalog(self) -> Any:
        """Get or create Iceberg catalog."""
        return load_catalog("local", **self.catalog_config)

    def _get_schema(self) -> Schema:
        """Get Iceberg schema for the table."""
        return Schema(
            NestedField(1, "id", IntegerType(), required=True),
            NestedField(2, "name", StringType(), required=True),
            NestedField(3, "value", DoubleType(), required=True),
            NestedField(4, "timestamp", TimestampType(), required=True),
        )

    def create_table(self, initial_data: TableData | None = None) -> OperationResult:
        """Create a new Iceberg table.

        Args:
            initial_data: Optional initial data to populate the table

        Returns:
            Result of the create operation
        """
        try:
            catalog = self._get_catalog()
            schema = self._get_schema()

            # Create namespace if it doesn't exist
            try:
                catalog.create_namespace("default")
            except Exception:
                pass  # Namespace may already exist

            # Create table
            self.table = catalog.create_table(
                identifier=f"default.{self.table_name}",
                schema=schema,
            )

            # Add initial data if provided
            if initial_data:
                df = pd.DataFrame(initial_data.to_records())
                # Ensure proper types for Iceberg
                df["id"] = df["id"].astype("int32")
                df["name"] = df["name"].astype("str")
                df["value"] = df["value"].astype("float64")
                df["timestamp"] = pd.to_datetime(df["timestamp"]).astype("datetime64[us]")

                # Create Arrow table with Iceberg schema
                arrow_schema = pa.schema(
                    [
                        pa.field("id", pa.int32(), nullable=False),
                        pa.field("name", pa.string(), nullable=False),
                        pa.field("value", pa.float64(), nullable=False),
                        pa.field("timestamp", pa.timestamp("us"), nullable=False),
                    ]
                )
                arrow_table = pa.Table.from_pandas(df, schema=arrow_schema)
                self.table.append(arrow_table)
                num_rows = len(df)
            else:
                num_rows = 0

            logger.info(f"Created Iceberg table: {self.table_name}")

            return OperationResult(
                operation=OperationType.CREATE,
                success=True,
                message=f"Iceberg table created: {self.table_name}",
                metadata={
                    "snapshot_id": (
                        snapshot.snapshot_id
                        if (snapshot := self.table.current_snapshot())
                        else None
                    ),
                    "num_rows": num_rows,
                },
            )
        except Exception as e:
            logger.error(f"Failed to create Iceberg table: {e}")
            return OperationResult(
                operation=OperationType.CREATE,
                success=False,
                message=f"Failed to create table: {e}",
            )

    def append_data(self, data: TableData) -> OperationResult:
        """Append data to the Iceberg table.

        Args:
            data: Data to append

        Returns:
            Result of the append operation
        """
        try:
            if not self.table:
                catalog = self._get_catalog()
                self.table = catalog.load_table(f"default.{self.table_name}")

            df = pd.DataFrame(data.to_records())
            # Ensure proper types for Iceberg
            df["id"] = df["id"].astype("int32")
            df["name"] = df["name"].astype("str")
            df["value"] = df["value"].astype("float64")
            df["timestamp"] = pd.to_datetime(df["timestamp"]).astype("datetime64[us]")

            # Create Arrow table with Iceberg schema
            arrow_schema = pa.schema(
                [
                    pa.field("id", pa.int32(), nullable=False),
                    pa.field("name", pa.string(), nullable=False),
                    pa.field("value", pa.float64(), nullable=False),
                    pa.field("timestamp", pa.timestamp("us"), nullable=False),
                ]
            )
            arrow_table = pa.Table.from_pandas(df, schema=arrow_schema)
            self.table.append(arrow_table)

            logger.info(f"Appended {len(df)} rows to Iceberg table")

            return OperationResult(
                operation=OperationType.APPEND,
                success=True,
                message=f"Appended {len(df)} rows",
                metadata={
                    "snapshot_id": (
                        snapshot.snapshot_id
                        if (snapshot := self.table.current_snapshot())
                        else None
                    ),
                    "num_rows": len(df),
                },
            )
        except Exception as e:
            logger.error(f"Failed to append data: {e}")
            return OperationResult(
                operation=OperationType.APPEND,
                success=False,
                message=f"Failed to append data: {e}",
            )

    def update_data(self, data: TableData, condition: str | None = None) -> OperationResult:
        """Update data in the Iceberg table.

        Uses overwrite with predicate to replace matching rows.

        Args:
            data: New data to write
            condition: Optional SQL condition for filtering rows to update

        Returns:
            Result of the update operation
        """
        try:
            if not self.table:
                catalog = self._get_catalog()
                self.table = catalog.load_table(f"default.{self.table_name}")

            df = pd.DataFrame(data.to_records())
            # Ensure proper types for Iceberg
            df["id"] = df["id"].astype("int32")
            df["name"] = df["name"].astype("str")
            df["value"] = df["value"].astype("float64")
            df["timestamp"] = pd.to_datetime(df["timestamp"]).astype("datetime64[us]")

            # Create Arrow table with Iceberg schema
            arrow_schema = pa.schema(
                [
                    pa.field("id", pa.int32(), nullable=False),
                    pa.field("name", pa.string(), nullable=False),
                    pa.field("value", pa.float64(), nullable=False),
                    pa.field("timestamp", pa.timestamp("us"), nullable=False),
                ]
            )
            arrow_table = pa.Table.from_pandas(df, schema=arrow_schema)

            # Use overwrite with predicate if condition provided
            if condition:
                self.table.overwrite(arrow_table, overwrite_filter=condition)
            else:
                # Update based on id from the data
                if len(data.rows) > 0:
                    ids = [row.id for row in data.rows]
                    if len(ids) == 1:
                        condition = f"id = {ids[0]}"
                    else:
                        condition = f"id IN ({', '.join(map(str, ids))})"
                    self.table.overwrite(arrow_table, overwrite_filter=condition)

            logger.info("Updated data in Iceberg table")

            return OperationResult(
                operation=OperationType.UPDATE,
                success=True,
                message="Updated data via overwrite",
                metadata={
                    "snapshot_id": (
                        snapshot.snapshot_id
                        if (snapshot := self.table.current_snapshot())
                        else None
                    ),
                    "num_rows": len(df),
                    "condition": condition,
                },
            )
        except Exception as e:
            logger.error(f"Failed to update data: {e}")
            return OperationResult(
                operation=OperationType.UPDATE,
                success=False,
                message=f"Failed to update data: {e}",
            )

    def delete_data(self, condition: str) -> OperationResult:
        """Delete data from the Iceberg table.

        Args:
            condition: SQL condition for filtering rows to delete

        Returns:
            Result of the delete operation
        """
        try:
            if not self.table:
                catalog = self._get_catalog()
                self.table = catalog.load_table(f"default.{self.table_name}")

            # Use Iceberg's delete functionality
            self.table.delete(delete_filter=condition)

            logger.info("Deleted data from Iceberg table")

            return OperationResult(
                operation=OperationType.DELETE,
                success=True,
                message=f"Deleted data matching condition: {condition}",
                metadata={
                    "snapshot_id": (
                        snapshot.snapshot_id
                        if (snapshot := self.table.current_snapshot())
                        else None
                    ),
                    "condition": condition,
                },
            )
        except Exception as e:
            logger.error(f"Failed to delete data: {e}")
            return OperationResult(
                operation=OperationType.DELETE,
                success=False,
                message=f"Failed to delete data: {e}",
            )

    def perform_maintenance(self) -> OperationResult:
        """Perform Iceberg maintenance operations.

        Includes:
        - Data file compaction via full-table rewrite

        Returns:
            Result of the maintenance operation
        """
        try:
            if not self.table:
                catalog = self._get_catalog()
                self.table = catalog.load_table(f"default.{self.table_name}")

            current_data = self.table.scan().to_arrow()
            row_count = current_data.num_rows

            if row_count == 0:
                logger.info("No data files to compact for Iceberg table")

                return OperationResult(
                    operation=OperationType.COMPACT,
                    success=True,
                    message="Maintenance completed: table is empty",
                    metadata={
                        "snapshot_id": (
                            snapshot.snapshot_id
                            if (snapshot := self.table.current_snapshot())
                            else None
                        ),
                        "num_rows": 0,
                        "compacted": False,
                    },
                )

            # PyIceberg's Python API does not expose a direct rewrite_data_files operation.
            # Rewriting the full table through overwrite compacts the current data files into
            # a fresh snapshot while preserving all rows.
            self.table.overwrite(current_data, overwrite_filter="id IS NOT NULL")

            logger.info("Compacted Iceberg table data files via full-table overwrite")

            return OperationResult(
                operation=OperationType.COMPACT,
                success=True,
                message="Maintenance operations completed: compacted data files",
                metadata={
                    "snapshot_id": (
                        snapshot.snapshot_id
                        if (snapshot := self.table.current_snapshot())
                        else None
                    ),
                    "num_rows": row_count,
                    "compacted": True,
                },
            )
        except Exception as e:
            logger.error(f"Failed to perform maintenance: {e}")
            return OperationResult(
                operation=OperationType.COMPACT,
                success=False,
                message=f"Failed to perform maintenance: {e}",
            )

    def clone_table(self, destination: str | Path) -> CloneMetadata:
        """Clone the Iceberg table to a new location.

        Creates a new table in the catalog pointing to the cloned data.

        Args:
            destination: Destination table name (will be created in same catalog)

        Returns:
            Metadata about the clone operation
        """
        try:
            dest_table_name = str(destination).replace("/", "_").replace("\\", "_")

            if not self.table:
                catalog = self._get_catalog()
                self.table = catalog.load_table(f"default.{self.table_name}")
            else:
                catalog = self._get_catalog()

            # Create a new table with the same schema
            schema = self.table.schema()

            # Create the cloned table in the catalog
            try:
                cloned_table = catalog.create_table(
                    identifier=f"default.{dest_table_name}",
                    schema=schema,
                )

                # Copy the data from source to destination
                source_data = self.table.scan().to_arrow()
                if source_data.num_rows > 0:
                    cloned_table.append(source_data)

                files_copied = [f"Table {dest_table_name} created in catalog"]
                logger.info(f"Cloned Iceberg table to {dest_table_name}")
            except Exception as e:
                logger.warning(f"Failed to create catalog entry: {e}")
                # Fallback to file copy
                dest_path = Path(destination)
                dest_path.parent.mkdir(parents=True, exist_ok=True)
                src_table_path = self.base_path / "default" / self.table_name
                if src_table_path.exists():
                    shutil.copytree(src_table_path, dest_path, dirs_exist_ok=False)
                    files_copied = [
                        str(f.relative_to(dest_path)) for f in dest_path.rglob("*") if f.is_file()
                    ]
                else:
                    files_copied = []

            return CloneMetadata(
                source=f"default.{self.table_name}",
                destination=f"default.{dest_table_name}",
                files_copied=files_copied,
                success=True,
                message=f"Cloned table to {dest_table_name}",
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
        """Create a branch of the Iceberg table.

        Iceberg supports branching through refs.

        Args:
            branch_name: Name of the branch to create

        Returns:
            Metadata about the created branch
        """
        try:
            if not self.table:
                catalog = self._get_catalog()
                self.table = catalog.load_table(f"default.{self.table_name}")

            # Create a branch using Iceberg's manage_snapshots API
            snapshot = self.table.current_snapshot()
            if snapshot:
                # Create a named ref (branch) pointing to the current snapshot
                try:
                    self.table.manage_snapshots().create_branch(
                        snapshot_id=snapshot.snapshot_id,
                        branch_name=branch_name,
                    ).commit()
                    logger.info(
                        f"Created branch '{branch_name}' at snapshot {snapshot.snapshot_id}"
                    )
                except Exception as e:
                    # Fallback to recording snapshot ID if manage_snapshots not available
                    logger.warning(f"Branch creation via API failed: {e}. Recording snapshot ID.")

                return BranchMetadata(
                    name=branch_name,
                    source=f"default.{self.table_name}",
                    commit_id=str(snapshot.snapshot_id),
                    properties={"snapshot_id": snapshot.snapshot_id},
                )
            else:
                raise ValueError("No current snapshot available")
        except Exception as e:
            logger.error(f"Failed to create branch: {e}")
            return BranchMetadata(
                name=branch_name,
                properties={"error": str(e)},
            )

    def merge_branch(self, branch_name: str, target: str | None = None) -> OperationResult:
        """Merge a branch into another branch or main.

        For Iceberg, this involves fast-forwarding the target ref to the branch snapshot.

        Args:
            branch_name: Name of the branch to merge
            target: Target branch (None for main)

        Returns:
            Result of the merge operation
        """
        try:
            if not self.table:
                catalog = self._get_catalog()
                self.table = catalog.load_table(f"default.{self.table_name}")

            # Get the refs and find the branch
            refs_dict = self.table.refs()

            if branch_name in refs_dict:
                branch_snapshot_id = refs_dict[branch_name].snapshot_id

                # Fast-forward main branch to the branch's snapshot
                try:
                    self.table.manage_snapshots().fast_forward_branch(
                        branch_name="main" if target is None else target,
                        to_snapshot_id=branch_snapshot_id,
                    ).commit()
                    logger.info(f"Merged branch '{branch_name}' into {target or 'main'}")

                    return OperationResult(
                        operation=OperationType.MERGE,
                        success=True,
                        message=f"Merged branch '{branch_name}' into {target or 'main'}",
                        metadata={
                            "branch": branch_name,
                            "target": target or "main",
                            "snapshot_id": branch_snapshot_id,
                        },
                    )
                except Exception as e:
                    logger.warning(f"Fast-forward merge failed: {e}")
                    return OperationResult(
                        operation=OperationType.MERGE,
                        success=False,
                        message=f"Merge not supported: {e}",
                    )
            else:
                raise ValueError(f"Branch '{branch_name}' not found in refs")

        except Exception as e:
            logger.error(f"Failed to merge branch: {e}")
            return OperationResult(
                operation=OperationType.MERGE,
                success=False,
                message=f"Failed to merge branch: {e}",
            )

    def get_metadata(self) -> TableMetadata:
        """Get metadata about the Iceberg table.

        Returns:
            Table metadata including file information
        """
        try:
            if not self.table:
                catalog = self._get_catalog()
                self.table = catalog.load_table(f"default.{self.table_name}")

            files: list[FileMetadata] = []
            table_path = self.base_path / "default" / self.table_name

            if table_path.exists():
                for file_path in table_path.rglob("*"):
                    if file_path.is_file():
                        stat = file_path.stat()
                        files.append(
                            FileMetadata(
                                path=str(file_path.relative_to(table_path)),
                                size=stat.st_size,
                                format=file_path.suffix[1:] if file_path.suffix else "unknown",
                                created_at=datetime.fromtimestamp(stat.st_ctime),
                            )
                        )

            snapshot = self.table.current_snapshot()

            return TableMetadata(
                name=self.table_name,
                location=str(table_path),
                format="iceberg",
                version=snapshot.snapshot_id if snapshot else None,
                files=files,
                properties={"schema": str(self.table.schema())},
            )
        except Exception as e:
            logger.error(f"Failed to get metadata: {e}")
            return TableMetadata(
                name=self.table_name,
                location=str(self.base_path / "default" / self.table_name),
                format="iceberg",
                properties={"error": str(e)},
            )

    def visualize_structure(self) -> dict[str, str]:
        """Visualize the Iceberg table structure as YAML.

        Returns:
            Dictionary mapping file paths to YAML representations
        """
        result: dict[str, str] = {}

        # Get metadata directory
        table_path = self.base_path / "default" / self.table_name
        metadata_dir = table_path / "metadata"

        if metadata_dir.exists():
            # Format manifest and metadata JSON files
            result.update(format_metadata_files(metadata_dir, "*.json"))
            # Also include Avro manifest files
            result.update(format_metadata_files(metadata_dir, "*.avro"))

        return result

    def export_scratch(self, output_dir: str | Path) -> dict[str, Any]:
        """Export all Iceberg metadata files as YAML to a scratch directory.

        Saves each .json and .avro file under the table metadata directory as a
        paired .yaml file so agents and users can inspect the raw Iceberg file
        structure without needing a binary reader.

        Args:
            output_dir: Directory where YAML explanation files are written.

        Returns:
            Dict with ``output_dir`` and ``file_count`` keys.
        """
        from table_formats_demo.utils.yaml_helpers import file_to_yaml, save_yaml

        out = Path(output_dir)
        out.mkdir(parents=True, exist_ok=True)

        table_path = self.base_path / "default" / self.table_name
        metadata_dir = table_path / "metadata"

        exported: list[str] = []
        if metadata_dir.exists():
            for src in sorted(metadata_dir.iterdir()):
                if src.suffix in (".json", ".avro") and src.is_file():
                    yaml_path = out / (src.name + ".yaml")
                    yaml_path.write_text(file_to_yaml(src), encoding="utf-8")
                    exported.append(src.name)

        save_yaml({"source": str(metadata_dir), "files": exported}, out / "iceberg_scratch_index.yaml")
        logger.info("Exported %d Iceberg metadata files to %s", len(exported), out)
        return {"output_dir": str(out), "file_count": len(exported)}
