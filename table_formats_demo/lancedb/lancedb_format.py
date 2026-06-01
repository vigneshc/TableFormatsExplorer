"""LanceDB table format implementation."""

from __future__ import annotations

import re
import shutil
from datetime import datetime
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa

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
from table_formats_demo.utils.yaml_helpers import file_to_yaml, format_metadata_files, save_yaml

logger = setup_logger(__name__)


class LanceDBFormat(TableFormat):
    """LanceDB implementation of the table format interface.

    This wrapper uses local LanceDB storage so demos run fully offline.
    """

    def __init__(self, base_path: str | Path, table_name: str) -> None:
        super().__init__(base_path, table_name)
        # LanceDB persists each table as <name>.lance under the DB directory.
        self.table_path = self.base_path / f"{table_name}.lance"
        self._db: Any | None = None
        self._table: Any | None = None
        logger.info("Initialized LanceDB format for table: %s", table_name)

    def _connect(self) -> Any:
        """Open a local LanceDB connection rooted at base_path."""
        if self._db is None:
            import lancedb

            self.base_path.mkdir(parents=True, exist_ok=True)
            self._db = lancedb.connect(str(self.base_path))
        return self._db

    def _load_table(self) -> Any:
        """Load the current table handle from LanceDB."""
        if self._table is None:
            self._table = self._connect().open_table(self.table_name)
        return self._table

    def _to_arrow(self, data: TableData | None) -> pa.Table:
        """Convert TableData into Arrow table with a stable schema."""
        schema = pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("name", pa.string()),
                pa.field("value", pa.float64()),
                pa.field("timestamp", pa.timestamp("us")),
            ]
        )

        if data and data.rows:
            df = pd.DataFrame(data.to_records())
            df["id"] = df["id"].astype("int64")
            df["name"] = df["name"].astype("str")
            df["value"] = df["value"].astype("float64")
            df["timestamp"] = pd.to_datetime(df["timestamp"]).astype("datetime64[us]")
            return pa.Table.from_pandas(df, schema=schema)

        return pa.Table.from_pydict(
            {"id": [], "name": [], "value": [], "timestamp": []},
            schema=schema,
        )

    def _parse_id_condition(self, condition: str | None) -> int | None:
        """Parse simple id equality predicates such as 'id = 5'."""
        if condition is None:
            return None

        match = re.fullmatch(r"\s*id\s*(?:=|==)\s*(\d+)\s*", condition)
        if match is None:
            return None
        return int(match.group(1))

    def _table_as_dataframe(self) -> pd.DataFrame:
        """Read table content as a pandas DataFrame."""
        table = self._load_table().to_arrow()
        return table.to_pandas()

    def _overwrite_dataframe(self, df: pd.DataFrame) -> None:
        """Write a full DataFrame back as the current table version."""
        db = self._connect()
        arrow_table = pa.Table.from_pandas(df, preserve_index=False)
        self._table = db.create_table(self.table_name, data=arrow_table, mode="overwrite")

    def create_table(self, initial_data: TableData | None = None) -> OperationResult:
        """Create a local LanceDB table."""
        try:
            db = self._connect()

            if hasattr(db, "drop_table"):
                try:
                    db.drop_table(self.table_name)  # type: ignore[attr-defined]
                except Exception:
                    pass

            arrow_table = self._to_arrow(initial_data)
            self._table = db.create_table(self.table_name, data=arrow_table, mode="overwrite")

            num_rows = arrow_table.num_rows
            return OperationResult(
                operation=OperationType.CREATE,
                success=True,
                message=f"LanceDB table created at {self.table_path}",
                metadata={"num_rows": num_rows},
            )
        except Exception as e:
            logger.error("Failed to create LanceDB table: %s", e)
            return OperationResult(
                operation=OperationType.CREATE,
                success=False,
                message=f"Failed to create table: {e}",
            )

    def append_data(self, data: TableData) -> OperationResult:
        """Append rows to the LanceDB table."""
        try:
            table = self._load_table()
            records = [row.model_dump(mode="json") for row in data.rows]
            table.add(records)
            return OperationResult(
                operation=OperationType.APPEND,
                success=True,
                message=f"Appended {len(records)} rows",
                metadata={"num_rows": len(records)},
            )
        except Exception as e:
            logger.error("Failed to append data: %s", e)
            return OperationResult(
                operation=OperationType.APPEND,
                success=False,
                message=f"Failed to append data: {e}",
            )

    def update_data(self, data: TableData, condition: str | None = None) -> OperationResult:
        """Update rows by rewriting the table for simple id predicates."""
        try:
            target_id = self._parse_id_condition(condition)
            if target_id is None and data.rows:
                target_id = data.rows[0].id

            if target_id is None:
                return OperationResult(
                    operation=OperationType.UPDATE,
                    success=False,
                    message="No target row id provided for update",
                    metadata={"num_rows": 0},
                )

            df = self._table_as_dataframe()
            if df.empty:
                return OperationResult(
                    operation=OperationType.UPDATE,
                    success=False,
                    message="Table is empty",
                    metadata={"num_rows": 0},
                )

            updated_count = 0
            replacement = next((row for row in data.rows if row.id == target_id), None)
            if replacement is not None:
                mask = df["id"] == target_id
                updated_count = int(mask.sum())
                if updated_count > 0:
                    df.loc[mask, "name"] = replacement.name
                    df.loc[mask, "value"] = replacement.value
                    df.loc[mask, "timestamp"] = replacement.timestamp
                    self._overwrite_dataframe(df)

            return OperationResult(
                operation=OperationType.UPDATE,
                success=updated_count > 0,
                message=f"Updated {updated_count} rows",
                metadata={"num_rows": updated_count, "condition": condition},
            )
        except Exception as e:
            logger.error("Failed to update data: %s", e)
            return OperationResult(
                operation=OperationType.UPDATE,
                success=False,
                message=f"Failed to update data: {e}",
            )

    def delete_data(self, condition: str) -> OperationResult:
        """Delete rows by rewriting the table for simple id predicates."""
        try:
            target_id = self._parse_id_condition(condition)
            if target_id is None:
                return OperationResult(
                    operation=OperationType.DELETE,
                    success=False,
                    message=f"Unsupported delete condition: {condition}",
                    metadata={"num_rows": 0},
                )

            df = self._table_as_dataframe()
            if df.empty:
                return OperationResult(
                    operation=OperationType.DELETE,
                    success=False,
                    message="Table is empty",
                    metadata={"num_rows": 0},
                )

            before = len(df)
            filtered = df[df["id"] != target_id]
            deleted = before - len(filtered)
            if deleted > 0:
                self._overwrite_dataframe(filtered)

            return OperationResult(
                operation=OperationType.DELETE,
                success=deleted > 0,
                message=f"Deleted {deleted} rows",
                metadata={"num_rows": deleted, "condition": condition},
            )
        except Exception as e:
            logger.error("Failed to delete data: %s", e)
            return OperationResult(
                operation=OperationType.DELETE,
                success=False,
                message=f"Failed to delete data: {e}",
            )

    def perform_maintenance(self) -> OperationResult:
        """Run available LanceDB maintenance hooks when present."""
        try:
            table = self._load_table()
            operations: list[str] = []
            skipped: list[str] = []

            # Newer LanceDB versions expose optimize(); keep graceful fallback.
            if hasattr(table, "optimize"):
                try:
                    table.optimize()
                    operations.append("optimize")
                except Exception as exc:
                    skipped.append(f"optimize: {exc}")

            if hasattr(table, "cleanup_old_versions"):
                try:
                    table.cleanup_old_versions()
                    operations.append("cleanup_old_versions")
                except Exception as exc:
                    skipped.append(f"cleanup_old_versions: {exc}")

            if not operations:
                operations.append("none_available")

            return OperationResult(
                operation=OperationType.OPTIMIZE,
                success=True,
                message=f"Maintenance completed: {', '.join(operations)}",
                metadata={"operations": operations, "skipped": skipped},
            )
        except Exception as e:
            logger.error("Failed to perform maintenance: %s", e)
            return OperationResult(
                operation=OperationType.OPTIMIZE,
                success=False,
                message=f"Failed to perform maintenance: {e}",
            )

    def clone_table(self, destination: str | Path) -> CloneMetadata:
        """Clone a LanceDB table by copying its local .lance directory."""
        try:
            dest_path = Path(destination)
            dest_path.parent.mkdir(parents=True, exist_ok=True)
            shutil.copytree(self.table_path, dest_path, dirs_exist_ok=False)
            files_copied = [str(f.relative_to(dest_path)) for f in dest_path.rglob("*") if f.is_file()]

            return CloneMetadata(
                source=str(self.table_path),
                destination=str(dest_path),
                files_copied=files_copied,
                success=True,
                message=f"Cloned {len(files_copied)} files",
            )
        except Exception as e:
            logger.error("Failed to clone table: %s", e)
            return CloneMetadata(
                source=str(self.table_path),
                destination=str(destination),
                success=False,
                message=f"Failed to clone: {e}",
            )

    def create_branch(self, branch_name: str) -> BranchMetadata:
        """LanceDB does not expose branching in local Python API."""
        raise NotImplementedError(
            "LanceDB does not support table branching in the local Python API. "
            "Use table cloning for similar behavior."
        )

    def merge_branch(self, branch_name: str, target: str | None = None) -> OperationResult:
        """LanceDB does not expose branch merge semantics."""
        raise NotImplementedError(
            "LanceDB does not support branch merge in the local Python API."
        )

    def get_metadata(self) -> TableMetadata:
        """Return table metadata and local file inventory."""
        try:
            files: list[FileMetadata] = []
            if self.table_path.exists():
                for file_path in self.table_path.rglob("*"):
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

            row_count = 0
            if self.table_path.exists():
                row_count = int(self._load_table().count_rows())

            return TableMetadata(
                name=self.table_name,
                location=str(self.table_path),
                format="lancedb",
                files=files,
                properties={"num_rows": row_count},
            )
        except Exception as e:
            logger.error("Failed to get metadata: %s", e)
            return TableMetadata(
                name=self.table_name,
                location=str(self.table_path),
                format="lancedb",
                properties={"error": str(e)},
            )

    def visualize_structure(self) -> dict[str, str]:
        """Render LanceDB metadata files as YAML where possible."""
        result: dict[str, str] = {}
        if self.table_path.exists():
            result.update(format_metadata_files(self.table_path, "*.json"))
            result.update(format_metadata_files(self.table_path, "*.manifest"))

        return result

    def export_scratch(self, output_dir: str | Path) -> dict[str, Any]:
        """Export human-readable summaries of LanceDB table metadata."""
        out = Path(output_dir)
        out.mkdir(parents=True, exist_ok=True)

        exported: list[str] = []
        for src in sorted(self.table_path.rglob("*")) if self.table_path.exists() else []:
            if not src.is_file():
                continue
            if src.suffix.lower() not in {".json", ".manifest"}:
                continue

            yaml_path = out / (src.name + ".yaml")
            yaml_path.write_text(file_to_yaml(src), encoding="utf-8")
            exported.append(str(src.relative_to(self.table_path)))

        metadata = self.get_metadata().model_dump(mode="json")
        save_yaml(metadata, out / "lancedb_table_metadata.yaml")
        save_yaml(
            {
                "source": str(self.table_path),
                "files": exported,
            },
            out / "lancedb_scratch_index.yaml",
        )

        return {"output_dir": str(out), "file_count": len(exported)}
