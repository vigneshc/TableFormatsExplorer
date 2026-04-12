"""Simple step-by-step SlateDB workflow for local manifest exploration.

This module intentionally keeps the API minimal and close to real usage.
It does not inherit from the generic TableFormat abstraction.

Supported steps:
1. Open a DB
2. Write enough content to create WAL SST files (without creating L0)
3. Flush memtable to L0
4. Compact L0
5. Create a checkpoint
6. Create a clone

It also exports manifest history as JSON and YAML so each manifest version can
be inspected independently.
"""

from __future__ import annotations

import argparse
import json
import shutil
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import slatedb

from table_formats_demo.base.models import (
    BranchMetadata,
    CloneMetadata,
    FileMetadata,
    OperationResult,
    OperationType,
    TableData,
    TableMetadata,
)
from table_formats_demo.utils.logging_config import setup_logger
from table_formats_demo.utils.yaml_helpers import json_to_yaml, save_yaml

logger = setup_logger(__name__)


@dataclass(slots=True)
class SlateDBPaths:
    """Resolved paths for a SlateDB table."""

    base_path: Path
    table_name: str

    @property
    def table_path(self) -> Path:
        return self.base_path / self.table_name

    @property
    def object_store_url(self) -> str:
        return f"file://{self.base_path.absolute()}"


class SlateDBFormat:
    """Minimal SlateDB workflow wrapper for step-by-step demos.

    The class keeps only operational methods needed for demonstration and
    metadata inspection, with one method per major step.
    """

    def __init__(self, base_path: str | Path, table_name: str) -> None:
        self.paths = SlateDBPaths(base_path=Path(base_path), table_name=table_name)
        self.db: slatedb.SlateDB | None = None
        self._next_id = 1

    @property
    def base_path(self) -> Path:
        return self.paths.base_path

    @property
    def table_name(self) -> str:
        return self.paths.table_name

    @property
    def table_path(self) -> Path:
        return self.paths.table_path

    def _admin(self, table_name: str | None = None) -> slatedb.SlateDBAdmin:
        """Create admin handle for the current or target table."""
        return slatedb.SlateDBAdmin(
            table_name if table_name is not None else self.paths.table_name,
            url=self.paths.object_store_url,
        )

    def _make_admin(self, table_name: str | None = None) -> slatedb.SlateDBAdmin:
        """Alias for _admin(); present for demo script compatibility."""
        return self._admin(table_name)

    def _open_db(self) -> None:
        """Open DB and load ID cursor from metadata if present."""
        if self.db is not None:
            return

        self.paths.base_path.mkdir(parents=True, exist_ok=True)
        self.db = slatedb.SlateDB(self.paths.table_name, url=self.paths.object_store_url)

        raw_next_id = self.db.get(b"meta:next_id")
        if raw_next_id:
            self._next_id = int(raw_next_id.decode("utf-8"))

    def _close_db(self) -> None:
        """Persist ID cursor, flush, and close DB if open."""
        if self.db is None:
            return

        self.db.put(b"meta:next_id", str(self._next_id).encode("utf-8"))
        self.db.flush()
        self.db.close()
        self.db = None

    def _metrics(self) -> dict[str, Any]:
        """Return current SlateDB metrics."""
        assert self.db is not None
        return dict(self.db.metrics())

    def _row_key(self, row_id: int) -> bytes:
        """Return stable row key bytes."""
        return f"row:{row_id:010d}".encode("utf-8")

    def _read_rows(self) -> list[dict[str, Any]]:
        """Return decoded row payloads sorted by row id."""
        self._open_db()
        assert self.db is not None

        rows: list[dict[str, Any]] = []
        for _, value in self.db.scan(b"row:"):
            rows.append(json.loads(value.decode("utf-8")))

        rows.sort(key=lambda row: int(row["id"]))
        return rows

    def _parse_id_condition(self, condition: str | None) -> int | None:
        """Extract a row id from simple id equality conditions."""
        if condition is None:
            return None

        normalized = condition.replace(" ", "")
        for separator in ("=", "=="):
            prefix = f"id{separator}"
            if normalized.startswith(prefix):
                return int(normalized[len(prefix):])
        return None

    def _write_rows(self, count: int, name_prefix: str, value_multiplier: float) -> int:
        """Write rows to SlateDB using one write batch."""
        assert self.db is not None
        batch = slatedb.WriteBatch()

        for _ in range(count):
            row_id = self._next_id
            payload = {
                "id": row_id,
                "name": f"{name_prefix}_{row_id}",
                "value": float(row_id) * value_multiplier,
            }
            batch.put(self._row_key(row_id), json.dumps(payload).encode("utf-8"))
            self._next_id += 1

        self.db.write(batch)
        return count

    def create_table(self, initial_data: TableData | None = None) -> OperationResult:
        """Create a SlateDB table and optionally seed it with rows."""
        self.reset()
        self._open_db()
        try:
            rows_written = 0
            if initial_data is not None:
                batch = slatedb.WriteBatch()
                for row in initial_data.rows:
                    payload = row.model_dump(mode="json")
                    batch.put(self._row_key(row.id), json.dumps(payload).encode("utf-8"))
                    rows_written += 1
                self.db.write(batch)
                self._next_id = max(self._next_id, max(row.id for row in initial_data.rows) + 1)

            self.db.flush()
            return OperationResult(
                operation=OperationType.CREATE,
                success=True,
                message=f"Created SlateDB table: {self.table_name}",
                metadata={"num_rows": rows_written, "table_path": str(self.table_path)},
            )
        finally:
            self._close_db()

    def append_data(self, data: TableData) -> OperationResult:
        """Append rows to the current SlateDB table."""
        self._open_db()
        try:
            batch = slatedb.WriteBatch()
            for row in data.rows:
                payload = row.model_dump(mode="json")
                batch.put(self._row_key(row.id), json.dumps(payload).encode("utf-8"))
                self._next_id = max(self._next_id, row.id + 1)

            self.db.write(batch)
            self.db.flush()
            return OperationResult(
                operation=OperationType.APPEND,
                success=True,
                message=f"Appended {len(data.rows)} rows to SlateDB table",
                metadata={"num_rows": len(data.rows)},
            )
        finally:
            self._close_db()

    def update_data(self, data: TableData, condition: str | None = None) -> OperationResult:
        """Update rows matching a simple id equality condition."""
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

        self._open_db()
        try:
            batch = slatedb.WriteBatch()
            updated = 0
            for row in data.rows:
                if row.id != target_id:
                    continue
                payload = row.model_dump(mode="json")
                batch.put(self._row_key(target_id), json.dumps(payload).encode("utf-8"))
                updated += 1

            if updated:
                self.db.write(batch)
                self.db.flush()

            return OperationResult(
                operation=OperationType.UPDATE,
                success=updated > 0,
                message=f"Updated {updated} rows in SlateDB table",
                metadata={"num_rows": updated},
            )
        finally:
            self._close_db()

    def delete_data(self, condition: str) -> OperationResult:
        """Delete rows matching a simple id equality condition."""
        target_id = self._parse_id_condition(condition)
        if target_id is None:
            return OperationResult(
                operation=OperationType.DELETE,
                success=False,
                message=f"Unsupported delete condition: {condition}",
                metadata={"num_rows": 0},
            )

        self._open_db()
        try:
            existing = self.db.get(self._row_key(target_id))
            deleted = 0
            if existing is not None:
                batch = slatedb.WriteBatch()
                batch.delete(self._row_key(target_id))
                self.db.write(batch)
                self.db.flush()
                deleted = 1

            return OperationResult(
                operation=OperationType.DELETE,
                success=deleted > 0,
                message=f"Deleted {deleted} rows from SlateDB table",
                metadata={"num_rows": deleted},
            )
        finally:
            self._close_db()

    def perform_maintenance(self) -> OperationResult:
        """Trigger a SlateDB compaction workflow."""
        self._open_db()
        try:
            self.db.flush_with_options("MemTable")
        finally:
            self._close_db()

        result = self.compact()
        return OperationResult(
            operation=OperationType.COMPACT,
            success=True,
            message=result.get("message", "Triggered SlateDB compaction"),
            metadata=result,
        )

    def clone_table(self, destination: str | Path) -> CloneMetadata:
        """Clone the table into another table directory under the same base path."""
        destination_path = Path(destination)
        clone_result = self.create_clone(clone_name=destination_path.name)
        clone_path = self.base_path / destination_path.name
        return CloneMetadata(
            source=str(self.table_path),
            destination=str(clone_path),
            files_copied=clone_result["files"],
            success=True,
            message="Created SlateDB clone",
        )

    def create_branch(self, branch_name: str) -> BranchMetadata:
        """Represent a branch as a named checkpoint-backed clone target."""
        checkpoint = self.create_checkpoint(name=branch_name)
        checkpoint_id = str(checkpoint["checkpoint"]["checkpoint_id"])
        return BranchMetadata(
            name=branch_name,
            source=str(self.table_path),
            commit_id=checkpoint_id,
            properties=checkpoint,
        )

    def merge_branch(self, branch_name: str, target: str | None = None) -> OperationResult:
        """SlateDB demo wrapper does not implement merge semantics."""
        return OperationResult(
            operation=OperationType.MERGE,
            success=False,
            message=f"Merge is not implemented for SlateDB branches: {branch_name}",
            metadata={"branch": branch_name, "target": target},
        )

    def get_metadata(self) -> TableMetadata:
        """Return table metadata, file listings, and current row count."""
        now = datetime.now()
        files = [
            FileMetadata(
                path=str(path.relative_to(self.table_path)),
                size=path.stat().st_size,
                format=path.suffix.lstrip(".") or "binary",
                created_at=datetime.fromtimestamp(path.stat().st_ctime),
            )
            for path in sorted(self.table_path.rglob("*"))
            if path.is_file()
        ] if self.table_path.exists() else []

        rows = self._read_rows() if self.table_path.exists() else []

        return TableMetadata(
            name=self.table_name,
            location=str(self.table_path),
            format="slatedb",
            files=files,
            properties={"num_rows": len(rows)},
            created_at=now,
            updated_at=now,
        )

    def visualize_structure(self) -> dict[str, str]:
        """Return a compact textual view of rows, metadata, and metrics."""
        rows = self._read_rows() if self.table_path.exists() else []
        self._open_db()
        try:
            metrics = self._metrics()
        finally:
            self._close_db()

        metadata = self.get_metadata().model_dump(mode="json")
        return {
            "rows": json.dumps(rows, indent=2),
            "metadata": json.dumps(metadata, indent=2),
            "metrics": json.dumps(metrics, indent=2, default=str),
        }

    # ---- Action-focused helpers used by demo scripts and agents ----

    def flush_wal_only(self) -> OperationResult:
        """Flush the in-memory WAL buffer to WAL SST files without promoting to L0.

        After this call, data is durable on disk but still lives in the memtable;
        the L0 SST count remains unchanged.
        """
        self._open_db()
        try:
            self.db.flush()
            return OperationResult(
                operation=OperationType.OPTIMIZE,
                success=True,
                message="Flushed WAL buffer to WAL SST files",
                metadata=self._metrics(),
            )
        finally:
            self._close_db()

    def flush_memtable_to_l0(self) -> OperationResult:
        """Freeze the active memtable and write it as a new L0 SST file.

        The manifest is updated to record the new L0 entry.  Data transitions
        from in-memory (memtable) to the first persistent LSM level.
        """
        self._open_db()
        try:
            self.db.flush_with_options("MemTable")
            return OperationResult(
                operation=OperationType.OPTIMIZE,
                success=True,
                message="Flushed memtable to L0 SST",
                metadata=self._metrics(),
            )
        finally:
            self._close_db()

    def compact_l0_to_lower_levels(self) -> OperationResult:
        """Submit a compaction job to merge L0 SSTs into sorted compacted runs."""
        result = self.compact()
        return OperationResult(
            operation=OperationType.COMPACT,
            success=True,
            message=result.get("message", "Submitted L0 compaction"),
            metadata=result,
        )

    def export_scratch(self, output_dir: str | Path) -> dict[str, Any]:
        """Export all manifests as JSON and YAML to a scratch directory.

        Scratch files are human-readable explanations of the current LSM state
        and are saved alongside the table data for agent-driven exploration.
        Delegates to export_manifests().
        """
        return self.export_manifests(output_dir)

    def reset(self) -> None:
        """Delete table directory so a fresh run can start from scratch."""
        self._close_db()
        if self.paths.table_path.exists():
            shutil.rmtree(self.paths.table_path)
            logger.info("Deleted table path: %s", self.paths.table_path)

    def open_db(self) -> dict[str, Any]:
        """Step 1: open DB and report baseline metadata."""
        self._open_db()
        try:
            row_count = len(list(self.db.scan(b"row:")))
            return {
                "step": 1,
                "action": "open_db",
                "table_path": str(self.paths.table_path),
                "row_count": row_count,
                "next_id": self._next_id,
                "metrics": self._metrics(),
            }
        finally:
            self._close_db()

    def compact(self) -> dict[str, Any]:
        """Step 4: trigger compaction from L0 to lower levels."""
        self._open_db()
        try:
            admin = self._admin()

            manifests = sorted(json.loads(admin.list_manifests()), key=lambda item: item["id"])
            if not manifests:
                return {
                    "step": 4,
                    "action": "compact",
                    "compaction_submitted": False,
                    "message": "No manifests available for compaction",
                    "metrics": self._metrics(),
                }

            latest_manifest_id = manifests[-1]["id"]
            manifest_payload = json.loads(admin.read_manifest(latest_manifest_id))

            if isinstance(manifest_payload, list) and len(manifest_payload) >= 2:
                core = manifest_payload[1].get("core", {})
            else:
                core = manifest_payload.get("core", {})

            l0_entries = core.get("l0", [])
            l0_sst_ulids = []
            for entry in l0_entries:
                sst_id = entry.get("id")
                if isinstance(sst_id, dict) and "Compacted" in sst_id:
                    l0_sst_ulids.append(sst_id["Compacted"])

            if not l0_sst_ulids:
                return {
                    "step": 4,
                    "action": "compact",
                    "compaction_submitted": False,
                    "message": "No L0 SST sources found for compaction",
                    "latest_manifest_id": latest_manifest_id,
                    "metrics": self._metrics(),
                }

            sources = [{"Sst": ulid} for ulid in l0_sst_ulids]
            spec = slatedb.CompactionSpec(sources, 0)
            request = json.loads(admin.submit_compaction(spec))

            return {
                "step": 4,
                "action": "compact",
                "compaction_submitted": True,
                "latest_manifest_id": latest_manifest_id,
                "source_count": len(sources),
                "compaction_request": request,
                "metrics": self._metrics(),
            }
        finally:
            self._close_db()

    def create_checkpoint(self, name: str = "checkpoint_1") -> dict[str, Any]:
        """Step 5: create and store a named checkpoint."""
        self._open_db()
        try:
            checkpoint = self.db.create_checkpoint()
            checkpoint_id = checkpoint["id"]
            manifest_id = checkpoint["manifest_id"]

            named = {
                "name": name,
                "checkpoint_id": checkpoint_id,
                "manifest_id": manifest_id,
            }
            self.db.put(
                f"checkpoint:{name}".encode("utf-8"),
                json.dumps(named).encode("utf-8"),
            )

            return {
                "step": 5,
                "action": "create_checkpoint",
                "checkpoint": named,
            }
        finally:
            self._close_db()

    def create_clone(self, clone_name: str = "users_clone", checkpoint_id: str | None = None) -> dict[str, Any]:
        """Step 6: create a zero-copy clone from this table.

        If checkpoint_id is not supplied, a new checkpoint is created first.
        """
        if checkpoint_id is None:
            created = self.create_checkpoint(name="clone_source")
            checkpoint_id = str(created["checkpoint"]["checkpoint_id"])

        clone_admin = self._admin(table_name=clone_name)
        clone_admin.create_clone(self.paths.table_name, parent_checkpoint=checkpoint_id)

        clone_path = self.paths.base_path / clone_name
        copied_files = [
            str(path.relative_to(clone_path))
            for path in sorted(clone_path.rglob("*"))
            if path.is_file()
        ]

        return {
            "step": 6,
            "action": "create_clone",
            "source": str(self.paths.table_path),
            "destination": str(clone_path),
            "checkpoint_id": checkpoint_id,
            "files": copied_files,
        }

    def export_manifests(self, output_dir: str | Path) -> dict[str, Any]:
        """Export all manifests as JSON and YAML for inspection."""
        output = Path(output_dir)
        manifest_dir = output / "manifests"

        if manifest_dir.exists():
            shutil.rmtree(manifest_dir)
        manifest_dir.mkdir(parents=True, exist_ok=True)

        admin = self._admin()
        entries = json.loads(admin.list_manifests())

        index: list[dict[str, Any]] = []
        for entry in sorted(entries, key=lambda item: item["id"]):
            manifest_id = entry["id"]
            location = entry["location"]
            payload_json = admin.read_manifest(manifest_id)

            json_path = manifest_dir / f"{location}.json"
            yaml_path = manifest_dir / f"{location}.yaml"

            json_path.write_text(f"{payload_json}\n", encoding="utf-8")
            yaml_path.write_text(json_to_yaml(payload_json), encoding="utf-8")

            index.append(
                {
                    "id": manifest_id,
                    "location": location,
                    "last_modified": entry["last_modified"],
                    "size_bytes": entry["size"],
                    "json": str(json_path.relative_to(output)),
                    "yaml": str(yaml_path.relative_to(output)),
                }
            )

        save_yaml({"manifests": index}, output / "slatedb_manifests_index.yaml")

        return {
            "output_dir": str(output),
            "manifest_count": len(index),
            "index_file": str(output / "slatedb_manifests_index.yaml"),
        }


def _build_parser() -> argparse.ArgumentParser:
    """Build command-line parser for running one step at a time."""
    parser = argparse.ArgumentParser(description="Run SlateDB demo steps individually.")
    parser.add_argument(
        "step",
        choices=[
            "reset",
            "open",
            "wal",
            "l0",
            "compact",
            "checkpoint",
            "clone",
            "manifests",
        ],
        help="Step to execute.",
    )
    parser.add_argument("--base-path", default="demo_output/slatedb", help="Base path")
    parser.add_argument("--table-name", default="users", help="Source table name")
    parser.add_argument("--checkpoint-name", default="checkpoint_1", help="Checkpoint name")
    parser.add_argument("--clone-name", default="users_clone", help="Clone table name")
    parser.add_argument(
        "--inspect-dir",
        default="demo_output/slatedb/scratch",
        help="Directory for manifest JSON/YAML exports",
    )
    return parser


def main() -> None:
    """CLI entrypoint for step-by-step SlateDB workflow."""
    args = _build_parser().parse_args()
    workflow = SlateDBFormat(base_path=args.base_path, table_name=args.table_name)

    if args.step == "reset":
        workflow.reset()
        print(json.dumps({"action": "reset", "table_path": str(workflow.paths.table_path)}, indent=2))
        return

    if args.step == "open":
        print(json.dumps(workflow.open_db(), indent=2, default=str))
        return

    if args.step == "wal":
        print(json.dumps(workflow.flush_wal_only().model_dump(mode="json"), indent=2, default=str))
        return

    if args.step == "l0":
        print(json.dumps(workflow.flush_memtable_to_l0().model_dump(mode="json"), indent=2, default=str))
        return

    if args.step == "compact":
        print(json.dumps(workflow.compact(), indent=2, default=str))
        return

    if args.step == "checkpoint":
        print(
            json.dumps(
                workflow.create_checkpoint(name=args.checkpoint_name),
                indent=2,
                default=str,
            )
        )
        return

    if args.step == "clone":
        print(json.dumps(workflow.create_clone(clone_name=args.clone_name), indent=2, default=str))
        return

    if args.step == "manifests":
        print(json.dumps(workflow.export_manifests(args.inspect_dir), indent=2, default=str))
        return


if __name__ == "__main__":
    main()
