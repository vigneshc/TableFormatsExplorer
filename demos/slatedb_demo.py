#!/usr/bin/env python3
"""Demo script for SlateDB LSM tree operations.

This script demonstrates the 3-phase LSM tree workflow:
1. WAL Phase: Write-Ahead Log buffer
2. L0 Phase: Level 0 (memtable flush to first LSM level)
3. Compaction Phase: Moving L0 SSTs to lower levels
"""

import logging
import json
import shutil
import sys
from pathlib import Path

# Add parent directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent))

from table_formats_demo.base.models import TableData, TableRow
from table_formats_demo.slatedb.slatedb_format import SlateDBFormat
from table_formats_demo.utils.yaml_helpers import json_to_yaml, save_yaml


def print_section(title: str) -> None:
    """Print a formatted section header."""
    print(f"\n{'='*80}")
    print(f"  {title}")
    print(f"{'='*80}\n")


def show_metrics(slatedb_fmt: SlateDBFormat) -> None:
    """Show current database metrics."""
    slatedb_fmt._open_db()
    metrics = slatedb_fmt.db.metrics()
    slatedb_fmt._close_db()
    
    print("📊 Current Database Metrics:")
    print(f"  WAL buffer flushes: {metrics['db/wal_buffer_flushes']}")
    print(f"  Immutable memtable flushes: {metrics['db/immutable_memtable_flushes']}")
    print(f"  L0 SST count: {metrics['db/l0_sst_count']}")
    print(f"  WAL buffer size: {metrics['db/wal_buffer_estimated_bytes']} bytes")
    print(f"  Bytes compacted: {metrics['compactor/bytes_compacted']}")
    print()


def write_scratch_examples(slatedb_fmt: SlateDBFormat, scratch_dir: Path) -> None:
    """Write SlateDB manifest and WAL examples under scratch/.

    The manifest YAML is always produced by converting the JSON payload
    returned from SlateDB admin APIs. No hand-written YAML is used.
    """
    scratch_dir.mkdir(parents=True, exist_ok=True)

    manifests_dir = scratch_dir / "manifests"
    if manifests_dir.exists():
        shutil.rmtree(manifests_dir)
    manifests_dir.mkdir(parents=True, exist_ok=True)

    admin = slatedb_fmt._admin()
    manifest_json = admin.read_manifest()
    manifest_entries = json.loads(admin.list_manifests())

    manifest_index = []
    for manifest_entry in sorted(manifest_entries, key=lambda item: item["id"]):
        manifest_id = manifest_entry["id"]
        manifest_location = manifest_entry["location"]
        manifest_payload_json = admin.read_manifest(manifest_id)

        manifest_json_file = manifests_dir / f"{manifest_location}.json"
        manifest_yaml_file = manifests_dir / f"{manifest_location}.yaml"

        manifest_json_file.write_text(f"{manifest_payload_json}\n", encoding="utf-8")
        manifest_yaml_file.write_text(
            json_to_yaml(manifest_payload_json),
            encoding="utf-8",
        )

        manifest_index.append(
            {
                "id": manifest_id,
                "location": manifest_location,
                "last_modified": manifest_entry["last_modified"],
                "size_bytes": manifest_entry["size"],
                "json": str(manifest_json_file.relative_to(scratch_dir)),
                "yaml": str(manifest_yaml_file.relative_to(scratch_dir)),
            }
        )

    manifest_json_path = scratch_dir / "slatedb_manifest.json"
    manifest_yaml_path = scratch_dir / "slatedb_manifest.yaml"

    manifest_json_path.write_text(f"{manifest_json}\n", encoding="utf-8")
    manifest_yaml_path.write_text(json_to_yaml(manifest_json), encoding="utf-8")
    save_yaml({"manifests": manifest_index}, scratch_dir / "slatedb_manifests_index.yaml")

    wal_dir = slatedb_fmt.table_path / "wal"
    wal_files = []
    if wal_dir.exists():
        for wal_file in sorted(wal_dir.glob("*.sst")):
            wal_files.append(
                {
                    "file": str(wal_file.relative_to(slatedb_fmt.table_path)),
                    "size_bytes": wal_file.stat().st_size,
                }
            )

    save_yaml(
        {
            "table_path": str(slatedb_fmt.table_path),
            "wal_file_count": len(wal_files),
            "wal_files": wal_files,
        },
        scratch_dir / "slatedb_wal_files.yaml",
    )


def main() -> None:
    """Run the SlateDB 3-phase demo."""
    # Setup logging
    logging.basicConfig(
        level=logging.WARNING,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    # Create demo data directory
    demo_dir = Path("demo_output/slatedb")
    demo_dir.mkdir(parents=True, exist_ok=True)
    scratch_dir = demo_dir / "scratch"

    print_section("SlateDB LSM Tree 3-Phase Demo")
    print("This demo shows the lifecycle of data through SlateDB's LSM tree:")
    print("  1. WAL:   Write-Ahead Log (durability)")
    print("  2. L0:    Level 0 (memtable flushed to SST)")
    print("  3. Compacted: Lower levels (compacted L0)")
    print()

    # Start from a clean table directory for reproducible examples
    table_dir = demo_dir / "users"
    if table_dir.exists():
        shutil.rmtree(table_dir)

    # Initialize SlateDB
    slatedb = SlateDBFormat(base_path=demo_dir, table_name="users")

    # ===== PHASE 1: WAL =====
    print_section("PHASE 1: Write-Ahead Log (WAL)")
    print("Goal: Create initial data in memtable with WAL durability")
    print("Action: Create table with 5 rows")
    print()

    initial_data = TableData(
        rows=[
            TableRow(id=1, name="Alice", value=100.0),
            TableRow(id=2, name="Bob", value=200.0),
            TableRow(id=3, name="Charlie", value=300.0),
            TableRow(id=4, name="David", value=400.0),
            TableRow(id=5, name="Eve", value=500.0),
        ]
    )

    result = slatedb.create_table(initial_data=initial_data)
    print(f"✓ {result.message}")
    print(f"  Created {result.metadata.get('num_rows', 0)} rows")
    print()

    # Append enough data to make WAL files meaningful for the example
    wal_rows = [
        TableRow(id=i, name=f"WAL_User_{i}", value=float(i * 10))
        for i in range(6, 46)
    ]
    wal_data = TableData(rows=wal_rows)
    result = slatedb.append_data(wal_data)
    print(f"✓ {result.message}")
    print(f"  Added {result.metadata.get('num_rows', 0)} extra rows for WAL generation")
    print()

    # Flush WAL only - doesn't trigger L0
    print("Action: Flush WAL buffer (keeps data in memtable)")
    result = slatedb.flush_wal_only()
    print(f"✓ {result.message}")
    print()
    
    show_metrics(slatedb)
    print("Note: Data is in WAL and memtable, but NOT in L0 yet.")
    print("      L0 SST count is still 0.\n")

    # ===== PHASE 2: L0 =====
    print_section("PHASE 2: Level 0 (L0) - Memtable Flush")
    print("Goal: Trigger memtable freeze and flush to L0 SSTs")
    print("Action: Append ~80 rows to cross L0 flush threshold")
    print()

    # Create enough rows to trigger L0 flush
    # Generate rows with IDs 46-125 (80 rows)
    append_rows = [
        TableRow(id=i, name=f"User_{i}", value=float(i * 100))
        for i in range(46, 126)
    ]
    
    append_data = TableData(rows=append_rows)
    result = slatedb.append_data(append_data)
    print(f"✓ {result.message}")
    print(f"  Appended {result.metadata.get('num_rows', 0)} rows (total: ~125)")
    print()

    # Flush memtable to L0
    print("Action: Flush memtable to L0 SSTs")
    result = slatedb.flush_memtable_to_l0()
    print(f"✓ {result.message}")
    print()

    show_metrics(slatedb)
    print("✓ SUCCESS: L0 SST count should now be 1 or more!")
    print("    Data has moved from memtable to L0 SST.")
    print("    This is now durable and visible in the LSM tree.\n")

    # ===== PHASE 3: COMPACTION =====
    print_section("PHASE 3: Compaction - L0 to Lower Levels")
    print("Goal: Compact L0 SSTs to lower levels for query performance")
    print("Action: Run compaction to move L0 SSTs to sorted runs")
    print()

    result = slatedb.compact_l0_to_lower_levels()
    print(f"✓ {result.message}")
    print()

    show_metrics(slatedb)
    print("✓ Compaction complete!")
    print("    L0 SSTs have been moved to compacted runs.")
    print("    Each compacted run is sorted and optimized for queries.\n")

    # ===== SUMMARY =====
    print_section("LSM Tree Workflow Summary")
    print("""
The complete lifecycle:

1. put(key, value)
   └─> Data in memtable (fast, in-memory)

2. flush() → WAL SSTs
   └─> WAL files on disk (durable but unsorted)

3. flush_with_options("MemTable") → L0 SSTs
   └─> Memtable frozen, written as L0 SST (durable, first sorted level)
   └─> Visible in manifest

4. admin.run_gc_once() → Compacted Runs
   └─> L0 SSTs compacted to lower levels
   └─> Fewer files to search, better read performance

Files created:
  - manifest/ - Contains manifest versions tracking LSM state
  - wal/      - WAL SST files
  - compactions/ - Compactor bookkeeping
    """)

    # Persist scratch examples after all phases complete
    write_scratch_examples(slatedb, scratch_dir)

    print("Generated SlateDB scratch files:")
    print(f"  - {scratch_dir / 'slatedb_manifest.json'}")
    print(f"  - {scratch_dir / 'slatedb_manifest.yaml'}")
    print(f"  - {scratch_dir / 'slatedb_manifests_index.yaml'}")
    print(f"  - {scratch_dir / 'manifests'}/*.yaml")
    print(f"  - {scratch_dir / 'slatedb_wal_files.yaml'}")
    print()

    print("=" * 80)
    print("Demo output available at:", demo_dir.absolute())
    print("=" * 80)


if __name__ == "__main__":
    main()
