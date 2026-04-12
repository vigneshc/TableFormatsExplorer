---
name: explore-table-format
description: "Explore Delta Lake, Iceberg, or SlateDB format internals. Use when: asked to demonstrate a table format operation, show how metadata/manifests change after an operation, compare formats, walk through LSM tree phases, explain snapshot/manifest structure, create tables and export YAML explanation files to demo_output/<format>/scratch/."
---

# Explore Table Format

## When to use

- "Show me what happens to [format] metadata when I [operation]"
- "Walk me through the SlateDB LSM phases"
- "Compare how Delta and Iceberg handle deletes"
- "Create an Iceberg table and explain the files it creates"
- Any request to demonstrate, inspect, or explain a table format

## Procedure

### 1. Identify the format and operation
Determine which format(s) and which operation(s) the user wants to explore.

### 2. Write runnable code using the wrappers
Always use the wrappers. Never hand-craft YAML/JSON.

```python
# Choose the right wrapper:
from table_formats_demo.delta.delta_format import DeltaFormat
from table_formats_demo.iceberg.iceberg_format import IcebergFormat
from table_formats_demo.slatedb.slatedb_format import SlateDBFormat
from table_formats_demo.base.models import TableData, TableRow
```

Use `demo_output/<format>` as `base_path` and a descriptive `table_name`.

### 3. Run the operation and export scratch files

After completing the operations, always call `export_scratch()` so the user has YAML files to inspect:

```python
# Delta
result = delta.export_scratch("demo_output/delta/scratch")
# → writes demo_output/delta/scratch/<log_entry>.json.yaml for each transaction log entry
# → writes demo_output/delta/scratch/delta_scratch_index.yaml

# Iceberg
result = iceberg.export_scratch("demo_output/iceberg/scratch")
# → writes demo_output/iceberg/scratch/<metadata_file>.yaml for each .json and .avro file
# → writes demo_output/iceberg/scratch/iceberg_scratch_index.yaml

# SlateDB
result = db.export_scratch("demo_output/slatedb/scratch")
# → writes demo_output/slatedb/scratch/manifests/<id>.yaml for each manifest version
# → writes demo_output/slatedb/scratch/slatedb_manifests_index.yaml
```

### 4. Explain what changed

After running, explain:
- **Which files were created or modified** (use the actual file names from scratch/)
- **What the key fields mean** — e.g. snapshot_id, manifest_list, l0 entries, compacted runs
- **Why** the format made those changes — connect the operation to the on-disk effect

Always share the code you ran, with brief comments on each step.

## Code template

```python
from pathlib import Path
from table_formats_demo.<format>.<format>_format import <Format>Format
from table_formats_demo.base.models import TableData, TableRow

# Create output directories
base = Path("demo_output/<format>")
base.mkdir(parents=True, exist_ok=True)

# Initialise wrapper
fmt = <Format>Format(base_path=base, table_name="users")

# Seed with sample rows
seed = TableData(rows=[
    TableRow(id=1, name="Alice", value=100.0),
    TableRow(id=2, name="Bob", value=200.0),
    TableRow(id=3, name="Charlie", value=300.0),
])

# --- operations ---
result = fmt.create_table(initial_data=seed)
print(result)

# Export YAML explanation files
fmt.export_scratch("demo_output/<format>/scratch")
```

## Format-specific notes

### Delta Lake
- Versioning unit: transaction log entry in `_delta_log/`
- `perform_maintenance()` → checkpoint (Parquet) + vacuum (removes old files) + compact (merges small Parquet files)
- Branching not supported; use `clone_table()` instead
- `export_scratch()` saves each `_delta_log/*.json` and `*.checkpoint.parquet` as `.yaml`

### Apache Iceberg
- Versioning unit: Snapshot → MetadataLog entry
- Each append/delete/overwrite creates: new metadata JSON, manifest list (`.avro`), and manifest (`.avro`)
- `create_branch("name")` writes a named ref into the current metadata file pointing to the current snapshot
- `merge_branch()` requires `fast_forward_branch` which is not available in PyIceberg 0.11 — it returns a failure result
- `perform_maintenance()` compacts via full-table overwrite (PyIceberg 0.11 lacks `rewrite_data_files`)
- `export_scratch()` saves each `.json` and `.avro` file in the metadata directory as `.yaml`

### SlateDB (LSM tree)
- Versioning unit: Manifest (one per state transition)
- Demonstrate phases in order: `flush_wal_only()` → `flush_memtable_to_l0()` → `compact_l0_to_lower_levels()`
- `create_clone(clone_name="…")` creates a zero-copy checkpoint-based clone
- `export_scratch()` calls `SlateDBAdmin.list_manifests()` and `SlateDBAdmin.read_manifest()` — FlatBuffer manifests are decoded by the admin API before being written as YAML

## What NOT to do

- Do not generate manifest YAML by hand — always go through the API
- Do not invent snapshot IDs, manifest file names, or UUIDs — read them from the actual output
- Do not modify `table_formats_demo/` source files unless the user asks for a code change