# TableFormatsDemo — Agent Guidelines

This repository helps developers understand Delta Lake, Apache Iceberg, and SlateDB by running live code and inspecting the on-disk artifacts each format produces.

## Purpose

Agents use this repo to answer questions like:
- "What does an Iceberg manifest look like after a delete?"
- "Show me how SlateDB data moves from WAL to L0 to compacted runs."
- "How does Delta Lake versioning compare to Iceberg snapshots?"

## Workflow

1. **Write and run code** that uses the wrappers in `table_formats_demo/`. Never hand-craft manifest JSON/YAML.
2. **Share the code** you ran — include brief documentation comments explaining what each step does.
3. **Save outputs** to `demo_output/<format>/` (tables) and `demo_output/<format>/scratch/` (explanation YAML files).
4. **Explain what changed** by referencing the actual generated files: file names, snapshot/manifest IDs, sizes.

## Output conventions

| What | Where |
|------|-------|
| Table data + metadata | `demo_output/<format>/<table_name>/` |
| YAML explanation files | `demo_output/<format>/scratch/` |
| Scratch index file | `demo_output/<format>/scratch/<format>_scratch_index.yaml` |

`demo_output/` is git-ignored. All outputs are ephemeral and recreated on demand.

## Generating explanation files

Use the built-in `export_scratch()` method on each wrapper:

```python
# Delta — saves each _delta_log entry as YAML
delta.export_scratch("demo_output/delta/scratch")

# Iceberg — saves each metadata .json and .avro file as YAML
iceberg.export_scratch("demo_output/iceberg/scratch")

# SlateDB — saves each manifest version as YAML
db.export_scratch("demo_output/slatedb/scratch")
```

These methods call the format's admin/metadata APIs internally — they do not generate YAML from scratch.

## Wrapper APIs

See `README.md` for the full API cheat-sheet. Key points:

- **`DeltaFormat`** (`table_formats_demo/delta/delta_format.py`) — inherits `TableFormat`; `perform_maintenance()` runs checkpoint + vacuum + compact.
- **`IcebergFormat`** (`table_formats_demo/iceberg/iceberg_format.py`) — inherits `TableFormat`; uses a local SQLite catalog; `create_branch()` creates a snapshot ref; `merge_branch()` fast-forwards (unsupported in PyIceberg 0.11 — it will return a failure result).
- **`SlateDBFormat`** (`table_formats_demo/slatedb/slatedb_format.py`) — does **not** inherit `TableFormat` (LSM semantics differ); exposes both the common CRUD surface and the step-by-step LSM methods below.

### How to answer deeper format questions

When users ask follow-up questions beyond demo output, include both spec and source pointers so they can keep exploring independently.

Preferred workflow:

1. Start from generated artifacts in `demo_output/` and identify the exact concept (snapshot, manifest list, manifest entry, DV blob, WAL flush, compaction run, etc.).
2. Link to the canonical format spec section.
3. Link to upstream source code where that concept is implemented.
4. If relevant, link to this repo's wrapper method that produced the artifact.

High-value references to include:

- Iceberg table spec: https://iceberg.apache.org/spec/
- Iceberg spec source: https://github.com/apache/iceberg/blob/main/format/spec.md
- Iceberg API package: https://github.com/apache/iceberg/tree/main/api/src/main/java/org/apache/iceberg
- Iceberg core package: https://github.com/apache/iceberg/tree/main/core/src/main/java/org/apache/iceberg
- Delta transaction log protocol: https://github.com/delta-io/delta/blob/master/PROTOCOL.md
- SlateDB repository: https://github.com/slatedb/slatedb

Repository-local pointers for context:

- Iceberg Java demo CLI code: `iceberg-java/src/main/java/dev/tableformats/`
- Wrapper implementations: `table_formats_demo/delta/`, `table_formats_demo/iceberg/`, `table_formats_demo/slatedb/`

### SlateDB LSM step-by-step methods

| Method | What it does |
|--------|-------------|
| `flush_wal_only()` | Flush WAL buffer to WAL SST; memtable unchanged |
| `flush_memtable_to_l0()` | Freeze memtable → new L0 SST; manifest updated |
| `compact_l0_to_lower_levels()` | Submit compaction job; L0 SSTs → compacted runs |
| `create_clone(clone_name)` | Zero-copy checkpoint-based clone |
| `export_scratch(output_dir)` | Write all manifest versions as JSON + YAML |
| `export_manifests(output_dir)` | Same as above (lower-level alias) |

## Build and test

```bash
uv sync --dev          # install dependencies
uv run pytest          # run test suite
uv run python demos/delta_demo.py    # run individual demos
uv run python demos/iceberg_demo.py
uv run python demos/slatedb_demo.py
```

## Code conventions

- All wrappers live under `table_formats_demo/<format>/`.
- Common models (`TableRow`, `TableData`, `OperationResult`, `BranchMetadata`, …) live in `table_formats_demo/base/models.py`.
- YAML helpers (`to_yaml_string`, `json_to_yaml`, `file_to_yaml`, `save_yaml`) live in `table_formats_demo/utils/yaml_helpers.py`.
- The project uses `uv` for environment and dependency management; use `uv run` rather than bare `python`.
- Code written by agents should include brief inline comments explaining _why_ each step exists, not just what it does.

## What agents must NOT do

- Do not generate manifest JSON/YAML by hand — always use the wrapper's API or admin API to produce it.
- Do not modify files under `table_formats_demo/` unless the user explicitly asks for a code change.
- Do not commit or push generated `demo_output/` files.
