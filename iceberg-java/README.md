# iceberg-java

Java starter for Apache Iceberg workflows in this repository.

## Why this exists

The Python wrapper is excellent for fast demos, but some newer Iceberg capabilities (for example V3 deletion vectors and row-level lineage) are better targeted from Java-first APIs.

This folder now exposes a lightweight Java CLI for Iceberg workflows that the agent can compose from small commands.

Supported commands:

- create table
- append rows
- delete rows with V3 deletion vectors
- inspect table state and live rows
- export YAML scratch files from Java

`merge_branch` and other advanced flows are still not implemented in the CLI.

## Build system

This module uses Maven with a single `pom.xml`.

## Run

From the repository root:

```bash
rm -rf demo_output/*
./iceberg-java/run-cli.sh help
```

Example V3 flow:

```bash
./iceberg-java/run-cli.sh create --table users_v3_cli --rows 5 --format-version 3 --replace true
./iceberg-java/run-cli.sh append --table users_v3_cli --rows 6
./iceberg-java/run-cli.sh delete-dv --table users_v3_cli --ids 2,7,11
./iceberg-java/run-cli.sh inspect --table users_v3_cli --limit 20
./iceberg-java/run-cli.sh export-scratch-java --table users_v3_cli --output-dir demo_output/iceberg/scratch
```

This creates `demo_output/iceberg/default/<table>/`, writes one or more Parquet data files, adds Puffin deletion vector files for V3 deletes, and exports YAML scratch files without relying on Python.

## Next step

After this baseline parity is validated, the next iteration can target Iceberg V3 tables and advanced row-level metadata features.
