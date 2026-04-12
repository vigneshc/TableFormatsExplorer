"""YAML helper functions for pretty printing data structures."""

import json
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel


def to_yaml_string(data: Any) -> str:
    """Convert data to a YAML string.

    Args:
        data: Data to convert (dict, list, Pydantic model, etc.)

    Returns:
        YAML string representation of the data
    """
    # Convert Pydantic models to dict
    if isinstance(data, BaseModel):
        data = data.model_dump()

    # Convert to YAML
    return yaml.dump(
        data,
        default_flow_style=False,
        sort_keys=False,
        allow_unicode=True,
        indent=2,
    )


def save_yaml(data: Any, file_path: str | Path) -> None:
    """Save data to a YAML file.

    Args:
        data: Data to save
        file_path: Path to save the YAML file
    """
    file_path = Path(file_path)
    yaml_str = to_yaml_string(data)
    file_path.write_text(yaml_str, encoding="utf-8")


def load_yaml(file_path: str | Path) -> Any:
    """Load data from a YAML file.

    Args:
        file_path: Path to the YAML file

    Returns:
        Loaded data
    """
    file_path = Path(file_path)
    return yaml.safe_load(file_path.read_text(encoding="utf-8"))


def json_to_yaml(json_str: str) -> str:
    """Convert JSON string to YAML string.

    Args:
        json_str: JSON string to convert

    Returns:
        YAML string representation
    """
    data = json.loads(json_str)
    return to_yaml_string(data)


def file_to_yaml(file_path: str | Path) -> str:
    """Read a file and convert its content to YAML string.

    Supports JSON, YAML, Avro, and Parquet files.

    Args:
        file_path: Path to the file

    Returns:
        YAML string representation
    """
    file_path = Path(file_path)

    # Handle Parquet files (including checkpoint files)
    if file_path.suffix.lower() in [".parquet", ".checkpoint"]:
        try:
            import pyarrow.parquet as pq

            table = pq.read_table(str(file_path))
            data = table.to_pydict()
            return to_yaml_string(data)
        except Exception as e:
            return f"# Could not read Parquet file: {e}"

    # Handle Avro files
    if file_path.suffix.lower() == ".avro":
        try:
            import pyarrow.parquet as pq

            # Try to read as Parquet first (some manifests are parquet)
            try:
                table = pq.read_table(str(file_path))
                data = table.to_pydict()
                return to_yaml_string(data)
            except Exception:
                # Try reading as Avro
                try:
                    import fastavro

                    with open(file_path, "rb") as f:
                        reader = fastavro.reader(f)
                        records = list(reader)
                        if records:
                            return to_yaml_string(
                                {"records": records, "schema": reader.writer_schema}
                            )
                        return to_yaml_string({"message": "Empty Avro file"})
                except ImportError:
                    return f"# Avro file (fastavro not installed): {file_path.name}\n# Install with: pip install fastavro"
        except Exception as e:
            return f"# Could not read Avro file: {e}"

    # Try reading as text for JSON/YAML files
    try:
        content = file_path.read_text(encoding="utf-8")
    except UnicodeDecodeError:
        return f"# Binary file (cannot read as text): {file_path.name}"

    # Try to parse as JSON first
    try:
        data = json.loads(content)
        return to_yaml_string(data)
    except json.JSONDecodeError:
        pass

    # Try to parse as YAML
    try:
        data = yaml.safe_load(content)
        return to_yaml_string(data)
    except yaml.YAMLError:
        pass

    # Return as-is if neither JSON nor YAML
    return content


def format_metadata_files(directory: str | Path, pattern: str = "*.json") -> dict[str, str]:
    """Format all metadata files in a directory as YAML.

    Args:
        directory: Directory to search for files
        pattern: Glob pattern for files to format

    Returns:
        Dictionary mapping file paths to YAML strings
    """
    directory = Path(directory)
    results = {}

    for file_path in directory.glob(pattern):
        if file_path.is_file():
            yaml_str = file_to_yaml(file_path)
            results[str(file_path.relative_to(directory))] = yaml_str

    return results
