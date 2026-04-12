"""Tests for base data models."""

from datetime import datetime

from table_formats_demo.base.models import (
    BranchMetadata,
    CloneMetadata,
    OperationResult,
    OperationType,
    TableData,
    TableMetadata,
    TableRow,
)


def test_table_row_creation() -> None:
    """Test creating a TableRow."""
    row = TableRow(id=1, name="test", value=42.5)
    assert row.id == 1
    assert row.name == "test"
    assert row.value == 42.5
    assert isinstance(row.timestamp, datetime)


def test_table_data_to_records() -> None:
    """Test converting TableData to records."""
    rows = [
        TableRow(id=1, name="test1", value=10.0),
        TableRow(id=2, name="test2", value=20.0),
    ]
    table_data = TableData(rows=rows)
    records = table_data.to_records()

    assert len(records) == 2
    assert records[0]["id"] == 1
    assert records[1]["name"] == "test2"


def test_operation_result() -> None:
    """Test creating an OperationResult."""
    result = OperationResult(
        operation=OperationType.CREATE,
        success=True,
        message="Table created successfully",
        metadata={"version": 1},
    )

    assert result.operation == OperationType.CREATE
    assert result.success is True
    assert result.message == "Table created successfully"
    assert result.metadata["version"] == 1


def test_table_metadata() -> None:
    """Test creating TableMetadata."""
    metadata = TableMetadata(
        name="test_table",
        location="/path/to/table",
        format="delta",
        version=1,
        properties={"owner": "test_user"},
    )

    assert metadata.name == "test_table"
    assert metadata.location == "/path/to/table"
    assert metadata.format == "delta"
    assert metadata.version == 1


def test_clone_metadata() -> None:
    """Test creating CloneMetadata."""
    clone_meta = CloneMetadata(
        source="/source/table", destination="/dest/table", files_copied=["file1", "file2"]
    )

    assert clone_meta.source == "/source/table"
    assert clone_meta.destination == "/dest/table"
    assert len(clone_meta.files_copied) == 2
    assert clone_meta.success is True


def test_branch_metadata() -> None:
    """Test creating BranchMetadata."""
    branch = BranchMetadata(
        name="feature_branch", source="main", commit_id="abc123", properties={"author": "dev"}
    )

    assert branch.name == "feature_branch"
    assert branch.source == "main"
    assert branch.commit_id == "abc123"
    assert branch.properties["author"] == "dev"
