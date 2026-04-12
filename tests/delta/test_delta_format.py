"""Tests for Delta Lake format implementation."""

import tempfile
from pathlib import Path

import pytest

from table_formats_demo.base.models import TableData, TableRow
from table_formats_demo.delta.delta_format import DeltaFormat


@pytest.fixture
def temp_dir() -> Path:
    """Create a temporary directory for tests."""
    with tempfile.TemporaryDirectory() as tmpdir:
        yield Path(tmpdir)


@pytest.fixture
def delta_format(temp_dir: Path) -> DeltaFormat:
    """Create a DeltaFormat instance for testing."""
    return DeltaFormat(base_path=temp_dir, table_name="test_table")


@pytest.fixture
def sample_data() -> TableData:
    """Create sample data for testing."""
    rows = [
        TableRow(id=1, name="Alice", value=100.0),
        TableRow(id=2, name="Bob", value=200.0),
        TableRow(id=3, name="Charlie", value=300.0),
    ]
    return TableData(rows=rows)


def test_create_table_empty(delta_format: DeltaFormat) -> None:
    """Test creating an empty Delta Lake table."""
    result = delta_format.create_table()

    assert result.success is True
    assert result.operation.value == "create"
    assert delta_format.table_path.exists()
    assert (delta_format.table_path / "_delta_log").exists()


def test_create_table_with_data(delta_format: DeltaFormat, sample_data: TableData) -> None:
    """Test creating a Delta Lake table with initial data."""
    result = delta_format.create_table(initial_data=sample_data)

    assert result.success is True
    assert result.metadata["num_rows"] == 3
    assert delta_format.table_path.exists()


def test_append_data(delta_format: DeltaFormat, sample_data: TableData) -> None:
    """Test appending data to Delta Lake table."""
    # Create table first
    delta_format.create_table(initial_data=sample_data)

    # Append more data
    new_data = TableData(
        rows=[
            TableRow(id=4, name="David", value=400.0),
            TableRow(id=5, name="Eve", value=500.0),
        ]
    )
    result = delta_format.append_data(new_data)

    assert result.success is True
    assert result.metadata["num_rows"] == 2
    assert result.metadata["version"] == 1


def test_update_data(delta_format: DeltaFormat, sample_data: TableData) -> None:
    """Test updating data in Delta Lake table."""
    # Create table first
    delta_format.create_table(initial_data=sample_data)

    # Update data
    update_data = TableData(rows=[TableRow(id=1, name="Alice Updated", value=150.0)])
    result = delta_format.update_data(update_data)

    assert result.success is True
    assert result.metadata["version"] == 1


def test_perform_maintenance(delta_format: DeltaFormat, sample_data: TableData) -> None:
    """Test performing maintenance operations."""
    # Create table with data
    delta_format.create_table(initial_data=sample_data)

    # Perform maintenance
    result = delta_format.perform_maintenance()

    assert result.success is True
    assert result.operation.value == "checkpoint"


def test_clone_table(delta_format: DeltaFormat, sample_data: TableData, temp_dir: Path) -> None:
    """Test cloning a Delta Lake table."""
    # Create table with data
    delta_format.create_table(initial_data=sample_data)

    # Clone table
    clone_dest = temp_dir / "cloned_table"
    clone_meta = delta_format.clone_table(clone_dest)

    assert clone_meta.success is True
    assert clone_dest.exists()
    assert len(clone_meta.files_copied) > 0
    assert (clone_dest / "_delta_log").exists()


def test_delete_data(delta_format: DeltaFormat, sample_data: TableData) -> None:
    """Test deleting data from Delta Lake table."""
    # Create table with data
    delta_format.create_table(initial_data=sample_data)

    # Delete data
    result = delta_format.delete_data("id = 3")

    assert result.success is True
    assert result.operation.value == "delete"


def test_create_branch(delta_format: DeltaFormat) -> None:
    """Test that creating a branch raises NotImplementedError."""
    # Create table with data
    sample_data = TableData(
        rows=[
            TableRow(id=1, name="Alice", value=100.0),
            TableRow(id=2, name="Bob", value=200.0),
            TableRow(id=3, name="Charlie", value=300.0),
        ]
    )
    delta_format.create_table(initial_data=sample_data)

    # Try to create branch - should raise NotImplementedError
    with pytest.raises(NotImplementedError):
        delta_format.create_branch("feature_branch")


def test_get_metadata(delta_format: DeltaFormat, sample_data: TableData) -> None:
    """Test getting table metadata."""
    # Create table with data
    delta_format.create_table(initial_data=sample_data)

    # Get metadata
    metadata = delta_format.get_metadata()

    assert metadata.name == "test_table"
    assert metadata.format == "delta"
    assert metadata.version == 0
    assert len(metadata.files) > 0


def test_visualize_structure(delta_format: DeltaFormat, sample_data: TableData) -> None:
    """Test visualizing table structure."""
    # Create table with data
    delta_format.create_table(initial_data=sample_data)

    # Visualize structure
    structure = delta_format.visualize_structure()

    assert len(structure) > 0
    # Should have at least one JSON file in _delta_log
    assert any(".json" in key for key in structure.keys())
