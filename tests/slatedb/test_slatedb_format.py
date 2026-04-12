"""Tests for SlateDB format implementation."""

import tempfile
from pathlib import Path

import pytest

from table_formats_demo.base.models import TableData, TableRow
from table_formats_demo.slatedb.slatedb_format import SlateDBFormat


@pytest.fixture
def temp_dir() -> Path:
    """Create a temporary directory for tests."""
    with tempfile.TemporaryDirectory() as tmpdir:
        yield Path(tmpdir)


@pytest.fixture
def slatedb_format(temp_dir: Path) -> SlateDBFormat:
    """Create a SlateDBFormat instance for testing."""
    return SlateDBFormat(base_path=temp_dir, table_name="test_table")


@pytest.fixture
def sample_data() -> TableData:
    """Create sample data for testing."""
    rows = [
        TableRow(id=1, name="Alice", value=100.0),
        TableRow(id=2, name="Bob", value=200.0),
        TableRow(id=3, name="Charlie", value=300.0),
    ]
    return TableData(rows=rows)


def test_create_table_empty(slatedb_format: SlateDBFormat) -> None:
    """Test creating an empty SlateDB table."""
    result = slatedb_format.create_table()

    assert result.success is True
    assert result.operation.value == "create"
    assert slatedb_format.table_path.exists()


def test_create_table_with_data(slatedb_format: SlateDBFormat, sample_data: TableData) -> None:
    """Test creating a SlateDB table with initial data."""
    result = slatedb_format.create_table(initial_data=sample_data)

    assert result.success is True
    assert result.metadata["num_rows"] == 3
    assert slatedb_format.table_path.exists()


def test_append_data(slatedb_format: SlateDBFormat, sample_data: TableData) -> None:
    """Test appending data to SlateDB table."""
    # Create table first
    slatedb_format.create_table(initial_data=sample_data)

    # Append more data
    new_data = TableData(
        rows=[
            TableRow(id=4, name="David", value=400.0),
            TableRow(id=5, name="Eve", value=500.0),
        ]
    )
    result = slatedb_format.append_data(new_data)

    assert result.success is True
    assert result.metadata["num_rows"] == 2


def test_update_data(slatedb_format: SlateDBFormat, sample_data: TableData) -> None:
    """Test updating data in SlateDB table."""
    # Create table first
    slatedb_format.create_table(initial_data=sample_data)

    # Update data
    update_data = TableData(rows=[TableRow(id=1, name="Alice Updated", value=150.0)])
    result = slatedb_format.update_data(update_data, condition="id=1")

    assert result.success is True
    assert result.metadata["num_rows"] >= 1


def test_perform_maintenance(slatedb_format: SlateDBFormat, sample_data: TableData) -> None:
    """Test performing maintenance operations."""
    # Create table with data
    slatedb_format.create_table(initial_data=sample_data)

    # Perform maintenance
    result = slatedb_format.perform_maintenance()

    assert result.success is True
    assert result.operation.value == "compact"


def test_clone_table(slatedb_format: SlateDBFormat, sample_data: TableData, temp_dir: Path) -> None:
    """Test cloning a SlateDB table."""
    # Create table with data
    slatedb_format.create_table(initial_data=sample_data)

    # Clone table
    clone_dest = temp_dir / "cloned_table"
    clone_meta = slatedb_format.clone_table(clone_dest)

    assert clone_meta.success is True
    assert clone_dest.exists()
    assert len(clone_meta.files_copied) > 0


def test_delete_data(slatedb_format: SlateDBFormat, sample_data: TableData) -> None:
    """Test deleting data from SlateDB table."""
    # Create table with data
    slatedb_format.create_table(initial_data=sample_data)

    # Delete data
    result = slatedb_format.delete_data("id=3")

    assert result.success is True
    assert result.operation.value == "delete"
    assert result.metadata["num_rows"] >= 1


def test_create_branch(slatedb_format: SlateDBFormat, sample_data: TableData) -> None:
    """Test creating a branch using snapshots."""
    # Create table with data
    slatedb_format.create_table(initial_data=sample_data)

    # Create branch
    branch_meta = slatedb_format.create_branch("feature_branch")

    assert branch_meta.name == "feature_branch"
    assert branch_meta.commit_id is not None


def test_get_metadata(slatedb_format: SlateDBFormat, sample_data: TableData) -> None:
    """Test getting table metadata."""
    # Create table with data
    slatedb_format.create_table(initial_data=sample_data)

    # Get metadata
    metadata = slatedb_format.get_metadata()

    assert metadata.name == "test_table"
    assert metadata.format == "slatedb"
    assert "num_rows" in metadata.properties
    assert metadata.properties["num_rows"] == 3


def test_visualize_structure(slatedb_format: SlateDBFormat, sample_data: TableData) -> None:
    """Test visualizing table structure."""
    # Create table with data
    slatedb_format.create_table(initial_data=sample_data)

    # Visualize structure
    structure = slatedb_format.visualize_structure()

    assert len(structure) > 0
    assert "rows" in structure
    assert "metadata" in structure
    assert "metrics" in structure
