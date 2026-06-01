"""Tests for LanceDB format implementation."""

import tempfile
from pathlib import Path

import pytest

from table_formats_demo.base.models import TableData, TableRow
from table_formats_demo.lancedb.lancedb_format import LanceDBFormat


@pytest.fixture
def temp_dir() -> Path:
    """Create a temporary directory for tests."""
    with tempfile.TemporaryDirectory() as tmpdir:
        yield Path(tmpdir)


@pytest.fixture
def lancedb_format(temp_dir: Path) -> LanceDBFormat:
    """Create a LanceDBFormat instance for testing."""
    return LanceDBFormat(base_path=temp_dir, table_name="test_table")


@pytest.fixture
def sample_data() -> TableData:
    """Create sample data for testing."""
    rows = [
        TableRow(id=1, name="Alice", value=100.0),
        TableRow(id=2, name="Bob", value=200.0),
        TableRow(id=3, name="Charlie", value=300.0),
    ]
    return TableData(rows=rows)


def test_create_table_empty(lancedb_format: LanceDBFormat) -> None:
    """Test creating an empty LanceDB table."""
    result = lancedb_format.create_table()

    assert result.success is True
    assert result.operation.value == "create"
    assert lancedb_format.table_path.exists()


def test_create_table_with_data(lancedb_format: LanceDBFormat, sample_data: TableData) -> None:
    """Test creating a LanceDB table with initial data."""
    result = lancedb_format.create_table(initial_data=sample_data)

    assert result.success is True
    assert result.metadata["num_rows"] == 3


def test_append_data(lancedb_format: LanceDBFormat, sample_data: TableData) -> None:
    """Test appending data to LanceDB table."""
    lancedb_format.create_table(initial_data=sample_data)

    new_data = TableData(
        rows=[
            TableRow(id=4, name="David", value=400.0),
            TableRow(id=5, name="Eve", value=500.0),
        ]
    )
    result = lancedb_format.append_data(new_data)

    assert result.success is True
    assert result.metadata["num_rows"] == 2


def test_update_data(lancedb_format: LanceDBFormat, sample_data: TableData) -> None:
    """Test updating data in LanceDB table."""
    lancedb_format.create_table(initial_data=sample_data)

    update_data = TableData(rows=[TableRow(id=1, name="Alice Updated", value=150.0)])
    result = lancedb_format.update_data(update_data, condition="id = 1")

    assert result.success is True
    assert result.metadata["num_rows"] == 1


def test_delete_data(lancedb_format: LanceDBFormat, sample_data: TableData) -> None:
    """Test deleting data from LanceDB table."""
    lancedb_format.create_table(initial_data=sample_data)

    result = lancedb_format.delete_data("id = 3")

    assert result.success is True
    assert result.operation.value == "delete"
    assert result.metadata["num_rows"] == 1


def test_perform_maintenance(lancedb_format: LanceDBFormat, sample_data: TableData) -> None:
    """Test performing LanceDB maintenance."""
    lancedb_format.create_table(initial_data=sample_data)

    result = lancedb_format.perform_maintenance()

    assert result.success is True
    assert result.operation.value == "optimize"


def test_clone_table(lancedb_format: LanceDBFormat, sample_data: TableData, temp_dir: Path) -> None:
    """Test cloning a LanceDB table."""
    lancedb_format.create_table(initial_data=sample_data)

    clone_dest = temp_dir / "cloned_table.lance"
    clone_meta = lancedb_format.clone_table(clone_dest)

    assert clone_meta.success is True
    assert clone_dest.exists()
    assert len(clone_meta.files_copied) > 0


def test_create_branch_unsupported(lancedb_format: LanceDBFormat) -> None:
    """Test that creating a branch raises NotImplementedError."""
    with pytest.raises(NotImplementedError):
        lancedb_format.create_branch("feature_branch")


def test_get_metadata(lancedb_format: LanceDBFormat, sample_data: TableData) -> None:
    """Test getting table metadata."""
    lancedb_format.create_table(initial_data=sample_data)

    metadata = lancedb_format.get_metadata()

    assert metadata.name == "test_table"
    assert metadata.format == "lancedb"
    assert metadata.properties["num_rows"] == 3


def test_visualize_structure(lancedb_format: LanceDBFormat, sample_data: TableData) -> None:
    """Test visualizing table structure."""
    lancedb_format.create_table(initial_data=sample_data)

    structure = lancedb_format.visualize_structure()

    assert isinstance(structure, dict)
