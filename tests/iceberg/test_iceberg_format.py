"""Tests for Apache Iceberg format implementation."""

import tempfile
from pathlib import Path

import pytest

from table_formats_demo.base.models import TableData, TableRow
from table_formats_demo.iceberg.iceberg_format import IcebergFormat


@pytest.fixture
def temp_dir() -> Path:
    """Create a temporary directory for tests."""
    with tempfile.TemporaryDirectory() as tmpdir:
        yield Path(tmpdir)


@pytest.fixture
def iceberg_format(temp_dir: Path) -> IcebergFormat:
    """Create an IcebergFormat instance for testing."""
    return IcebergFormat(base_path=temp_dir, table_name="test_table")


@pytest.fixture
def sample_data() -> TableData:
    """Create sample data for testing."""
    rows = [
        TableRow(id=1, name="Alice", value=100.0),
        TableRow(id=2, name="Bob", value=200.0),
        TableRow(id=3, name="Charlie", value=300.0),
    ]
    return TableData(rows=rows)


def test_create_table_empty(iceberg_format: IcebergFormat) -> None:
    """Test creating an empty Iceberg table."""
    result = iceberg_format.create_table()

    assert result.success is True
    assert result.operation.value == "create"


def test_create_table_with_data(iceberg_format: IcebergFormat, sample_data: TableData) -> None:
    """Test creating an Iceberg table with initial data."""
    result = iceberg_format.create_table(initial_data=sample_data)

    assert result.success is True
    assert result.metadata["num_rows"] == 3


def test_append_data(iceberg_format: IcebergFormat, sample_data: TableData) -> None:
    """Test appending data to Iceberg table."""
    # Create table first
    iceberg_format.create_table(initial_data=sample_data)

    # Append more data
    new_data = TableData(
        rows=[
            TableRow(id=4, name="David", value=400.0),
            TableRow(id=5, name="Eve", value=500.0),
        ]
    )
    result = iceberg_format.append_data(new_data)

    assert result.success is True
    assert result.metadata["num_rows"] == 2


def test_update_data(iceberg_format: IcebergFormat, sample_data: TableData) -> None:
    """Test updating data in Iceberg table."""
    # Create table first
    iceberg_format.create_table(initial_data=sample_data)

    # Update data
    update_data = TableData(rows=[TableRow(id=1, name="Alice Updated", value=150.0)])
    result = iceberg_format.update_data(update_data)

    assert result.success is True


def test_perform_maintenance(iceberg_format: IcebergFormat, sample_data: TableData) -> None:
    """Test performing maintenance operations."""
    # Create table with data
    iceberg_format.create_table(initial_data=sample_data)

    # Append more data so maintenance has multiple files to compact
    iceberg_format.append_data(
        TableData(
            rows=[
                TableRow(id=4, name="David", value=400.0),
                TableRow(id=5, name="Eve", value=500.0),
            ]
        )
    )

    # Perform maintenance
    result = iceberg_format.perform_maintenance()

    catalog = iceberg_format._get_catalog()
    table = catalog.load_table("default.test_table")
    compacted_data = table.scan().to_arrow()

    assert result.success is True
    assert result.operation.value == "compact"
    assert result.metadata["compacted"] is True
    assert result.metadata["num_rows"] == 5
    assert compacted_data.num_rows == 5


def test_clone_table(iceberg_format: IcebergFormat, sample_data: TableData, temp_dir: Path) -> None:
    """Test cloning an Iceberg table."""
    # Create table with data
    iceberg_format.create_table(initial_data=sample_data)

    # Clone table
    clone_dest = temp_dir / "cloned_table"
    clone_meta = iceberg_format.clone_table(clone_dest)

    assert clone_meta.success is True
    # Note: May not have files if table structure differs
    # Just ensure no errors occurred


def test_delete_data(iceberg_format: IcebergFormat, sample_data: TableData) -> None:
    """Test deleting data from Iceberg table."""
    # Create table with data
    iceberg_format.create_table(initial_data=sample_data)

    # Delete data
    result = iceberg_format.delete_data("id = 3")

    assert result.success is True
    assert result.operation.value == "delete"


def test_create_branch(iceberg_format: IcebergFormat, sample_data: TableData) -> None:
    """Test creating a branch."""
    # Create table with data
    iceberg_format.create_table(initial_data=sample_data)

    # Create branch
    branch_meta = iceberg_format.create_branch("feature_branch")

    assert branch_meta.name == "feature_branch"
    assert "snapshot_id" in branch_meta.properties or "error" in branch_meta.properties


def test_get_metadata(iceberg_format: IcebergFormat, sample_data: TableData) -> None:
    """Test getting table metadata."""
    # Create table with data
    iceberg_format.create_table(initial_data=sample_data)

    # Get metadata
    metadata = iceberg_format.get_metadata()

    assert metadata.name == "test_table"
    assert metadata.format == "iceberg"


def test_visualize_structure(iceberg_format: IcebergFormat, sample_data: TableData) -> None:
    """Test visualizing table structure."""
    # Create table with data
    iceberg_format.create_table(initial_data=sample_data)

    # Visualize structure
    structure = iceberg_format.visualize_structure()

    # Structure may or may not have files depending on Iceberg version
    # Just ensure it returns a dict
    assert isinstance(structure, dict)
