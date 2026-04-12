"""Abstract base class for table format implementations."""

from abc import ABC, abstractmethod
from pathlib import Path

from table_formats_demo.base.models import (
    BranchMetadata,
    CloneMetadata,
    OperationResult,
    TableData,
    TableMetadata,
)


class TableFormat(ABC):
    """Abstract base class for table format implementations.

    This class defines the interface that all table format implementations
    (Delta Lake, Iceberg, SlateDB) must follow.
    """

    def __init__(self, base_path: str | Path, table_name: str) -> None:
        """Initialize the table format.

        Args:
            base_path: Base directory for table storage
            table_name: Name of the table
        """
        self.base_path = Path(base_path)
        self.table_name = table_name
        self.table_path = self.base_path / table_name

    @abstractmethod
    def create_table(self, initial_data: TableData | None = None) -> OperationResult:
        """Create a new table.

        Args:
            initial_data: Optional initial data to populate the table

        Returns:
            Result of the create operation
        """
        pass

    @abstractmethod
    def append_data(self, data: TableData) -> OperationResult:
        """Append data to the table.

        Args:
            data: Data to append

        Returns:
            Result of the append operation
        """
        pass

    @abstractmethod
    def update_data(self, data: TableData, condition: str | None = None) -> OperationResult:
        """Update data in the table.

        Args:
            data: New data to update
            condition: Optional condition for filtering rows to update

        Returns:
            Result of the update operation
        """
        pass

    @abstractmethod
    def delete_data(self, condition: str) -> OperationResult:
        """Delete data from the table.

        Args:
            condition: SQL condition for filtering rows to delete

        Returns:
            Result of the delete operation
        """
        pass

    @abstractmethod
    def perform_maintenance(self) -> OperationResult:
        """Perform format-specific maintenance operations.

        For Delta Lake: checkpoint and vacuum
        For Iceberg: manifest compaction
        For SlateDB: compaction

        Returns:
            Result of the maintenance operation
        """
        pass

    @abstractmethod
    def clone_table(self, destination: str | Path) -> CloneMetadata:
        """Clone the table to a new location.

        Args:
            destination: Destination path for the clone

        Returns:
            Metadata about the clone operation
        """
        pass

    @abstractmethod
    def create_branch(self, branch_name: str) -> BranchMetadata:
        """Create a branch of the table.

        Args:
            branch_name: Name of the branch to create

        Returns:
            Metadata about the created branch
        """
        pass

    @abstractmethod
    def merge_branch(self, branch_name: str, target: str | None = None) -> OperationResult:
        """Merge a branch into another branch or main.

        Args:
            branch_name: Name of the branch to merge
            target: Target branch (None for main)

        Returns:
            Result of the merge operation
        """
        pass

    @abstractmethod
    def get_metadata(self) -> TableMetadata:
        """Get metadata about the table.

        Returns:
            Table metadata including file information
        """
        pass

    @abstractmethod
    def visualize_structure(self) -> dict[str, str]:
        """Visualize the table structure as YAML.

        Returns:
            Dictionary mapping file paths to YAML representations
        """
        pass

    def ensure_directory(self) -> None:
        """Ensure the table directory exists."""
        self.table_path.mkdir(parents=True, exist_ok=True)

    def list_files(self, pattern: str = "*") -> list[Path]:
        """List files in the table directory.

        Args:
            pattern: Glob pattern for filtering files

        Returns:
            List of file paths
        """
        if not self.table_path.exists():
            return []
        return list(self.table_path.rglob(pattern))
