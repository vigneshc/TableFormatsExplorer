"""Common data models for table format operations."""

from datetime import datetime
from enum import Enum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field


class OperationType(str, Enum):
    """Types of operations that can be performed on tables."""

    CREATE = "create"
    APPEND = "append"
    UPDATE = "update"
    DELETE = "delete"
    COMPACT = "compact"
    VACUUM = "vacuum"
    CHECKPOINT = "checkpoint"
    CLONE = "clone"
    BRANCH = "branch"
    MERGE = "merge"
    OPTIMIZE = "optimize"


class TableRow(BaseModel):
    """Represents a row in a table."""

    model_config = ConfigDict(
        json_encoders={datetime: lambda v: v.isoformat()},
    )

    id: int
    name: str
    value: float
    timestamp: datetime = Field(default_factory=datetime.now)


class TableData(BaseModel):
    """Represents a collection of table rows."""

    rows: list[TableRow]

    def to_records(self) -> list[dict[str, Any]]:
        """Convert to a list of dictionaries for DataFrame creation."""
        return [row.model_dump() for row in self.rows]


class OperationResult(BaseModel):
    """Result of a table operation."""

    model_config = ConfigDict(
        json_encoders={datetime: lambda v: v.isoformat()},
    )

    operation: OperationType
    success: bool
    message: str
    metadata: dict[str, Any] = Field(default_factory=dict)
    timestamp: datetime = Field(default_factory=datetime.now)


class FileMetadata(BaseModel):
    """Metadata about a file in the table format."""

    model_config = ConfigDict(
        json_encoders={datetime: lambda v: v.isoformat() if v else None},
    )

    path: str
    size: int
    format: str
    created_at: datetime | None = None
    content_preview: str | None = None


class TableMetadata(BaseModel):
    """Metadata about a table."""

    model_config = ConfigDict(
        json_encoders={datetime: lambda v: v.isoformat()},
    )

    name: str
    location: str
    format: str
    version: int | None = None
    files: list[FileMetadata] = Field(default_factory=list)
    properties: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime = Field(default_factory=datetime.now)
    updated_at: datetime = Field(default_factory=datetime.now)


class CloneMetadata(BaseModel):
    """Metadata about a table clone operation."""

    model_config = ConfigDict(
        json_encoders={datetime: lambda v: v.isoformat()},
    )

    source: str
    destination: str
    timestamp: datetime = Field(default_factory=datetime.now)
    files_copied: list[str] = Field(default_factory=list)
    success: bool = True
    message: str | None = None


class BranchMetadata(BaseModel):
    """Metadata about a branch."""

    model_config = ConfigDict(
        json_encoders={datetime: lambda v: v.isoformat()},
    )

    name: str
    source: str | None = None
    created_at: datetime = Field(default_factory=datetime.now)
    commit_id: str | None = None
    properties: dict[str, Any] = Field(default_factory=dict)
