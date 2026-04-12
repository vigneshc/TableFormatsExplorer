"""Tests for YAML helper functions."""

import json
import tempfile
from pathlib import Path

from table_formats_demo.base.models import TableRow
from table_formats_demo.utils.yaml_helpers import (
    file_to_yaml,
    json_to_yaml,
    load_yaml,
    save_yaml,
    to_yaml_string,
)


def test_to_yaml_string_dict() -> None:
    """Test converting a dictionary to YAML string."""
    data = {"name": "test", "value": 42}
    yaml_str = to_yaml_string(data)
    assert "name: test" in yaml_str
    assert "value: 42" in yaml_str


def test_to_yaml_string_pydantic() -> None:
    """Test converting a Pydantic model to YAML string."""
    row = TableRow(id=1, name="test", value=3.14)
    yaml_str = to_yaml_string(row)
    assert "id: 1" in yaml_str
    assert "name: test" in yaml_str
    assert "value: 3.14" in yaml_str


def test_save_and_load_yaml() -> None:
    """Test saving and loading YAML files."""
    data = {"key1": "value1", "key2": 123}

    with tempfile.TemporaryDirectory() as tmpdir:
        file_path = Path(tmpdir) / "test.yaml"
        save_yaml(data, file_path)

        # Check file exists
        assert file_path.exists()

        # Load and verify
        loaded = load_yaml(file_path)
        assert loaded == data


def test_json_to_yaml() -> None:
    """Test converting JSON string to YAML."""
    json_str = '{"name": "test", "values": [1, 2, 3]}'
    yaml_str = json_to_yaml(json_str)
    assert "name: test" in yaml_str
    assert "values:" in yaml_str


def test_file_to_yaml_json() -> None:
    """Test converting a JSON file to YAML."""
    with tempfile.TemporaryDirectory() as tmpdir:
        json_file = Path(tmpdir) / "test.json"
        data = {"type": "json", "value": 100}
        json_file.write_text(json.dumps(data))

        yaml_str = file_to_yaml(json_file)
        assert "type: json" in yaml_str
        assert "value: 100" in yaml_str


def test_file_to_yaml_yaml() -> None:
    """Test converting a YAML file to YAML (reformatting)."""
    with tempfile.TemporaryDirectory() as tmpdir:
        yaml_file = Path(tmpdir) / "test.yaml"
        yaml_file.write_text("key: value\nnumber: 42")

        yaml_str = file_to_yaml(yaml_file)
        assert "key: value" in yaml_str
        assert "number: 42" in yaml_str
