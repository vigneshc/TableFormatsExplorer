#!/usr/bin/env python3
"""Demo script for Delta Lake table format operations.

This script demonstrates all major operations supported by Delta Lake:
- Creating tables
- Appending data
- Updating data
- Deleting data
- Performing maintenance (checkpoints, vacuum, optimize)
- Cloning tables
- Visualizing table structure and metadata files
"""

import logging
import sys
from pathlib import Path

# Add parent directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent))

from table_formats_demo.base.models import TableData, TableRow
from table_formats_demo.delta.delta_format import DeltaFormat
from table_formats_demo.utils.yaml_helpers import to_yaml_string


def print_section(title: str) -> None:
    """Print a formatted section header."""
    print(f"\n{'='*80}")
    print(f"  {title}")
    print(f"{'='*80}\n")


def print_result_and_structure(operation: str, result: any, delta: DeltaFormat) -> None:  # type: ignore
    """Print an operation result and visualize the table structure."""
    print(f"Operation: {operation}")
    print(to_yaml_string(result))
    print()

    # Show file structure after this operation
    print("📁 File Structure:")
    structure = delta.visualize_structure()
    if structure:
        print(f"Found {len(structure)} metadata files:\n")
        for filename in sorted(structure.keys())[:3]:  # Show first 3 files
            content = structure[filename]
            print(f"  📄 {filename}")
            # Show a preview of the file content
            lines = content.split("\n")
            for line in lines[:5]:
                print(f"     {line}")
            if len(lines) > 5:
                print(f"     ... ({len(lines) - 5} more lines)")
            print()
    else:
        print("  (No metadata files found yet)")
    print()


def main() -> None:
    """Run the Delta Lake demo."""
    # Setup logging
    logging.basicConfig(
        level=logging.WARNING,  # Reduce noise from libraries
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    # Create demo data directory
    demo_dir = Path("demo_output/delta")
    demo_dir.mkdir(parents=True, exist_ok=True)

    print_section("Delta Lake Table Format Demo")
    print("This demo showcases Delta Lake operations on local files.")
    print(f"Output directory: {demo_dir.absolute()}")

    # Initialize Delta Lake format
    print_section("1. Creating Delta Lake Table")
    delta = DeltaFormat(base_path=demo_dir, table_name="users")

    initial_data = TableData(
        rows=[
            TableRow(id=1, name="Alice", value=100.0),
            TableRow(id=2, name="Bob", value=200.0),
            TableRow(id=3, name="Charlie", value=300.0),
        ]
    )

    result = delta.create_table(initial_data=initial_data)
    print_result_and_structure("Create Table", result, delta)

    # Append data
    print_section("2. Appending Data")
    new_data = TableData(
        rows=[
            TableRow(id=4, name="David", value=400.0),
            TableRow(id=5, name="Eve", value=500.0),
        ]
    )

    result = delta.append_data(new_data)
    print_result_and_structure("Append Data", result, delta)

    # Update data
    print_section("3. Updating Data")
    update_data = TableData(rows=[TableRow(id=1, name="Alice Updated", value=150.0)])

    result = delta.update_data(update_data)
    print_result_and_structure("Update Data", result, delta)

    # Delete data
    print_section("4. Deleting Data")
    result = delta.delete_data("id = 5")
    print_result_and_structure("Delete Data", result, delta)

    # Perform maintenance
    print_section("5. Performing Maintenance (Checkpoint, Vacuum, Optimize)")
    result = delta.perform_maintenance()
    print_result_and_structure("Maintenance", result, delta)

    # Clone table
    print_section("6. Cloning Table")
    clone_path = demo_dir / "users_clone"
    clone_meta = delta.clone_table(clone_path)
    print("Operation: Clone Table")
    print(to_yaml_string(clone_meta))
    print(f"Cloned to: {clone_path.absolute()}\n")

    # Get metadata
    print_section("7. Table Metadata")
    metadata = delta.get_metadata()
    print("Operation: Get Metadata")
    print(to_yaml_string(metadata))
    print(f"Total files: {len(metadata.files)}")
    print(f"Table version: {metadata.version}\n")

    # Final visualization
    print_section("8. Complete File Structure")
    structure = delta.visualize_structure()

    print(f"Found {len(structure)} metadata files in _delta_log/:\n")
    for filename, content in sorted(structure.items()):
        print(f"📄 File: {filename}")
        print("-" * 80)
        # Print first 30 lines of YAML content
        lines = content.split("\n")
        for line in lines[:30]:
            print(line)
        if len(lines) > 30:
            print(f"... ({len(lines) - 30} more lines)")
        print()

    print_section("Demo Complete!")
    print(f"All Delta Lake files are stored in: {demo_dir.absolute()}")
    print("\nYou can explore the following directories:")
    print(f"  - Transaction log: {demo_dir / 'users' / '_delta_log'}")
    print(f"  - Data files: {demo_dir / 'users'}")
    print(f"  - Cloned table: {clone_path}")
    print("\nNote: Delta Lake does not support branching in the Python API.")
    print("      Use table cloning for similar functionality.")

    # Export human-readable YAML scratch files for each transaction log entry
    scratch_dir = demo_dir / "scratch"
    scratch_result = delta.export_scratch(scratch_dir)
    print(f"\nExported {scratch_result['file_count']} transaction log YAML files to: {scratch_dir}")
    print("  (See scratch/delta_scratch_index.yaml for the list of files)")


if __name__ == "__main__":
    main()
