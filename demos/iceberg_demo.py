#!/usr/bin/env python3
"""Demo script for Apache Iceberg table format operations.

This script demonstrates all major operations supported by Iceberg:
- Creating tables
- Appending data
- Updating data (with overwrite)
- Deleting data
- Performing maintenance (manifest compaction)
- Cloning tables
- Creating and merging branches
- Visualizing table structure and metadata files
"""

import logging
import sys
from pathlib import Path

# Add parent directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent))

from table_formats_demo.base.models import TableData, TableRow
from table_formats_demo.iceberg.iceberg_format import IcebergFormat
from table_formats_demo.utils.yaml_helpers import to_yaml_string


def print_section(title: str) -> None:
    """Print a formatted section header."""
    print(f"\n{'='*80}")
    print(f"  {title}")
    print(f"{'='*80}\n")


def print_result_and_structure(operation: str, result: any, iceberg: IcebergFormat) -> None:  # type: ignore
    """Print an operation result and visualize the table structure."""
    print(f"Operation: {operation}")
    print(to_yaml_string(result))
    print()

    # Show file structure after this operation
    print("📁 File Structure:")
    structure = iceberg.visualize_structure()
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
    """Run the Iceberg demo."""
    # Setup logging
    logging.basicConfig(
        level=logging.WARNING,  # Reduce noise from libraries
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    # Create demo data directory
    demo_dir = Path("demo_output/iceberg")
    demo_dir.mkdir(parents=True, exist_ok=True)

    print_section("Apache Iceberg Table Format Demo")
    print("This demo showcases Iceberg operations on local files.")
    print(f"Output directory: {demo_dir.absolute()}")

    # Initialize Iceberg format
    print_section("1. Creating Iceberg Table")
    iceberg = IcebergFormat(base_path=demo_dir, table_name="users")

    initial_data = TableData(
        rows=[
            TableRow(id=1, name="Alice", value=100.0),
            TableRow(id=2, name="Bob", value=200.0),
            TableRow(id=3, name="Charlie", value=300.0),
        ]
    )

    result = iceberg.create_table(initial_data=initial_data)
    print_result_and_structure("Create Table", result, iceberg)

    # Append data
    print_section("2. Appending Data")
    new_data = TableData(
        rows=[
            TableRow(id=4, name="David", value=400.0),
            TableRow(id=5, name="Eve", value=500.0),
        ]
    )

    result = iceberg.append_data(new_data)
    print_result_and_structure("Append Data", result, iceberg)

    # Update data
    print_section("3. Updating Data (Overwrite)")
    update_data = TableData(rows=[TableRow(id=1, name="Alice Updated", value=150.0)])

    result = iceberg.update_data(update_data)
    print_result_and_structure("Update Data", result, iceberg)

    # Delete data
    print_section("4. Deleting Data")
    result = iceberg.delete_data("id = 5")
    print_result_and_structure("Delete Data", result, iceberg)

    # Perform maintenance
    print_section("5. Performing Maintenance (Manifest Compaction)")
    result = iceberg.perform_maintenance()
    print_result_and_structure("Maintenance", result, iceberg)

    # Clone table
    print_section("6. Cloning Table")
    clone_meta = iceberg.clone_table("users_clone")
    print("Operation: Clone Table")
    print(to_yaml_string(clone_meta))
    print()

    # Create branch
    print_section("7. Creating Branch")
    try:
        branch_meta = iceberg.create_branch("feature_branch")
        print("Operation: Create Branch")
        print(to_yaml_string(branch_meta))
        print()

        # Try to merge branch
        print_section("8. Merging Branch")
        try:
            merge_result = iceberg.merge_branch("feature_branch")
            print_result_and_structure("Merge Branch", merge_result, iceberg)
        except Exception as e:
            print(f"Merge operation: {e}")
    except Exception as e:
        print(f"Branch operations: {e}")

    # Get metadata
    print_section("9. Table Metadata")
    metadata = iceberg.get_metadata()
    print("Operation: Get Metadata")
    print(to_yaml_string(metadata))
    print(f"Total files: {len(metadata.files)}")
    print(f"Snapshot ID: {metadata.version}\n")

    # Final visualization
    print_section("10. Complete File Structure")
    structure = iceberg.visualize_structure()

    print(f"Found {len(structure)} metadata files:\n")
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
    print(f"All Iceberg files are stored in: {demo_dir.absolute()}")
    print("\nYou can explore the following directories:")
    print(f"  - Catalog DB: {demo_dir / 'catalog' / 'catalog.db'}")
    print(f"  - Table metadata: {demo_dir / 'default' / 'users' / 'metadata'}")
    print(f"  - Data files: {demo_dir / 'default' / 'users' / 'data'}")

    # Export human-readable YAML scratch files for each metadata file
    scratch_dir = demo_dir / "scratch"
    scratch_result = iceberg.export_scratch(scratch_dir)
    print(f"\nExported {scratch_result['file_count']} metadata YAML files to: {scratch_dir}")
    print("  (See scratch/iceberg_scratch_index.yaml for the list of files)")


if __name__ == "__main__":
    main()
