"""core/ is pure logic, so it must be testable without Kafka, a database or Pandas."""

import ast
import sys
from pathlib import Path

CORE = Path(__file__).parents[2] / "src" / "traffic_pipeline" / "core"


def imported_names(path):
    """Every module a file imports, wherever in the file the import is."""
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            yield from (alias.name for alias in node.names)
        # "from . import x" stays inside core/; with two dots or more it would leave.
        elif isinstance(node, ast.ImportFrom) and node.level != 1:
            yield "." * node.level + (node.module or "")


def is_allowed(name):
    in_core = name == "traffic_pipeline.core" or name.startswith("traffic_pipeline.core.")
    return in_core or name.split(".")[0] in sys.stdlib_module_names


def test_core_imports_only_the_standard_library_and_itself():
    files = sorted(CORE.rglob("*.py"))
    assert {"models.py", "validation.py", "windowing.py"} <= {path.name for path in files}

    outside = [
        f"{path.name} imports {name}"
        for path in files
        for name in imported_names(path)
        if not is_allowed(name)
    ]

    assert outside == []
