"""Packaging consistency checks for the legacy lian package."""

import tomllib
from pathlib import Path

LIAN_ROOT = Path(__file__).resolve().parent.parent
ROOT = LIAN_ROOT.parent


def test_requirements_match_dependency_group():
    requirements = [line.strip().lower() for line in (LIAN_ROOT / "requirements.txt").read_text().splitlines() if line.strip() and not line.startswith("#")]
    data = tomllib.loads((ROOT / "pyproject.toml").read_text())
    group = [name.lower() for name in data["dependency-groups"]["lian"]]
    assert sorted(requirements) == sorted(group)


def test_lian_subpackages_have_init():
    # find_packages() only picks up directories with __init__.py; a missing one
    # silently drops the subpackage from the wheel.
    for directory in (LIAN_ROOT / "src" / "lian").rglob("*"):
        if directory.is_dir() and any(directory.glob("*.py")):
            assert (directory / "__init__.py").is_file(), directory
