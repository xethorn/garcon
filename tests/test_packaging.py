"""Packaging regression tests.

The version must be derived from the git tag (setuptools_scm), never
hardcoded, and the long description must be Markdown so PyPI renders it
as HTML instead of falling back to raw reStructuredText.
"""
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def test_version_is_dynamic_and_derived_from_git_tag():
    pyproject = (ROOT / "pyproject.toml").read_text()
    assert 'dynamic = ["version"]' in pyproject
    assert not re.search(r'^version\s*=', pyproject, re.MULTILINE), (
        "pyproject.toml must not hardcode the version; "
        "setuptools_scm derives it from the git tag"
    )
    assert "setuptools_scm" in pyproject
    assert "[tool.setuptools_scm]" in pyproject


def test_readme_is_markdown():
    assert (ROOT / "README.md").exists()
    assert not (ROOT / "README.rst").exists()
    pyproject = (ROOT / "pyproject.toml").read_text()
    assert 'readme = "README.md"' in pyproject


def test_package_version_is_a_string():
    import garcon

    assert isinstance(garcon.__version__, str) and garcon.__version__
