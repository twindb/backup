"""Check the distribution metadata installed by make bootstrap."""

from importlib.metadata import metadata

from packaging.specifiers import SpecifierSet


def test_runtime_python_boundary():
    """The pinned Soup Sieve requires 3.11.5. Sphinx is development-only."""
    supported = SpecifierSet(metadata("twindb-backup")["Requires-Python"])
    assert "3.11.4" not in supported
    assert "3.11.5" in supported
    assert "3.15" in supported
