"""
Shared pytest fixtures for unit, integration, and property tests.
"""
import pytest


@pytest.fixture(scope="session")
def warehouse_path(tmp_path_factory):
    """Provide a temporary DuckDB warehouse path for tests."""
    return str(tmp_path_factory.mktemp("warehouse") / "test.duckdb")
