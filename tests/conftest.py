import os

import pytest


@pytest.fixture(scope="session")
def spark():
    """One small local Spark session with Delta Lake, shared by all Spark tests."""
    os.environ.setdefault("SPARK_MASTER", "local[1]")
    os.environ.setdefault("SPARK_SHUFFLE_PARTITIONS", "1")
    from lakehouse.spark import get_spark

    session = get_spark("tests")
    yield session
    session.stop()
