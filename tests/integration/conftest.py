from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession

from shiptrack.storage.session import local_session


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> Iterator[SparkSession]:
    """One session for all tests, because starting Spark takes seconds."""
    with local_session(str(tmp_path_factory.mktemp("spark"))) as session:
        yield session
