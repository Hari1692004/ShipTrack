import re
from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession

from shiptrack.generator import reference as ref
from shiptrack.generator.run import Request, generate
from shiptrack.storage.session import local_session
from shiptrack.storage.tables import create_silver_tables


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> Iterator[SparkSession]:
    """One session for all tests, because starting Spark takes seconds."""
    with local_session(str(tmp_path_factory.mktemp("spark"))) as session:
        yield session


@pytest.fixture(scope="session")
def generated(tmp_path_factory: pytest.TempPathFactory) -> str:
    """Three generated days, small enough to load many times."""
    path = str(tmp_path_factory.mktemp("generated"))
    profile = ref.Profile("loads", orders_per_day=300, customers=200)
    generate(Request(path, profile, seed=7, start=ref.FIRST_DATE, days=3))
    return path


@pytest.fixture
def database(spark: SparkSession, request: pytest.FixtureRequest) -> str:
    """An empty set of silver tables for one test."""
    name = re.sub(r"\W", "_", request.node.name)
    create_silver_tables(spark, name)
    return name
