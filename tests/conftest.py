import sys
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

TABLES = {}


def register(**kwargs):
    def wrap(func):
        TABLES[kwargs["name"]] = func
        return func
    return wrap


def keep(*args, **kwargs):
    return lambda func: func


fake_pipelines = types.ModuleType("pyspark.pipelines")
fake_pipelines.table = register
fake_pipelines.materialized_view = register
fake_pipelines.expect = keep
fake_pipelines.expect_or_drop = keep
fake_pipelines.expect_or_fail = keep
fake_pipelines.TABLES = TABLES


@pytest.fixture(scope="session")
def spark():
    pyspark = pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    pyspark.pipelines = fake_pipelines
    sys.modules["pyspark.pipelines"] = fake_pipelines
    session = (
        SparkSession.builder.master("local[1]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()
