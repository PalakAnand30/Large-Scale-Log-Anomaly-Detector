import pytest

from feature_engineering.spark import local_spark_session


@pytest.fixture(scope="session")
def spark():
    session = local_spark_session("log-anomaly-phase-a-tests")
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
