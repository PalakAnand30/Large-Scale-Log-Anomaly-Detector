"""Catch runtime dependency problems that package metadata checks alone miss."""


def test_mlflow_imports_in_the_locked_environment():
    # MLflow imports pkg_resources despite not declaring setuptools itself.
    # A clean uv environment exposed this before any model training was attempted.
    import mlflow
    import mlflow.spark

    assert callable(mlflow.spark.log_model)
