"""Shared Spark scoring and an MLflow artifact containing the actual component models."""

import shutil
import tempfile
from pathlib import Path

import mlflow.pyfunc
import numpy as np
import pandas as pd
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array

from feature_engineering.features import FEATURE_COLUMNS, assemble_feature_vector
from feature_engineering.spark import local_spark_session


def spark_input(spark, frame, label_col="label"):
    columns = ["row_key", *FEATURE_COLUMNS]
    data = frame[columns].copy()
    if label_col in frame:
        data["label"] = frame[label_col].astype(float)
    # Native Python records avoid Arrow schema/coercion surprises in timestamp metadata.
    return assemble_feature_vector(spark.createDataFrame(data.to_dict("records")))


def score_spark_models(models, dataframe):
    """Transform one keyed frame sequentially: no cross-plan row IDs or joins."""
    scored = dataframe
    for name, model in models.items():
        scored = (
            model.transform(scored)
            .withColumn(f"score_{name}", vector_to_array("probability")[1])
            .drop("probability", "rawPrediction", "prediction")
        )
    return scored.select("row_key", *[f"score_{name}" for name in models])


def collect_scores(models, dataframe, keys):
    scored = score_spark_models(models, dataframe).toPandas().set_index("row_key")
    if scored.index.has_duplicates or set(scored.index) != set(keys):
        raise ValueError("model output row identities do not match input")
    aligned = scored.reindex(keys)
    outputs = {name: aligned[f"score_{name}"].to_numpy() for name in models}
    outputs["ensemble"] = np.mean(list(outputs.values()), axis=0)
    return outputs


class SparkVotingModel(mlflow.pyfunc.PythonModel):
    def __init__(self, component_names, threshold):
        self.component_names = list(component_names)
        self.threshold = float(threshold)

    def load_context(self, context):
        self.models = {
            name: PipelineModel.load(context.artifacts[name]) for name in self.component_names
        }

    def predict(self, context, model_input, params=None):
        spark = local_spark_session("log-anomaly-registered-model")
        frame = model_input[FEATURE_COLUMNS].copy()
        frame["row_key"] = [str(index) for index in range(len(frame))]
        scores = collect_scores(self.models, spark_input(spark, frame), frame.row_key)["ensemble"]
        return pd.DataFrame({"anomaly_score": scores, "is_anomaly": scores >= self.threshold})


def log_voting_model(component_uris, threshold, artifact_path="voting_model"):
    # Use Spark model artifacts belonging to their actual child runs.
    from mlflow.models import ModelSignature
    from mlflow.types import ColSpec, Schema

    signature = ModelSignature(
        inputs=Schema([ColSpec("double", name) for name in FEATURE_COLUMNS]),
        outputs=Schema([ColSpec("double", "anomaly_score"), ColSpec("boolean", "is_anomaly")]),
    )
    # Every Spark flavor uses the basename "sparkml". MLflow's pyfunc artifact
    # downloader merges equal basenames, so namespace each directory before packing.
    with tempfile.TemporaryDirectory() as root:
        artifacts = {}
        for name, uri in component_uris.items():
            downloaded = mlflow.artifacts.download_artifacts(
                artifact_uri=f"{uri}/sparkml", dst_path=str(Path(root) / f"download_{name}")
            )
            destination = Path(root) / name
            shutil.copytree(downloaded, destination)
            artifacts[name] = str(destination)
        return mlflow.pyfunc.log_model(
            artifact_path=artifact_path,
            python_model=SparkVotingModel(component_uris, threshold),
            artifacts=artifacts,
            code_paths=["training", "feature_engineering"],
            signature=signature,
            pip_requirements=[
                "mlflow==2.14.1",
                "pyspark==3.5.1",
                "pandas==2.2.2",
                "numpy==1.26.4",
                "setuptools==75.6.0",
            ],
            metadata={"decision_threshold": threshold, "voting": "unweighted_mean_probability"},
        )
