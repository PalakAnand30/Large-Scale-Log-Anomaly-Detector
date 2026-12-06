"""Create local topics and import frozen artifacts into an HTTP artifact-proxy store."""

import hashlib
import json
import os
from pathlib import Path

import mlflow
from kafka.admin import ConfigResource, ConfigResourceType, KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError


def main():
    root = Path("/models")
    manifest = json.loads((root / "manifest.json").read_text())
    for name, expected in manifest["file_sha256"].items():
        if hashlib.sha256((root / name).read_bytes()).hexdigest() != expected:
            raise ValueError(f"Frozen model file checksum mismatch: {name}")
    admin = KafkaAdminClient(bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"])
    try:
        for name, partitions in [("raw-logs", 6), ("anomaly-results", 3)]:
            try:
                admin.create_topics(
                    [
                        NewTopic(
                            name,
                            num_partitions=partitions,
                            replication_factor=1,
                            topic_configs={"message.timestamp.type": "LogAppendTime"}
                            if name == "anomaly-results"
                            else {},
                        )
                    ]
                )
            except TopicAlreadyExistsError:
                pass
        admin.alter_configs(
            [
                ConfigResource(
                    ConfigResourceType.TOPIC,
                    "anomaly-results",
                    {"message.timestamp.type": "LogAppendTime"},
                )
            ]
        )
    finally:
        admin.close()
    mlflow.set_tracking_uri(os.environ["MLFLOW_TRACKING_URI"])
    mlflow.set_experiment("log-anomaly-local-streaming")
    client = mlflow.tracking.MlflowClient()
    fingerprint = hashlib.sha256((root / "manifest.json").read_bytes()).hexdigest()
    runs = client.search_runs(
        [mlflow.get_experiment_by_name("log-anomaly-local-streaming").experiment_id],
        filter_string=f"tags.bundle_sha256 = '{fingerprint}' and attributes.status = 'FINISHED'",
        max_results=1,
    )
    if runs:
        run_id = runs[0].info.run_id
    else:
        with mlflow.start_run(run_name="phase-b-frozen-models") as run:
            run_id = run.info.run_id
            mlflow.set_tags(
                {
                    "bundle_sha256": fingerprint,
                    "phase": "C",
                    "phase_b_parent_run_id": manifest["phase_b_parent_run_id"],
                }
            )
            mlflow.log_params(
                {
                    key: manifest[key]
                    for key in (
                        "selected_name",
                        "selected_threshold",
                        "ensemble_threshold",
                        "isolation_forest_threshold",
                        "dataset_sha256",
                    )
                }
            )
            mlflow.log_artifacts(str(root), "serving_bundle")
            for artifact, model_name, alias in [
                ("selected_model", "log-anomaly-selected", "validated"),
                ("ensemble_model", "log-anomaly-ensemble", "evaluated"),
            ]:
                version = mlflow.register_model(
                    f"runs:/{run_id}/serving_bundle/{artifact}", model_name
                )
                client.set_registered_model_alias(model_name, alias, version.version)
    state = {
        "bootstrap_run_id": run_id,
        "bundle_sha256": fingerprint,
        "manifest": manifest,
        "tracking_uri": os.environ["MLFLOW_TRACKING_URI"],
    }
    Path("/state/model_state.json").write_text(json.dumps(state, indent=2) + "\n")
    print(
        json.dumps(
            {"topics_ready": True, "model_bootstrap_run_id": run_id, "bundle_sha256": fingerprint}
        )
    )


if __name__ == "__main__":
    main()
