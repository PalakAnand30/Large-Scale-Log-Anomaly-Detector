"""Regression checks for storage branches and links that JSON schemas cannot enforce."""

import copy
import shutil
import subprocess

import pytest
import yaml

from scripts.validate_manifests import (
    PROFILES,
    ROOT,
    SCHEMAS,
    check_keda,
    documents,
    helm_arguments,
    tool,
)

HAS_TOOLS = all(
    (ROOT / ".tools/bin" / name).exists() or shutil.which(name) for name in ("helm", "kubeconform")
)
requires_tools = pytest.mark.skipif(
    not HAS_TOOLS, reason="Explicitly approved Helm/kubeconform setup needed"
)


def render(overrides):
    result = subprocess.run(
        [tool("helm"), "template", "regression", *helm_arguments("mlflow", overrides)],
        capture_output=True,
        text=True,
        check=False,
    )
    return result


@requires_tools
@pytest.mark.parametrize("profile", [name for name in PROFILES if name.startswith("mlflow-")])
def test_mlflow_storage_and_service_account_branches(profile):
    _, overrides = PROFILES[profile]
    result = render(overrides)
    assert result.returncode == 0, result.stderr
    docs = documents(result.stdout)
    pod = next(doc for doc in docs if doc["kind"] == "Deployment")["spec"]["template"]["spec"]
    local_storage = (
        overrides.get("backendStore.type", "sqlite") == "sqlite"
        or overrides.get("artifactStore.type", "local") == "local"
    )
    claims = [doc for doc in docs if doc["kind"] == "PersistentVolumeClaim"]
    assert bool(claims) == local_storage
    assert bool(pod.get("volumes")) == local_storage
    assert bool(pod["containers"][0].get("volumeMounts")) == local_storage
    if not overrides.get("serviceAccount.create", True):
        assert pod["serviceAccountName"] == overrides["serviceAccount.name"]
        assert not any(doc["kind"] == "ServiceAccount" for doc in docs)
    args = pod["containers"][0]["args"]
    assert "--serve-artifacts" in args
    assert any(arg.startswith("--artifacts-destination=") for arg in args)


@requires_tools
@pytest.mark.parametrize(
    "overrides",
    [
        {"backendStore.type": "typo"},
        {"artifactStore.type": "typo"},
        {"artifactStore.type": "s3"},
        {"serviceAccount.create": False},
        {"replicaCount": 2},
    ],
)
def test_invalid_mlflow_configuration_is_rejected(overrides):
    assert render(overrides).returncode != 0


def test_keda_group_mismatch_is_rejected():
    docs = documents((ROOT / "k8s/lag-consumer-deployment.yaml").read_text())
    docs += documents((ROOT / "k8s/keda-scaledobject.yaml").read_text())
    check_keda(docs)
    broken = copy.deepcopy(docs)
    broken[1]["spec"]["triggers"][0]["metadata"]["consumerGroup"] = "wrong-group"
    with pytest.raises(AssertionError, match="consumerGroup"):
        check_keda(broken)


@requires_tools
@pytest.mark.parametrize("path", ["spark-default.yaml", "keda-scaledobject.yaml"])
def test_custom_schema_rejects_misspelled_spec_field(path, tmp_path):
    if path.startswith("spark"):
        result = subprocess.run(
            [tool("helm"), "template", "regression", *helm_arguments("spark-streaming", {})],
            capture_output=True,
            text=True,
            check=True,
        )
        doc = next(doc for doc in documents(result.stdout) if doc["kind"] == "SparkApplication")
    else:
        doc = documents((ROOT / "k8s" / path).read_text())[0]
    doc["spec"]["misspelledField"] = True
    target = tmp_path / "invalid.yaml"
    target.write_text(yaml.safe_dump(doc))
    result = subprocess.run(
        [
            tool("kubeconform"),
            "-strict",
            "-schema-location",
            str(SCHEMAS / "{{.ResourceKind}}.json"),
            str(target),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode != 0
    assert "misspelledField" in result.stdout
