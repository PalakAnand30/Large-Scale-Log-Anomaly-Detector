"""Cluster-free Helm rendering, strict local schemas and cross-resource checks."""

import hashlib
import json
import os
import shutil
import subprocess
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
SCHEMAS = ROOT / "validation/schemas"
PROFILES = {
    "dashboard-default": ("flask-dashboard", {}),
    "dashboard-ingress-fixed": (
        "flask-dashboard",
        {"ingress.enabled": True, "horizontalPodAutoscaler.enabled": False},
    ),
    "mlflow-sqlite-local": ("mlflow", {}),
    "mlflow-postgres-local": ("mlflow", {"backendStore.type": "postgres"}),
    "mlflow-sqlite-s3": (
        "mlflow",
        {"artifactStore.type": "s3", "artifactStore.s3.bucket": "schema-fixture"},
    ),
    "mlflow-postgres-s3-existing-sa": (
        "mlflow",
        {
            "backendStore.type": "postgres",
            "artifactStore.type": "s3",
            "artifactStore.s3.bucket": "schema-fixture",
            "serviceAccount.create": False,
            "serviceAccount.name": "existing-mlflow",
            "ingress.enabled": True,
        },
    ),
    "spark-default": ("spark-streaming", {}),
}


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def tool(name):
    local = ROOT / ".tools/bin" / name
    found = str(local) if local.is_file() else shutil.which(name)
    if not found:
        raise RuntimeError(f"Missing {name}; ask permission before scripts/setup_manifest_tools.py")
    return found


def run(command):
    # No Kubernetes client, credentials or current-context access is needed.
    env = dict(os.environ, KUBECONFIG=os.devnull, HELM_CACHE_HOME=str(ROOT / ".cache/helm"))
    result = subprocess.run(command, cwd=ROOT, env=env, capture_output=True, text=True, check=False)
    if result.returncode:
        raise RuntimeError(f"Command failed: {command}\n{result.stdout}\n{result.stderr}")
    return {
        "command": [str(item) for item in command],
        "exit_code": result.returncode,
        "stdout": result.stdout,
        "stderr": result.stderr,
    }


def helm_arguments(chart, overrides):
    args = [str(ROOT / "helm" / chart), "--namespace", "log-anomaly", "--kube-version", "1.30.0"]
    for key, value in sorted(overrides.items()):
        args += ["--set", f"{key}={str(value).lower() if isinstance(value, bool) else value}"]
    return args


def documents(text):
    return [doc for doc in yaml.safe_load_all(text) if doc]


def check_references(docs):
    """Check the repo's service/HPA/Ingress/storage/RBAC links beyond JSON schemas."""
    index = {(d["kind"], d["metadata"]["name"]): d for d in docs}
    for doc in docs:
        kind, spec = doc["kind"], doc.get("spec", {})
        if kind == "Service":
            selector = spec["selector"]
            assert any(
                all(
                    d["spec"]["template"]["metadata"]["labels"].get(k) == v
                    for k, v in selector.items()
                )
                for d in docs
                if d["kind"] == "Deployment"
            ), "Service selector has no Deployment"
        if kind == "HorizontalPodAutoscaler":
            target = spec["scaleTargetRef"]
            assert (target["kind"], target["name"]) in index, "HPA target missing"
        if kind == "Ingress":
            for rule in spec["rules"]:
                for path in rule["http"]["paths"]:
                    service = path["backend"]["service"]
                    target = index[("Service", service["name"])]
                    assert any(
                        p["port"] == service["port"]["number"] for p in target["spec"]["ports"]
                    )
        if kind == "RoleBinding":
            assert ("Role", doc["roleRef"]["name"]) in index
            for subject in doc["subjects"]:
                assert ("ServiceAccount", subject["name"]) in index
                assert subject["namespace"] == doc["metadata"]["namespace"]
        if kind == "Deployment":
            pod = spec["template"]["spec"]
            for volume in pod.get("volumes", []):
                if "persistentVolumeClaim" in volume:
                    assert (
                        "PersistentVolumeClaim",
                        volume["persistentVolumeClaim"]["claimName"],
                    ) in index


def check_keda(docs):
    deployment = next(d for d in docs if d["kind"] == "Deployment")
    scaled = next(d for d in docs if d["kind"] == "ScaledObject")
    assert scaled["metadata"]["namespace"] == deployment["metadata"]["namespace"]
    assert scaled["spec"]["scaleTargetRef"]["name"] == deployment["metadata"]["name"]
    env = {
        v["name"]: v["value"]
        for v in deployment["spec"]["template"]["spec"]["containers"][0]["env"]
    }
    trigger = scaled["spec"]["triggers"][0]["metadata"]
    for key, variable in [
        ("bootstrapServers", "KAFKA_BOOTSTRAP_SERVERS"),
        ("consumerGroup", "CONSUMER_GROUP"),
        ("topic", "SOURCE_TOPIC"),
    ]:
        assert trigger[key] == env[variable], f"KEDA {key} does not match consumer"


def validate(path):
    result = run(
        [
            tool("kubeconform"),
            "-strict",
            "-summary",
            "-output",
            "json",
            "-kubernetes-version",
            "1.30.0",
            "-schema-location",
            str(SCHEMAS / "{{.ResourceKind}}.json"),
            str(path),
        ]
    )
    summary = json.loads(result["stdout"])["summary"]
    assert summary["invalid"] == summary["errors"] == summary["skipped"] == 0
    return result, summary


def main():
    output = ROOT / "results/manifests"
    output.mkdir(parents=True, exist_ok=True)
    provenance = json.loads((ROOT / "validation/schema_sources.json").read_text())
    for schema in provenance["sources"]:
        assert digest(ROOT / schema["path"]) == schema["sha256"], schema["path"]
    versions = json.loads((ROOT / "validation/tool_versions.json").read_text())
    helm_version = run([tool("helm"), "version", "--short"])
    kube_version = run([tool("kubeconform"), "-v"])
    assert helm_version["stdout"].startswith(f"v{versions['helm']['version']}+")
    assert kube_version["stdout"].strip() == f"v{versions['kubeconform']['version']}"
    report = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "scope": "local static validation only",
        "cluster_accessed": False,
        "deployed": False,
        "tools": {"helm": helm_version, "kubeconform": kube_version},
        "schema_provenance": provenance,
        "profiles": [],
        "plain_manifests": {},
    }
    for name, (chart, overrides) in PROFILES.items():
        args = helm_arguments(chart, overrides)
        lint = run([tool("helm"), "lint", "--strict", *args])
        render = run([tool("helm"), "template", name, *args])
        path = output / f"{name}.yaml"
        path.write_text(render["stdout"])
        docs = documents(render["stdout"])
        check_references(docs)
        validation, summary = validate(path)
        assert summary["valid"] == len(docs)
        report["profiles"].append(
            {
                "name": name,
                "chart": chart,
                "overrides": overrides,
                "lint": lint,
                "render_command": render["command"],
                "path": str(path.relative_to(ROOT)),
                "sha256": digest(path),
                "validation": validation,
                "summary": summary,
            }
        )
    plain = [
        ROOT / "k8s/namespace.yaml",
        ROOT / "k8s/lag-consumer-deployment.yaml",
        ROOT / "k8s/keda-scaledobject.yaml",
    ]
    docs = []
    for path in plain:
        result, summary = validate(path)
        report["plain_manifests"][str(path.relative_to(ROOT))] = {
            "sha256": digest(path),
            "validation": result,
            "summary": summary,
        }
        docs.extend(documents(path.read_text()))
    check_keda(docs)
    path = ROOT / "k8s/eksctl-cluster.yaml"
    result, summary = validate(path)
    report["eksctl_configuration"] = {
        "path": str(path.relative_to(ROOT)),
        "sha256": digest(path),
        "validation": result,
        "summary": summary,
        "note": "eksctl configuration schema only; not a Kubernetes API resource or live AWS validation",
    }
    report["source_sha256"] = {
        str(p.relative_to(ROOT)): digest(p)
        for p in sorted((ROOT / "helm").rglob("*"))
        if p.is_file()
    }
    report["source_sha256"]["scripts/validate_manifests.py"] = digest(__file__)
    report["total_validated_documents"] = sum(
        p["summary"]["valid"] for p in report["profiles"]
    ) + sum(p["summary"]["valid"] for p in report["plain_manifests"].values())
    report["not_exercised"] = [
        "kind or any Kubernetes cluster",
        "AWS/EKS APIs or resources",
        "image pull/startup or distributed Spark execution",
        "operators/webhooks/CEL/defaulting/reconciliation",
        "KEDA/HPA scaling under load",
        "Kafka delivery, model bootstrap, PVC provisioning, IAM/IRSA, S3 or Postgres",
    ]
    junit = ROOT / "results/phase_d_tests.xml"
    if junit.exists():
        suite = ET.parse(junit).getroot().find("testsuite")
        report["saved_test_suite"] = {
            "path": str(junit.relative_to(ROOT)),
            "sha256": digest(junit),
            "summary": dict(suite.attrib),
        }
    result_path = ROOT / "results/manifests_validation.json"
    result_path.write_text(json.dumps(report, indent=2) + "\n")
    write_report(result_path)
    print(
        f"Validated {len(PROFILES)} Helm profiles, {report['total_validated_documents']} Kubernetes documents, and the separate eksctl configuration; no skips/errors."
    )


def write_report(path):
    """Generate the readable summary exclusively from saved validation evidence."""
    report = json.loads(path.read_text())
    lines = [
        "# Phase D manifest validation result",
        "",
        f"Generated from `results/manifests_validation.json` ({report['generated_at']}).",
        "",
        f"Passed {len(report['profiles'])} Helm lint/template profiles and strict local schemas for "
        f"{report['total_validated_documents']} Kubernetes documents across those profiles and the "
        "plain manifests. Repeated profile resources are counted separately. "
        "The eksctl ClusterConfig passed its separate configuration schema.",
        "",
        "| Helm profile | Valid | Invalid | Errors | Skipped |",
        "|---|---:|---:|---:|---:|",
    ]
    for profile in report["profiles"]:
        summary = profile["summary"]
        lines.append(
            f"| {profile['name']} | {summary['valid']} | {summary['invalid']} | "
            f"{summary['errors']} | {summary['skipped']} |"
        )
    lines += [
        "",
        "| Plain manifest | Valid | Invalid | Errors | Skipped |",
        "|---|---:|---:|---:|---:|",
    ]
    for name, manifest in report["plain_manifests"].items():
        summary = manifest["summary"]
        lines.append(
            f"| {name} | {summary['valid']} | {summary['invalid']} | "
            f"{summary['errors']} | {summary['skipped']} |"
        )
    if "saved_test_suite" in report:
        suite = report["saved_test_suite"]["summary"]
        lines += [
            "",
            f"Saved JUnit snapshot: {suite['tests']} tests, {suite['failures']} failures, "
            f"{suite['errors']} errors, {suite['skipped']} skipped; {suite['time']} seconds. "
            "The JSON records its file hash.",
        ]
    lines += [
        "",
        "This establishes local schema shape and selected resource references. "
        "No cluster was contacted or deployed; no image startup or scaling was tested.",
        "",
        "Not exercised:",
        "",
    ]
    lines.extend(f"- {item}" for item in report["not_exercised"])
    lines += [
        "",
        "See [Phase D](../docs/PHASE_D.md) and the "
        "[reference EKS runbook](../docs/EKS_DEPLOYMENT.md) for runtime gaps and reproduction.",
    ]
    (ROOT / "results/manifests_report.md").write_text("\n".join(lines) + "\n")


if __name__ == "__main__":
    main()
