"""Publication must use saved non-smoke evidence and work without ignored artifacts."""

import json
import re
import shutil

import pytest

from scripts.publication import INPUTS, ROOT, render


@pytest.fixture
def evidence_checkout(tmp_path):
    # Deliberately omit raw logs, predictions, model files, .venv and MLflow.
    paths = (
        *INPUTS,
        "results/training_runs.json",
        "docs/README.template.md",
        "scripts/publication.py",
        ".python-version",
        "LICENSE",
        ".github/workflows/ci.yml",
        "docker/docker-compose.yml",
    )
    for name in paths:
        destination = tmp_path / name
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(ROOT / name, destination)
    return tmp_path


def change_json(root, name, mutate):
    path = root / name
    value = json.loads(path.read_text())
    mutate(value)
    path.write_text(json.dumps(value))


def test_saved_metric_change_reaches_readme_and_cv_without_raw_artifacts(evidence_checkout):
    before = render(evidence_checkout)
    assert before["README.md"] == (ROOT / "README.md").read_text()

    # A counterfactual fixture, never written into the real publication evidence.
    def change(value):
        value["scenarios"]["chronological_any"]["models"]["random_forest"]["test"]["point"][
            "f1"
        ] = 0.123456

    change_json(evidence_checkout, "results/offline_metrics.json", change)
    after = render(evidence_checkout)
    assert "**0.123**" in after["README.md"]
    assert "Random Forest achieved F1 0.123" in after["results/cv_bullets.md"]
    assert (
        before["results/publication_provenance.json"]
        != after["results/publication_provenance.json"]
    )


@pytest.mark.parametrize("setting", ["smoke", "dataset"])
def test_invalid_headline_evidence_is_rejected(evidence_checkout, setting):
    def change(value):
        if setting == "smoke":
            value["smoke"] = True
        else:
            value["dataset_sha256"] = "inconsistent-dataset"

    change_json(evidence_checkout, "results/offline_metrics.json", change)
    with pytest.raises(ValueError, match="full offline evidence|dataset identities"):
        render(evidence_checkout)


def test_template_does_not_embed_literal_numeric_findings():
    assert re.search(r"\d", (ROOT / "docs/README.template.md").read_text()) is None
