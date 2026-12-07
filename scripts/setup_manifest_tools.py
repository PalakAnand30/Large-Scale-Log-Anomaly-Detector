"""Explicit opt-in project-local installer. Never called by make setup/validation.

Run explicitly to install validators into the ignored project-local tool directory.
Downloads only pinned Helm/kubeconform archives and extracts the named executable.
"""

import hashlib
import io
import json
import platform
import tarfile
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def main():
    system = {"Darwin": "darwin", "Linux": "linux"}[platform.system()]
    arch = {"arm64": "arm64", "aarch64": "arm64", "x86_64": "amd64"}[platform.machine()]
    manifest = json.loads((ROOT / "validation/tool_versions.json").read_text())
    target = ROOT / ".tools/bin"
    target.mkdir(parents=True, exist_ok=True)
    for name, config in manifest.items():
        asset = config["assets"][f"{system}-{arch}"]
        data = urllib.request.urlopen(asset["url"], timeout=120).read()
        if hashlib.sha256(data).hexdigest() != asset["sha256"]:
            raise ValueError(f"Checksum mismatch: {name}")
        with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as archive:
            binary = archive.extractfile(asset["member"]).read()
        destination = target / name
        destination.write_bytes(binary)
        destination.chmod(0o755)
        print(f"Installed {name} {config['version']} in {destination}")


if __name__ == "__main__":
    main()
