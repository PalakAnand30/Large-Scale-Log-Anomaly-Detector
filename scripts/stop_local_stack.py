"""Stop only the local project, preserve volumes, and record observed shutdown."""

import json
import subprocess
import time
from pathlib import Path


def main():
    state_dir = Path("data/stream_state")
    state_dir.mkdir(parents=True, exist_ok=True)
    (state_dir / "stop_resource_monitor").touch()
    subprocess.run(
        ["docker", "compose", "-f", "docker/docker-compose.yml", "-p", "log-anomaly", "down"],
        check=True,
    )
    running = subprocess.check_output(
        ["docker", "ps", "-q", "--filter", "label=com.docker.compose.project=log-anomaly"],
        text=True,
    ).split()
    if running:
        raise SystemExit(f"Project containers are still running: {running}")
    result = {
        "project": "log-anomaly",
        "running_project_containers": running,
        "stopped_at_epoch": time.time(),
        "persistent_volumes_removed": False,
        "command_scope": "docker compose project log-anomaly only",
    }
    Path("results/phase_c_shutdown.json").write_text(json.dumps(result, indent=2) + "\n")
    status_path = state_dir / "status.json"
    if status_path.exists():
        status = json.loads(status_path.read_text())
        status.update(active=False, observed_stopped_at_epoch=result["stopped_at_epoch"])
        status_path.write_text(json.dumps(status, indent=2) + "\n")
    print("Verified no running log-anomaly containers; persistent volumes retained.")


if __name__ == "__main__":
    main()
