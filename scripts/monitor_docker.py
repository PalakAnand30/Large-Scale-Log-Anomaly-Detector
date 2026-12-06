"""Sample only this Compose project's containers until a project-local stop file appears."""

import json
import subprocess
import time
from pathlib import Path


def main():
    stop = Path("data/stream_state/stop_resource_monitor")
    stop.unlink(missing_ok=True)
    output = Path("results/streaming/resources.jsonl")
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("a") as handle:
        while not stop.exists():
            ids = subprocess.check_output(
                ["docker", "ps", "-q", "--filter", "label=com.docker.compose.project=log-anomaly"],
                text=True,
            ).split()
            if not ids:
                break
            result = subprocess.run(
                ["docker", "stats", "--no-stream", "--format", "{{json .}}", *ids],
                text=True,
                capture_output=True,
                check=False,
            )
            handle.write(
                json.dumps(
                    {
                        "at_epoch": time.time(),
                        "sampling_warning": result.stderr.strip() or None,
                        "containers": [
                            json.loads(line) for line in result.stdout.splitlines() if line.strip()
                        ],
                    }
                )
                + "\n"
            )
            handle.flush()
            for _ in range(10):
                if stop.exists():
                    return
                time.sleep(1)


if __name__ == "__main__":
    main()
