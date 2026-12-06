"""Install only the versioned Kafka connector dependencies absent from PySpark."""

import hashlib
import json
import os
from pathlib import Path
from urllib.request import urlopen

for artifact in json.loads(Path("/tmp/kafka-jars.lock.json").read_text()):
    with urlopen(artifact["url"], timeout=60) as response:
        payload = response.read()
    if hashlib.sha256(payload).hexdigest() != artifact["sha256"]:
        raise SystemExit(f"Checksum mismatch: {artifact['file']}")
    (Path(os.environ["SPARK_HOME"]) / "jars" / artifact["file"]).write_bytes(payload)
