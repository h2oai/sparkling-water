"""Write the CI job matrices to GITHUB_OUTPUT, using the versions in the Gradle properties files."""

import json
import os


def props(path):
    with open(path) as f:
        lines = [line.strip() for line in f if "=" in line and not line.startswith("#")]
    return dict(line.split("=", 1) for line in lines)


gradle = props("gradle.properties")
supported = gradle["supportedSparkVersions"].split()
wanted = os.environ.get("SPARK_INPUT", "").split() or supported
unknown = set(wanted) - set(supported)
if unknown:
    raise SystemExit(f"Unsupported Spark version: {', '.join(sorted(unknown))}. Use one of: {', '.join(supported)}")

backends = ["internal", "external"]
pythons = {spark: props(f"gradle-spark{spark}.properties")["supportedPythonVersions"].split() for spark in wanted}

outputs = {
    "spark": wanted,
    "python": [{"spark": s, "python": p, "backend": b} for s in wanted for p in pythons[s] for b in backends],
    "integration": [{"spark": s, "python": pythons[s][-1], "backend": b} for s in wanted for b in backends],
}

with open(os.environ["GITHUB_OUTPUT"], "a") as out:
    print(f"default_spark={gradle['spark']}", file=out)
    for name, value in outputs.items():
        print(f"{name}={json.dumps(value)}", file=out)
        print(f"{name}: {len(value)} entries")
