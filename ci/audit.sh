#!/usr/bin/env bash
# Usage: bash ci/audit.sh from a clean checkout. Linux amd64 CI or local Trivy.
set -euo pipefail
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
trap 'exit 130' INT TERM
if [[ -n ${CI:-} || ! -x $(command -v trivy || true) ]]; then
  [[ $(uname -sm) == 'Linux x86_64' ]] || { echo 'Install Trivy 0.77.0 locally.' >&2; exit 2; }
  curl -fsSL --max-time 180 --retry 2 https://github.com/aquasecurity/trivy/releases/download/v0.77.0/trivy_0.77.0_Linux-64bit.tar.gz -o "$scratch/tool.tgz"
  echo "c9504e6ff8184b91e8e7266c84ad8538f76347f1e5488e07cb083855883cd9a6  $scratch/tool.tgz" | sha256sum -c -
  tar -xzf "$scratch/tool.tgz" -C "$scratch" trivy
  export PATH="$scratch:$PATH"
fi
# Resolve the complete runtime classpath. Source scans alone can miss transitive JARs.
mvn -B -ntp dependency:copy-dependencies -DincludeScope=runtime -DoutputDirectory="$scratch/runtime"
trivy fs --offline-scan --scanners vuln,misconfig --severity HIGH,CRITICAL --exit-code 1 .
trivy rootfs --offline-scan --scanners vuln --severity HIGH,CRITICAL --exit-code 1 \
  --format json --list-all-pkgs -o "$scratch/jars.json" "$scratch/runtime"
python3 - "$scratch" <<'PYTHON'
import json
import sys
from pathlib import Path

root = Path(sys.argv[1])
records = json.loads((root / "jars.json").read_text())["Results"]
libraries = [p for row in records if row["Type"] == "jar" for p in row["Packages"]]
for component in ("nifi-parameter", "jackson-databind"):
    if not any(component in p["Name"] for p in libraries):
        raise SystemExit("Missing runtime package in Trivy inventory: " + component)
print("Runtime Java packages checked:", len(libraries))
PYTHON
