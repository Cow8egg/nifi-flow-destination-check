#!/usr/bin/env bash
# Build the offline checker and verify the documented failure and exit codes.
set -euo pipefail
mvn -B -ntp clean verify fmt:check
javadoc -quiet -Xdoclint:all -Werror -d target/api -classpath 'target/dependency/*' -sourcepath src/main/java routes
./check --help
status=0
./check examples/flow.json examples/inventory.json examples/policy.json > target/demo.json || status=$?
test "$status" = 1
python3 - <<'PY'
import json
from pathlib import Path

report = json.loads(Path("target/demo.json").read_text())
if report["decision"] != "PROPOSED" or report["proposal"]["context"] != "Billing":
    raise SystemExit("Unexpected scope for the reviewed fixture")
print(report["proposal"])
PY
