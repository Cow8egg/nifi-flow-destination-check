"""Run two disposable NiFi imports and score predictions against observed deliveries."""

import hashlib
import json
import signal
import subprocess
import tempfile
from pathlib import Path

from network import KAFKA, NIFI, PYTHON, Lab, docker, eventually

FLOW_DIGEST = "6921e8ccd2ccb0108f9be696370074c6a6f6d6036582be240f9c1f2cda7a5503"


def check(ok, label):
    """Raise an unconditional test failure, including when optimization is enabled."""
    if not ok:
        raise RuntimeError(label)


def review(*inputs, code):
    """Pass sanitized snapshots to the real CLI and verify the exit contract."""
    with tempfile.TemporaryDirectory() as tmp:
        paths = []
        for i, data in enumerate(inputs):
            path = Path(tmp) / f"{i}.json"
            path.write_text(json.dumps(data))
            paths.append(path)
        result = subprocess.run(
            ["./check", *paths],
            check=False,
            text=True,
            stdout=subprocess.PIPE,
            timeout=30,
        )
        check(result.returncode == code, f"unexpected check status {result.returncode}")
        return json.loads(result.stdout)


def seed(lab, name, value):
    """Create an independent context with a single inert routing parameter."""
    return lab.api(
        "parameter-contexts",
        {
            "revision": {"version": 0},
            "component": {
                "name": name,
                "parameters": [
                    {
                        "parameter": {
                            "name": "endpoint",
                            "value": value,
                            "sensitive": False,
                        }
                    }
                ],
            },
        },
        "POST",
    )


def capture(lab, inventory):
    """Read actual context membership, ordered inheritance and revision vector."""
    contexts = {}
    versions = []
    for ref in lab.api("flow/parameter-contexts")["parameterContexts"]:
        entity = lab.api("parameter-contexts/" + ref["id"])
        c = entity["component"]
        versions.append((ref["id"], entity["revision"]["version"]))
        params = [
            {k: entry["parameter"].get(k) for k in ("name", "sensitive", "value")}
            for entry in c.get("parameters", [])
            if not entry["parameter"].get("inherited")
        ]
        contexts[c["name"]] = {
            "name": c["name"],
            "parameters": sorted(params, key=lambda p: p["name"]),
            "inheritedParameterContexts": [
                parent["component"]["name"]
                for parent in c.get("inheritedParameterContexts", [])
            ],
        }
    return dict(
        inventory,
        contexts=contexts,
        revision=hashlib.sha256(json.dumps(sorted(versions)).encode()).hexdigest(),
    )


def independent(flow):
    """Give the imported context a fresh explicit name on the second instance."""
    contexts = flow["parameterContexts"]
    alias = "Shared-copy"
    contexts[alias] = dict(contexts.pop("Shared"), name=alias)
    for context in contexts.values():
        context["inheritedParameterContexts"] = [
            alias if p == "Shared" else p for p in context["inheritedParameterContexts"]
        ]


def install(lab, flow):
    """Import the fixed fixture, enable the connection service and await native validity."""
    result = lab.api(
        "process-groups/root/process-groups/import",
        {
            "groupName": "Applications",
            "positionDTO": {"x": 0, "y": 0},
            "revisionDTO": {"version": 0},
            "flowSnapshot": flow,
        },
        "POST",
    )
    group = result["id"]
    services = lab.api(f"flow/process-groups/{group}/controller-services")[
        "controllerServices"
    ]
    (service,) = services
    lab.api(
        "controller-services/" + service["id"] + "/run-status",
        {"revision": service["revision"], "state": "ENABLED"},
        "PUT",
    )

    def valid():
        processors = lab.api(
            f"process-groups/{group}/processors?includeDescendantGroups=true"
        )["processors"]
        return len(processors) == 4 and all(
            p["component"]["validationStatus"] == "VALID" for p in processors
        )

    eventually(valid)
    return group


def observe(lab, group, count):
    """Collect both HTTP receipts and the expected payload from an independent consumer."""
    path = "flow/process-groups/" + group
    lab.api(path, {"id": group, "state": "RUNNING"}, "PUT")

    def done():
        rows = lab.receipts()
        return rows if sum(map(len, rows.values())) >= count else None

    rows = eventually(done)
    message = lab.kafka(
        "kafka-console-consumer",
        "--topic",
        "invoices",
        "--partition",
        "0",
        "--offset",
        str(count // 2 - 1),
        "--max-messages",
        "1",
        "--timeout-ms",
        "20000",
    )
    check(message == "nifi-receipt", "missing Kafka payload")
    lab.api(path, {"id": group, "state": "STOPPED"}, "PUT")
    return rows


def score(flow, installed, report, rows, policy):
    """Score each sink once against the receiver, comparing two simpler guards."""
    events = {}
    for color, entries in rows.items():
        for path, header in entries:
            check(header == "#{endpoint}", "escaped header mismatch")
            check(path not in events, "duplicate HTTP receipt")
            events[path] = f"http://{color}:8000" + path
    check(set(events) == {"/archive", "/billing"}, "missing HTTP receipt")

    def properties(snapshot):
        return {
            p["identifier"]: p["properties"]
            for g in snapshot["flowContents"]["processGroups"]
            for p in g["processors"]
        }

    def parameters(snapshot):
        return {
            name: {p["name"]: p.get("value") for p in c["parameters"]}
            for name, c in snapshot["parameterContexts"].items()
        }

    unchanged = parameters(flow) == parameters(installed)
    source = properties(flow)
    actual = properties(installed)
    outcomes = []
    for route in report["routes"]:
        key = route["component"]
        expected = policy[key]
        target = {name: f["target"] for name, f in route["fields"].items()}
        if "HTTP URL" in expected:
            path = "/" + expected["HTTP URL"].rsplit("/", 1)[1]
            observed = {"HTTP URL": events[path]}
        else:
            observed = {"Topic Name": "invoices", "bootstrap.servers": "broker:9092"}
        check(target == observed, "predicted target disagrees with receiver")
        passed = expected == observed
        check(
            route["status"] == ("MATCH" if passed else "MISMATCH"),
            "unexpected decision",
        )
        outcomes.append(
            (passed, source[key] == actual[key], unchanged, route["status"] == "MATCH")
        )
        print(key[-2:], observed, route["status"], flush=True)
    return outcomes


def correction(lab, edit):
    """Apply the reviewed synthetic edit only within this disposable instance."""
    (ref,) = [
        ref
        for ref in lab.api("flow/parameter-contexts")["parameterContexts"]
        if ref["component"]["name"] == edit["context"]
    ]
    path = "parameter-contexts/" + ref["id"] + "/update-requests"
    current = lab.api("parameter-contexts/" + ref["id"])
    body = {
        "revision": current["revision"],
        "component": {
            "id": ref["id"],
            "name": edit["context"],
            "parameters": [
                {
                    "parameter": {
                        "name": edit["parameter"],
                        "value": edit["value"],
                        "sensitive": False,
                    }
                }
            ],
        },
    }
    request = lab.api(path, body, "POST")["request"]
    url = path + "/" + request["requestId"]

    def finished():
        status = lab.api(url)["request"]
        return status if status["complete"] else None

    status = eventually(finished)
    check(not status.get("failureReason"), "parameter update failed")
    lab.api(url, method="DELETE")


def runtime_expression(lab, group, inventory, policy):
    """Check that an actual runnable expression still yields no static approval."""
    path = f"process-groups/{group}/processors?includeDescendantGroups=true"
    (target,) = [
        p
        for p in lab.api(path)["processors"]
        if p["component"]["config"]["properties"]
        .get("HTTP URL", "")
        .endswith("/billing")
    ]
    key = target["id"]
    url = "http://${literal('green')}:8000/runtime"
    lab.api(
        "processors/" + key,
        {
            "revision": target["revision"],
            "component": {"id": key, "config": {"properties": {"HTTP URL": url}}},
        },
        "PUT",
    )
    exported = lab.api(f"process-groups/{group}/download")
    result = review(exported, inventory, policy, code=1)
    unknown = [r for r in result["routes"] if r["status"] == "UNKNOWN"]
    check(
        len(unknown) == 1
        and "runtime expression" in unknown[0]["reasons"]
        and result["proposal"] is None,
        "dynamic expression was not isolated",
    )

    def ready():
        entity = lab.api("processors/" + key)
        return entity if entity["component"]["validationStatus"] == "VALID" else None

    stopped = eventually(ready)
    lab.api(
        "processors/" + key + "/run-status",
        {"revision": stopped["revision"], "state": "RUN_ONCE"},
        "PUT",
    )
    eventually(lambda: ["/runtime", "#{endpoint}"] in lab.receipts()["green"])
    print("runtime expression UNKNOWN, receipt at green", flush=True)


def exercise(lab, mode):
    """Compare the pre-import prediction with live destinations and replay the repair."""
    data = Path("examples/flow.json").read_bytes()
    check(
        hashlib.sha256(data).hexdigest() == FLOW_DIGEST,
        "only the reviewed fixture may run",
    )
    flow = json.loads(data)
    policy = json.loads(Path("examples/policy.json").read_text())
    inventory = json.loads(Path("examples/inventory.json").read_text())
    inventory["mode"] = mode
    if mode == "independent":
        independent(flow)
    seed(lab, "Shared", "http://blue:8000")
    original = capture(lab, inventory)
    report = review(flow, original, policy, capture(lab, inventory), code=1)
    check(report["decision"] == "RECHECKED", "missing repair")
    check(
        report["proposal"]["context"] == ("Billing" if mode == "reuse" else "Archive"),
        "wrong scope",
    )
    check(
        any(not t["safe"] and len(t["changedSinks"]) == 2 for t in report["trials"]),
        "missing unsafe trial",
    )
    seed(lab, "Concurrent", "http://blue:8000")
    fresh = capture(lab, inventory)
    check(
        review(flow, original, policy, fresh, code=3)["decision"] == "STALE",
        "missed drift",
    )
    report = review(flow, fresh, policy, capture(lab, inventory), code=1)
    group = install(lab, flow)
    downloaded = lab.api(f"process-groups/{group}/download")
    before = observe(lab, group, 2)
    result = score(flow, downloaded, report, before, policy)
    correction(lab, report["proposal"])
    fixed = lab.api(f"process-groups/{group}/download")
    # Replay the resulting native snapshot on its own context definitions.
    empty = dict(fresh, contexts={})
    check(
        review(fixed, empty, policy, code=0)["decision"] == "MATCH",
        "repair did not converge",
    )
    after = observe(lab, group, 4)
    for color, path in (("blue", "/archive"), ("green", "/billing")):
        check(
            after[color][len(before[color]) :] == [[path, "#{endpoint}"]],
            "wrong destination after repair",
        )
    runtime_expression(lab, group, empty, policy)
    print(mode, "recovered and stale review rejected", flush=True)
    return result


def main():
    """Verify image identities, run sequential instances and print aggregate errors."""

    def terminate(*_):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, terminate)
    for image in (KAFKA, NIFI, PYTHON):
        try:
            docker("image", "inspect", image, "--format", "{{.Id}}")
        except RuntimeError:
            docker("pull", image, timeout=600)
    results = []
    for mode in ("reuse", "independent"):
        print("Starting", mode, flush=True)
        with Lab().open() as lab:
            results.extend(exercise(lab, mode))
    check(len(results) == 6, "missing sink observations")
    for idx, method in enumerate(("property diff", "parameter export", "graph"), 1):
        print(
            method,
            "false approvals",
            sum(row[idx] and not row[0] for row in results),
            "false blocks",
            sum(not row[idx] and row[0] for row in results),
        )


if __name__ == "__main__":
    main()
