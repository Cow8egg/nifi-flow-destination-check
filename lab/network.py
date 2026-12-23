"""Disposable, private Docker lab. No host paths, ports, credentials or bind mounts."""

import contextlib
import json
import secrets
import subprocess
import time
from pathlib import Path

NIFI = "apache/nifi:2.13.0@sha256:bc4f695c6ae29c51b68062a16463fb4f6c93ccac8609e774d5097af0be034672"
PYTHON = "python:3.13-alpine@sha256:2dafa4c95926379dcc636436837cce19e084c7c42cf65f141e011529febca06e"
KAFKA = "apache/kafka:4.4.0@sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f"

RECEIVER = """
import http.server, json
class Receiver(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        print(json.dumps([self.path, self.headers.get("X-Literal")]), flush=True)
        self.send_response(204)
        self.end_headers()
    def log_message(self, *args):
        pass
http.server.HTTPServer(("", 8000), Receiver).serve_forever()
"""

CLIENT = """
import json,sys,urllib.request
path,method,body=json.load(sys.stdin)
req=urllib.request.Request('http://127.0.0.1:8080/nifi-api/'+path,
    json.dumps(body).encode() if body is not None else None,
    {'Content-Type':'application/json'},method=method)
try:
    with urllib.request.urlopen(req,timeout=15) as result:
        print(result.read().decode() or 'null')
except urllib.error.HTTPError as error:
    print('NiFi HTTP',error.code, file=sys.stderr)
    sys.exit(1)
except urllib.error.URLError:
    sys.exit(2)
"""


def docker(*args, data=None, timeout=60):
    """Run one Docker command with bounded wait and return stdout."""
    cmd = ["docker", *args]
    proc = subprocess.run(
        cmd, check=False, input=data, capture_output=True, text=True, timeout=timeout
    )
    if proc.returncode:
        raise RuntimeError(f"Docker {args[0]} failed: {proc.stderr[-350:]}")
    return proc.stdout.strip()


def eventually(test, seconds=75):
    """Wait for a lab condition and surface the last failure on timeout."""
    until = time.monotonic() + seconds
    last = None
    while time.monotonic() < until:
        try:
            result = test()
            if result:
                return result
        except RuntimeError as err:
            last = err
        time.sleep(1)
    raise TimeoutError("Lab condition still unmet") from last


class Lab:
    """One sequential receipt experiment, scoped to randomly named containers."""

    def __init__(self):
        self.network = "routes-" + secrets.token_hex(6)
        self.containers = {}

    def start(self, alias, *args, network=None, memory="96m"):
        """Assign private aliases only to containers with their own network stack."""
        target = network or self.network
        options = [] if network else ["--network-alias", alias, "--hostname", alias]
        if args[0] == PYTHON:
            options.extend(
                [
                    "--user",
                    "65534:65534",
                    "--cap-drop",
                    "ALL",
                    "--read-only",
                    "--security-opt",
                    "no-new-privileges",
                ]
            )
        ident = docker(
            "run",
            "-d",
            "--network",
            target,
            *options,
            "--label",
            "routes.lab=" + self.network,
            "--memory",
            memory,
            "--pids-limit",
            "640",
            *args,
            timeout=120,
        )
        self.containers[alias] = ident

    @contextlib.contextmanager
    def open(self):
        """Remove only this run's containers, anonymous volumes and network."""
        docker("network", "create", "--internal", self.network)
        try:
            self.start(
                "nifi",
                "--cpus=2",
                "--entrypoint",
                "sh",
                NIFI,
                "-c",
                Path("lab/start.sh").read_text(),
                memory="1700m",
            )
            self.start(
                "client",
                PYTHON,
                "sleep",
                "1200",
                network="container:" + self.containers["nifi"],
            )
            for color in ("blue", "green"):
                self.start(color, PYTHON, "python", "-c", RECEIVER)
            self.start(
                "broker",
                "--cpus=1",
                "-e",
                "KAFKA_HEAP_OPTS=-Xms128m -Xmx320m",
                "-e",
                "KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://broker:9092",
                "-e",
                "KAFKA_PROCESS_ROLES=broker,controller",
                "-e",
                "KAFKA_NODE_ID=1",
                "-e",
                "KAFKA_CONTROLLER_QUORUM_VOTERS=1@broker:9093",
                "-e",
                "KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093",
                "-e",
                "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
                "-e",
                "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT",
                "-e",
                "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
                "-e",
                "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0",
                KAFKA,
                memory="900m",
            )
            eventually(lambda: self.api("flow/process-groups/root"), 240)
            eventually(
                lambda: (
                    self.kafka(
                        "kafka-topics",
                        "--create",
                        "--if-not-exists",
                        "--topic",
                        "invoices",
                        "--partitions",
                        "1",
                        "--replication-factor",
                        "1",
                    )
                    or True
                )
            )
            yield self
        finally:
            ids = docker(
                "ps", "-aq", "--filter", "label=routes.lab=" + self.network
            ).split()
            if ids:
                docker("rm", "-fv", *ids)
            docker("network", "rm", self.network)

    def api(self, path, body=None, method="GET"):
        """Issue JSON calls on loopback inside the NiFi network namespace."""
        try:
            return json.loads(
                docker(
                    "exec",
                    "-i",
                    self.containers["client"],
                    "python",
                    "-c",
                    CLIENT,
                    data=json.dumps([path, method, body]),
                    timeout=25,
                )
            )
        except RuntimeError as error:
            raise RuntimeError(f"{method} {path}") from error

    def kafka(self, name, *args):
        """Run the broker image's stock client against its private listener."""
        return docker(
            "exec",
            self.containers["broker"],
            "/opt/kafka/bin/" + name + ".sh",
            "--bootstrap-server",
            "broker:9092",
            *args,
        )

    def receipts(self):
        """Return ordered path/header pairs from the two independent HTTP servers."""
        return {
            color: [
                json.loads(line)
                for line in docker("logs", self.containers[color]).splitlines()
            ]
            for color in ("blue", "green")
        }
