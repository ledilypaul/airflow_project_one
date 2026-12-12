"""
P3-3a - the Alertmanager configuration, checked by the real Alertmanager.

Runs `amtool` and `alertmanager` from the image of docker-compose.yaml (the
same tag and digest `make observability-up` starts), through `docker run`,
as promtool is in test_p3_3_promtool.py. Without a usable Docker daemon the
tests are skipped, unless REQUIRE_ALERTMANAGER=1 (set in CI) turns the skip
into a failure. The structure of the configuration is checked without Docker
by tests/unit/scripts/test_p3_3a_alertmanager_config.py.

What is checked:
- `amtool check-config` accepts the generated configuration, with no channel,
  Slack, e-mail, both (it does not read the `*_file` files: verified, the
  delivery test below does);
- `amtool config routes test`: every severity reaches every configured channel;
- a real Alertmanager sends a firing then a resolved message to a local
  webhook (the Slack receiver pointed at a local HTTP server), and does not
  send what the scheduler's alert inhibits.

NOT checked: a delivery to the real Slack, or by a real SMTP server.
"""

import http.server
import json
import os
import shutil
import socket
import subprocess
import sys
import threading
import time
import urllib.request
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import yaml

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(PROJECT_ROOT / "scripts"))

import alertmanager_config as am  # noqa: E402

SECRET = "p" + "w-" + "9x" + "Qz" + "-fake"
EMAIL = {
    "ALERTMANAGER_SMTP_SMARTHOST": "smtp.example.test:587",
    "ALERTMANAGER_SMTP_FROM": "alerts@example.test",
    "ALERTMANAGER_EMAIL_TO": "oncall@example.test",
    "ALERTMANAGER_SMTP_USERNAME": "alerts",
    "ALERTMANAGER_SMTP_PASSWORD": SECRET,
}
SLACK = {"ALERTMANAGER_SLACK_WEBHOOK_URL": "https://hooks.example.test/T0/B0/x"}
FAST = {  # the real timings take 30 s to 5 min: only the shape is the same
    severity: {"group_wait": "1s", "group_interval": "2s", "repeat_interval": "1h"}
    for severity in am.TIMINGS
}
RUNBOOK = "https://example.test/runbook#airflowdagrunfailed"


def _image() -> str:
    compose = yaml.safe_load((PROJECT_ROOT / "docker-compose.yaml").read_text())
    return compose["services"]["alertmanager"]["image"]


def _docker_usable() -> bool:
    if shutil.which("docker") is None:
        return False
    try:
        return subprocess.run(["docker", "info"], capture_output=True, timeout=60).returncode == 0
    except (subprocess.TimeoutExpired, OSError):
        return False


@pytest.fixture(scope="module")
def docker():
    if not _docker_usable():
        if os.environ.get("REQUIRE_ALERTMANAGER") == "1":
            pytest.fail("REQUIRE_ALERTMANAGER=1 but no usable Docker daemon")
        pytest.skip("no usable Docker daemon")


def _generate(directory: Path, env: dict, timings=am.TIMINGS) -> Path:
    found, _ = am.channels(am.load_settings(env, None))
    am.write_files(directory, found, timings)
    return directory


def _user() -> list[str]:
    # The files are 600: read them as their owner, as docker-compose.yaml does.
    return ["--user", f"{os.getuid()}:{os.getgid()}"]


def _amtool(directory: Path, *args: str) -> subprocess.CompletedProcess:
    command = ["docker", "run", "--rm", "--network", "none", "--entrypoint", "amtool", *_user()]
    command += ["-v", f"{directory}:/etc/alertmanager:ro", _image(), *args]
    return subprocess.run(command, capture_output=True, text=True, timeout=300)


@pytest.mark.parametrize(
    "env",
    [{}, SLACK, EMAIL, {**SLACK, **EMAIL}],
    ids=["no-channel", "slack", "email", "both"],
)
def test_p3_3a_amtool_accepts_the_generated_configuration(docker, tmp_path, env):
    directory = _generate(tmp_path / "am", env)

    proc = _amtool(directory, "check-config", "/etc/alertmanager/alertmanager.yml")

    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "SUCCESS" in proc.stdout + proc.stderr
    assert SECRET not in proc.stdout + proc.stderr


def test_p3_3a_a_broken_configuration_is_caught(docker, tmp_path):
    directory = tmp_path / "am"
    directory.mkdir()
    (directory / "alertmanager.yml").write_text("route:\n  receiver: missing\nreceivers: []\n")

    assert _amtool(directory, "check-config", "/etc/alertmanager/alertmanager.yml").returncode != 0


@pytest.mark.parametrize(
    ("labels", "receivers"),
    [
        ("severity=critical alertname=AirflowDagRunFailed dag_id=x", "slack,email"),
        ("severity=warning alertname=AirflowDagImportErrors", "slack,email"),
        ("severity=info alertname=Other", "none"),
    ],
)
def test_p3_3a_every_severity_reaches_every_channel(docker, tmp_path, labels, receivers):
    directory = _generate(tmp_path / "am", {**SLACK, **EMAIL})

    proc = _amtool(
        directory,
        "config",
        "routes",
        "test",
        "--config.file=/etc/alertmanager/alertmanager.yml",
        f"--verify.receivers={receivers}",
        *labels.split(),
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr


# --- a real Alertmanager, a local webhook ---------------------------------------


class _Receiver(http.server.BaseHTTPRequestHandler):
    bodies: list[str] = []

    def do_POST(self):  # noqa: N802 (http.server API)
        length = int(self.headers.get("Content-Length", 0))
        type(self).bodies.append(self.rfile.read(length).decode())
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"ok")  # what Slack answers; the notifier fails on anything else

    def log_message(self, *args):
        pass


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _post_alerts(port: int, alerts: list[dict]) -> None:
    request = urllib.request.Request(
        f"http://127.0.0.1:{port}/api/v2/alerts",
        data=json.dumps(alerts).encode(),
        headers={"Content-Type": "application/json"},
    )
    urllib.request.urlopen(request, timeout=10).read()


def _wait(predicate, timeout=60):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.5)
    return False


def _alert(name: str, severity: str, ends_at: datetime, **labels) -> dict:
    return {
        "labels": {"alertname": name, "severity": severity, **labels},
        "annotations": {
            "summary": f"summary of {name}",
            "description": "a description",
            "runbook_url": RUNBOOK,
        },
        "startsAt": (datetime.now(UTC) - timedelta(seconds=5)).isoformat(),
        "endsAt": ends_at.isoformat(),
    }


@pytest.mark.skipif(sys.platform != "linux", reason="needs --network host")
def test_p3_3a_a_firing_then_a_resolved_message_reach_a_local_webhook(docker, tmp_path):
    _Receiver.bodies = []
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Receiver)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    webhook = f"http://127.0.0.1:{server.server_address[1]}/hook"
    directory = _generate(tmp_path / "am", {"ALERTMANAGER_SLACK_WEBHOOK_URL": webhook}, FAST)
    port = _free_port()
    name = f"airflow_am_test_{os.getpid()}"
    command = ["docker", "run", "--rm", "-d", "--name", name, "--network", "host", *_user()]
    command += ["--read-only", "--tmpfs", f"/alertmanager:uid={os.getuid()}"]
    command += ["-v", f"{directory}:/etc/alertmanager:ro", _image()]
    command += [
        "--config.file=/etc/alertmanager/alertmanager.yml",
        "--storage.path=/alertmanager",
        f"--web.listen-address=127.0.0.1:{port}",
        "--cluster.listen-address=",
    ]
    subprocess.run(command, check=True, capture_output=True, timeout=120)
    try:
        assert _wait(lambda: _ready(port), 30), "alertmanager did not start"
        in_an_hour = datetime.now(UTC) + timedelta(hours=1)
        _post_alerts(
            port,
            [
                _alert("AirflowDagRunFailed", "critical", in_an_hour, dag_id="ingest__orders"),
                # Inhibited by the scheduler's alert: must never be sent.
                _alert("AirflowSchedulerHeartbeatMissing", "critical", in_an_hour),
                _alert("AirflowTaskStuckScheduled", "warning", in_an_hour, dag_id="x"),
            ],
        )
        assert _wait(lambda: _seen("[FIRING] AirflowDagRunFailed")), _Receiver.bodies
        assert _wait(lambda: _seen("[FIRING] AirflowSchedulerHeartbeatMissing"))
        firing = next(b for b in _Receiver.bodies if "[FIRING] AirflowDagRunFailed" in b)
        assert "ingest__orders" in firing and RUNBOOK in firing

        _post_alerts(
            port,
            [_alert("AirflowDagRunFailed", "critical", datetime.now(UTC), dag_id="ingest__orders")],
        )
        assert _wait(lambda: _seen("[RESOLVED] AirflowDagRunFailed")), _Receiver.bodies
        assert not _seen("AirflowTaskStuckScheduled")  # FAST: it would have gone out after 1 s
    finally:
        subprocess.run(["docker", "rm", "-f", name], capture_output=True, timeout=60)
        server.shutdown()


def _ready(port: int) -> bool:
    try:
        return urllib.request.urlopen(f"http://127.0.0.1:{port}/-/ready", timeout=2).status == 200
    except OSError:
        return False


def _seen(text: str) -> bool:
    return any(text in body for body in _Receiver.bodies)
