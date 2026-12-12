"""
P3-3a - guards on the Alertmanager setup around the code.

- docker-compose.yaml: `alertmanager` follows the rules of the other
  observability services (profile, own network, image pinned by tag and
  digest, port on 127.0.0.1, same hardening as Prometheus, configuration
  mounted read-only) and `make observability-up` starts it.
- Prometheus hands its alerts to it, by service name.
- every rule has a `runbook_url` pointing at a section of the observability page.
- the generated directory (config + secret files) is ignored by git and docker.
"""

import re
from pathlib import Path

import yaml

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
OBSERVABILITY_DIR = PROJECT_ROOT / "deploy" / "observability"
DOCS_URL = "https://ledilypaul.github.io/airflow_project_one/exploitation/observabilite.html#"
OTHER_HOST_PORTS = {"5434", "6379", "8080", "5002", "3002", "4318", "9092"}


def _services() -> dict:
    return yaml.safe_load((PROJECT_ROOT / "docker-compose.yaml").read_text())["services"]


def _alertmanager() -> dict:
    return _services()["alertmanager"]


def test_p3_3a_alertmanager_only_runs_with_the_observability_profile():
    service = _alertmanager()
    assert service["profiles"] == ["observability"]
    assert service["networks"] == ["observability"]


def test_p3_3a_the_image_is_pinned_by_tag_and_digest():
    image = _alertmanager()["image"]
    assert re.fullmatch(r"prom/alertmanager:v\d+(\.\d+)+@sha256:[0-9a-f]{64}", image), image


def test_p3_3a_the_port_is_localhost_only_and_does_not_collide():
    ports = _alertmanager()["ports"]
    assert ports == ["127.0.0.1:9093:9093"]
    assert ports[0].split(":")[1] not in OTHER_HOST_PORTS


def test_p3_3a_hardening_is_the_one_of_prometheus():
    service, prometheus = _alertmanager(), _services()["prometheus"]

    for key in ("cap_drop", "security_opt"):
        assert service[key] == prometheus[key], key
    assert service["cap_drop"] == ["ALL"]
    assert service["security_opt"] == ["no-new-privileges:true"]
    assert service["read_only"] is True
    # The only writable place (silences, notification log) is a tmpfs.
    assert [t.split(":")[0] for t in service["tmpfs"]] == ["/alertmanager"]
    assert "--cluster.listen-address=" in service["command"]  # one instance: no 9094


def test_p3_3a_configuration_and_secrets_are_mounted_read_only_and_not_in_the_file():
    service = _alertmanager()

    assert service["volumes"] == ["./secrets/alertmanager:/etc/alertmanager:ro"]
    assert "--config.file=/etc/alertmanager/alertmanager.yml" in service["command"]
    # The container reads 600 files of the host user: it runs as that user.
    assert "ALERTMANAGER_UID" in service["user"] and "ALERTMANAGER_GID" in service["user"]
    # No secret, no environment: nothing but file paths in the service.
    assert "environment" not in service
    text = yaml.safe_dump(service)
    assert not re.search(r"(?i)password|webhook|token|hooks\.slack", text)


def test_p3_3a_prometheus_sends_its_alerts_to_alertmanager_by_service_name():
    config = yaml.safe_load((OBSERVABILITY_DIR / "prometheus.yml").read_text())

    (alertmanager,) = config["alerting"]["alertmanagers"]
    assert alertmanager["static_configs"] == [{"targets": ["alertmanager:9093"]}]
    # Same compose network, container port.
    assert _alertmanager()["ports"][0].endswith(":9093")


def test_p3_3a_every_rule_has_a_runbook_in_the_observability_page():
    groups = yaml.safe_load((OBSERVABILITY_DIR / "rules" / "airflow.yml").read_text())["groups"]
    page = (PROJECT_ROOT / "docs" / "exploitation" / "observabilite.md").read_text()
    rules = [rule for group in groups for rule in group["rules"]]

    assert len(rules) == 5
    for rule in rules:
        # Sphinx's anchor for a heading is its lower-cased text.
        assert rule["annotations"]["runbook_url"] == DOCS_URL + rule["alert"].lower()
        assert re.search(rf"^#+ {rule['alert']}$", page, re.MULTILINE), rule["alert"]


def test_p3_3a_the_generated_directory_is_ignored_by_git_and_docker():
    gitignore = (PROJECT_ROOT / ".gitignore").read_text().splitlines()
    dockerignore = (PROJECT_ROOT / ".dockerignore").read_text().splitlines()

    assert "secrets/" in gitignore
    assert "secrets/" in dockerignore
    assert "!secrets/" not in dockerignore and dockerignore.index("*") < dockerignore.index(
        "secrets/"
    )


def test_p3_3a_make_observability_up_generates_the_config_then_starts_alertmanager():
    makefile = (PROJECT_ROOT / "Makefile").read_text()

    assert re.search(r"^observability-up:.*\balertmanager-config\b", makefile, re.MULTILINE)
    assert "up -d otel-collector prometheus alertmanager" in makefile
    # P3-3a review C-1: a channel added while the stack runs must be reloaded
    assert "kill -s SIGHUP alertmanager" in makefile
    assert "rm --stop --force otel-collector prometheus alertmanager" in makefile
    assert "scripts/alertmanager_config.py" in makefile
    assert "observability-up: export ALERTMANAGER_UID" in makefile
