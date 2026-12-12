"""
P3-3a - `scripts/alertmanager_config.py`, run by `make observability-up`.

It writes the Alertmanager configuration (a dict serialised to YAML) and the
secret files that Alertmanager reads through `api_url_file` /
`auth_password_file`. Guards: no secret in the configuration, on the standard
output or anywhere but the 600 files; no channel = an empty receiver only; a
bad channel is skipped, never fatal.
"""

import importlib.util
import stat
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent.parent
SCRIPT = PROJECT_ROOT / "scripts" / "alertmanager_config.py"

# Fake values built at run time: nothing here looks like a secret to gitleaks.
WEBHOOK = "https://hooks.example.test/" + "T0/B0/" + "fake" + "token"
PASSWORD = "p" + "w-" + "9x" + "Qz" + "-fake"
SLACK_ENV = {"ALERTMANAGER_SLACK_WEBHOOK_URL": WEBHOOK}
EMAIL_ENV = {
    "ALERTMANAGER_SMTP_SMARTHOST": "smtp.example.test:587",
    "ALERTMANAGER_SMTP_FROM": "alerts@example.test",
    "ALERTMANAGER_EMAIL_TO": "oncall@example.test",
    "ALERTMANAGER_SMTP_USERNAME": "alerts",
    "ALERTMANAGER_SMTP_PASSWORD": PASSWORD,
}


@pytest.fixture(scope="module")
def am():
    spec = importlib.util.spec_from_file_location("alertmanager_config", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    sys.modules["alertmanager_config"] = module
    spec.loader.exec_module(module)
    return module


def _config(am, env):
    found, warnings = am.channels(am.load_settings(env, None))
    return am.build_config(found), found, warnings


def test_p3_3a_without_a_channel_the_only_receiver_is_empty(am):
    config, found, warnings = _config(am, {})

    assert found == {} and warnings == []
    assert config["receivers"] == [{"name": "none"}]
    assert config["route"]["receiver"] == "none"
    assert all("routes" not in route for route in config["route"]["routes"])


def test_p3_3a_one_receiver_per_configured_channel(am):
    config, _, _ = _config(am, SLACK_ENV)
    assert [r["name"] for r in config["receivers"]] == ["none", "slack"]

    config, _, _ = _config(am, {**SLACK_ENV, **EMAIL_ENV})
    assert [r["name"] for r in config["receivers"]] == ["none", "slack", "email"]
    for route in config["route"]["routes"]:  # both channels, whatever the severity
        assert [c["receiver"] for c in route["routes"]] == ["slack", "email"]
        assert route["routes"][0]["continue"] is True
        assert "continue" not in route["routes"][1]


def test_p3_3a_rhythm_of_decision_d3(am):
    config, _, _ = _config(am, SLACK_ENV)
    routes = {r["matchers"][0]: r for r in config["route"]["routes"]}

    critical, warning = routes['severity="critical"'], routes['severity="warning"']
    assert (critical["group_wait"], critical["repeat_interval"]) == ("30s", "12h")
    assert (warning["group_wait"], warning["repeat_interval"]) == ("5m", "24h")
    assert config["route"]["group_by"] == ["alertname", "dag_id"]


def test_p3_3a_the_scheduler_alert_inhibits_what_it_causes(am):
    (rule,) = _config(am, {})[0]["inhibit_rules"]

    assert rule["source_matchers"] == ['alertname="AirflowSchedulerHeartbeatMissing"']
    assert rule["target_matchers"] == [
        'alertname=~"AirflowTaskStuckScheduled|AirflowDagRunStuckQueued"'
    ]


def test_p3_3a_secrets_are_read_from_files_never_written_in_the_configuration(am):
    config, _, _ = _config(am, {**SLACK_ENV, **EMAIL_ENV})
    text = yaml.safe_dump(config)

    assert WEBHOOK not in text and PASSWORD not in text
    (slack,) = next(r for r in config["receivers"] if r["name"] == "slack")["slack_configs"]
    (email,) = next(r for r in config["receivers"] if r["name"] == "email")["email_configs"]
    assert slack["api_url_file"] == "/etc/alertmanager/slack_webhook_url"
    assert "api_url" not in slack
    assert email["auth_password_file"] == "/etc/alertmanager/smtp_password"
    assert "auth_password" not in email
    # The documented annotations reach the message.
    assert "runbook_url" in slack["text"] and "runbook_url" in email["text"]


def test_p3_3a_a_hostile_value_cannot_break_the_yaml(am):
    hostile = {**EMAIL_ENV, "ALERTMANAGER_EMAIL_TO": 'a@x.test"\nroute: {receiver: evil}\n#'}

    config, found, _ = _config(am, hostile)

    assert yaml.safe_load(yaml.safe_dump(config)) == config
    assert config["route"]["receiver"] == "none"
    assert "evil" not in [r["name"] for r in config["receivers"]]


def test_p3_3a_an_invalid_or_incomplete_channel_is_skipped_with_a_warning(am):
    env = {
        "ALERTMANAGER_SLACK_WEBHOOK_URL": "javascript:" + PASSWORD,
        "ALERTMANAGER_SMTP_SMARTHOST": "smtp.example.test:587",
    }

    found, warnings = am.channels(am.load_settings(env, None))

    assert found == {}
    assert any("ALERTMANAGER_SLACK_WEBHOOK_URL" in w for w in warnings)
    assert any("ALERTMANAGER_SMTP_FROM" in w and "ALERTMANAGER_EMAIL_TO" in w for w in warnings)
    assert not any(PASSWORD in w for w in warnings)

    bad_port = {**EMAIL_ENV, "ALERTMANAGER_SMTP_SMARTHOST": "smtp.example.test"}
    assert am.channels(am.load_settings(bad_port, None))[0] == {}


def test_p3_3a_the_environment_wins_over_the_env_file(am, tmp_path):
    env_file = tmp_path / "env"
    env_file.write_text(
        "ALERTMANAGER_SLACK_WEBHOOK_URL=https://file.example.test/x\n"
        "ALERTMANAGER_SMTP_USERNAME=from_file\n"
    )

    settings = am.load_settings({"ALERTMANAGER_SLACK_WEBHOOK_URL": WEBHOOK}, env_file)

    assert settings["ALERTMANAGER_SLACK_WEBHOOK_URL"] == WEBHOOK
    assert settings["ALERTMANAGER_SMTP_USERNAME"] == "from_file"


def test_p3_3a_secret_files_are_600_and_hold_only_the_secret(am, tmp_path):
    out = tmp_path / "alertmanager"
    _, found, _ = _config(am, {**SLACK_ENV, **EMAIL_ENV})

    written = am.write_files(out, found)

    assert written == ["alertmanager.yml", "slack_webhook_url", "smtp_password"]
    assert (out / "slack_webhook_url").read_text() == WEBHOOK
    assert (out / "smtp_password").read_text() == PASSWORD
    for name in written:
        assert stat.S_IMODE((out / name).stat().st_mode) == 0o600, name
    assert stat.S_IMODE(out.stat().st_mode) == 0o700
    assert WEBHOOK not in (out / "alertmanager.yml").read_text()
    assert PASSWORD not in (out / "alertmanager.yml").read_text()


def test_p3_3a_a_channel_removed_from_the_settings_loses_its_secret_file(am, tmp_path):
    out = tmp_path / "alertmanager"
    am.write_files(out, _config(am, SLACK_ENV)[1])
    assert (out / "slack_webhook_url").exists()

    am.write_files(out, _config(am, {})[1])

    assert sorted(p.name for p in out.iterdir()) == ["alertmanager.yml"]


def test_p3_3a_a_loose_old_file_gets_600_again(am, tmp_path):
    out = tmp_path / "alertmanager"
    out.mkdir()
    (out / "slack_webhook_url").write_text("old")
    (out / "slack_webhook_url").chmod(0o644)

    am.write_files(out, _config(am, SLACK_ENV)[1])

    assert stat.S_IMODE((out / "slack_webhook_url").stat().st_mode) == 0o600


def test_p3_3a_the_command_prints_no_secret(tmp_path):
    env_file = tmp_path / "env"
    env_file.write_text(
        "".join(f"{k}={v}\n" for k, v in {**SLACK_ENV, **EMAIL_ENV}.items()), encoding="utf-8"
    )
    out = tmp_path / "out"

    proc = subprocess.run(
        [sys.executable, str(SCRIPT), "--env-file", str(env_file), "--out-dir", str(out)],
        capture_output=True,
        text=True,
        env={"PATH": "/usr/bin:/bin"},
    )

    assert proc.returncode == 0, proc.stderr
    output = proc.stdout + proc.stderr
    assert "slack, email" in output
    for secret in (WEBHOOK, PASSWORD, "hooks.example.test"):
        assert secret not in output


def test_p3_3a_the_command_without_channel_succeeds_quietly(tmp_path):
    proc = subprocess.run(
        [
            sys.executable,
            str(SCRIPT),
            "--env-file",
            str(tmp_path / "missing"),
            "--out-dir",
            str(tmp_path / "out"),
        ],
        capture_output=True,
        text=True,
        env={"PATH": "/usr/bin:/bin"},
    )

    assert proc.returncode == 0, proc.stderr
    assert proc.stderr == ""
    assert "nothing will be sent" in proc.stdout
