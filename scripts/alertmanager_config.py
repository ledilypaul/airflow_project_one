"""Generate the Alertmanager configuration and its secret files (P3-3a).

Called by ``make observability-up`` (and ``make alertmanager-config``). Writes
into ``--out-dir`` (default ``secrets/alertmanager/``, git- and docker-ignored,
mounted read-only into the container as ``/etc/alertmanager``):

- ``alertmanager.yml``: a dict serialised with ``yaml.safe_dump``, never text
  interpolated into YAML, so a value cannot break or inject into it. It holds
  no secret: Alertmanager reads the Slack webhook (``api_url_file``) and the
  SMTP password (``auth_password_file``) from the two files below;
- ``slack_webhook_url``, ``smtp_password``: only for a configured channel
  (stale ones are removed), mode 600.

Channels, from the environment or the env file (``--env-file``, default
``.env``; the environment wins, as with ``load_dotenv()``):

- Slack, an incoming webhook: ``ALERTMANAGER_SLACK_WEBHOOK_URL``;
- e-mail: ``ALERTMANAGER_SMTP_SMARTHOST`` (``host:port``),
  ``ALERTMANAGER_SMTP_FROM`` and ``ALERTMANAGER_EMAIL_TO`` (comma-separated),
  optionally ``ALERTMANAGER_SMTP_USERNAME`` and ``ALERTMANAGER_SMTP_PASSWORD``.

Without a channel, the only receiver is an empty one: nothing is sent and
nothing fails. An incomplete or invalid channel is skipped with a warning that
names the variable, never its value (observability never breaks the pipeline).
Nothing secret is ever printed.

Dependencies: PyYAML and python-dotenv, both runtime dependencies of the project.
"""

from __future__ import annotations

import argparse
import os
import sys
from collections.abc import Mapping
from pathlib import Path
from urllib.parse import urlsplit

import yaml
from dotenv import dotenv_values

DEFAULT_OUT_DIR = Path("secrets/alertmanager")
DEFAULT_ENV_FILE = ".env"
# Where docker-compose.yaml mounts DEFAULT_OUT_DIR.
CONTAINER_DIR = "/etc/alertmanager"
CONFIG_NAME = "alertmanager.yml"
SLACK_FILE = "slack_webhook_url"
SMTP_FILE = "smtp_password"

# D3: a critical alert goes out after 30 s and is repeated every 12 h; warnings
# are grouped over 5 min and repeated once a day. group_interval is when a
# change of a group (a new alert, a resolution) is sent: 1 min for critical.
TIMINGS = {
    "critical": {"group_wait": "30s", "group_interval": "1m", "repeat_interval": "12h"},
    "warning": {"group_wait": "5m", "group_interval": "5m", "repeat_interval": "24h"},
}

# `AirflowSchedulerHeartbeatMissing` hides what a dead scheduler causes itself.
INHIBITED_BY_SCHEDULER = "AirflowTaskStuckScheduled|AirflowDagRunStuckQueued"

# Message templates (Go templates, static text: no value of ours inside).
TITLE = "[{{ .Status | toUpper }}] {{ .CommonLabels.alertname }}"
TEXT = (
    "{{ range .Alerts }}{{ .Annotations.summary }}\n"
    "{{ if .Labels.dag_id }}DAG : {{ .Labels.dag_id }}\n{{ end }}"
    "{{ .Annotations.description }}\n"
    "{{ if .Annotations.runbook_url }}Que faire : {{ .Annotations.runbook_url }}\n{{ end }}"
    "{{ end }}"
)

SLACK_VARS = ("ALERTMANAGER_SLACK_WEBHOOK_URL",)
EMAIL_VARS = ("ALERTMANAGER_SMTP_SMARTHOST", "ALERTMANAGER_SMTP_FROM", "ALERTMANAGER_EMAIL_TO")
OPTIONAL_VARS = ("ALERTMANAGER_SMTP_USERNAME", "ALERTMANAGER_SMTP_PASSWORD")
ALL_VARS = SLACK_VARS + EMAIL_VARS + OPTIONAL_VARS


def load_settings(environ: Mapping[str, str], env_file: Path | None) -> dict[str, str]:
    """The ALERTMANAGER_* variables: environment first, then ``env_file``."""
    from_file = dotenv_values(env_file) if env_file and env_file.is_file() else {}
    values = {name: (environ.get(name) or from_file.get(name) or "").strip() for name in ALL_VARS}
    return {name: value for name, value in values.items() if value}


def channels(settings: Mapping[str, str]) -> tuple[dict[str, dict], list[str]]:
    """The valid channels (``slack`` and/or ``email``) and the warnings.

    A warning names a variable, never a value.
    """
    found: dict[str, dict] = {}
    warnings: list[str] = []

    url = settings.get("ALERTMANAGER_SLACK_WEBHOOK_URL")
    if url:
        parts = urlsplit(url)
        if parts.scheme in ("http", "https") and parts.hostname:
            found["slack"] = {"url": url}
        else:
            warnings.append("ALERTMANAGER_SLACK_WEBHOOK_URL is not an http(s) URL: Slack skipped")

    given = [name for name in EMAIL_VARS if name in settings]
    if given and len(given) < len(EMAIL_VARS):
        missing = ", ".join(name for name in EMAIL_VARS if name not in settings)
        warnings.append(f"e-mail skipped: {missing} not set")
    elif given:
        host, _, port = settings["ALERTMANAGER_SMTP_SMARTHOST"].rpartition(":")
        if not host or not port.isdigit() or not 0 < int(port) < 65536:
            warnings.append("ALERTMANAGER_SMTP_SMARTHOST is not host:port: e-mail skipped")
        else:
            found["email"] = {
                "smarthost": settings["ALERTMANAGER_SMTP_SMARTHOST"],
                "from": settings["ALERTMANAGER_SMTP_FROM"],
                "to": settings["ALERTMANAGER_EMAIL_TO"],
                "username": settings.get("ALERTMANAGER_SMTP_USERNAME"),
                "password": settings.get("ALERTMANAGER_SMTP_PASSWORD"),
            }
    return found, warnings


def build_config(found: Mapping[str, dict], timings: Mapping[str, Mapping[str, str]] = TIMINGS):
    """The Alertmanager configuration, as a dict, for the channels in ``found``."""
    receivers: list[dict] = [{"name": "none"}]
    if "slack" in found:
        receivers.append(
            {
                "name": "slack",
                "slack_configs": [
                    {
                        "api_url_file": f"{CONTAINER_DIR}/{SLACK_FILE}",
                        "send_resolved": True,
                        "title": TITLE,
                        "text": TEXT,
                    }
                ],
            }
        )
    if "email" in found:
        email = found["email"]
        config = {
            "to": email["to"],
            "from": email["from"],
            "smarthost": email["smarthost"],
            "send_resolved": True,
            "headers": {"Subject": TITLE},
            "text": TEXT,
        }
        if email["username"]:
            config["auth_username"] = email["username"]
        if email["password"]:
            config["auth_password_file"] = f"{CONTAINER_DIR}/{SMTP_FILE}"
        receivers.append({"name": "email", "email_configs": [config]})

    # One route per severity; each sends to every configured channel
    # (`continue` on all but the last). No channel: the route has no child and
    # falls back on the empty receiver.
    names = [name for name in ("slack", "email") if name in found]
    children = [
        {"receiver": name, **({"continue": True} if index < len(names) - 1 else {})}
        for index, name in enumerate(names)
    ]
    routes = []
    for severity, timing in timings.items():
        route = {"matchers": [f'severity="{severity}"'], **timing}
        if children:
            route["routes"] = children
        routes.append(route)

    return {
        "route": {
            "receiver": "none",
            "group_by": ["alertname", "dag_id"],
            "routes": routes,
        },
        "receivers": receivers,
        "inhibit_rules": [
            {
                "source_matchers": ['alertname="AirflowSchedulerHeartbeatMissing"'],
                "target_matchers": [f'alertname=~"{INHIBITED_BY_SCHEDULER}"'],
            }
        ],
    }


def _write_private(path: Path, text: str) -> None:
    path.unlink(missing_ok=True)  # an old file must not keep its old mode
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as handle:
        handle.write(text)


def write_files(
    out_dir: Path,
    found: Mapping[str, dict],
    timings: Mapping[str, Mapping[str, str]] = TIMINGS,
) -> list[str]:
    """Write the configuration and the secret files; returns the names written."""
    out_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    out_dir.chmod(0o700)
    secrets = {}
    if "slack" in found:
        secrets[SLACK_FILE] = found["slack"]["url"]
    if "email" in found and found["email"]["password"]:
        secrets[SMTP_FILE] = found["email"]["password"]
    for name in (SLACK_FILE, SMTP_FILE):
        if name not in secrets:
            (out_dir / name).unlink(missing_ok=True)
    for name, value in secrets.items():
        _write_private(out_dir / name, value)
    config = yaml.safe_dump(build_config(found, timings), sort_keys=False, allow_unicode=True)
    _write_private(out_dir / CONFIG_NAME, config)
    return [CONFIG_NAME, *secrets]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    parser.add_argument(
        "--env-file", type=Path, default=Path(os.environ.get("ENV_FILE") or DEFAULT_ENV_FILE)
    )
    args = parser.parse_args(argv)

    found, warnings = channels(load_settings(os.environ, args.env_file))
    for message in warnings:
        print(f"warning: {message}", file=sys.stderr)
    written = write_files(args.out_dir, found)
    print(f"alertmanager: channels = {', '.join(found) or 'none (nothing will be sent)'}")
    print(f"alertmanager: wrote {', '.join(written)} in {args.out_dir}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
