"""Print the release notes of one version, taken from CHANGELOG.md.

``.github/workflows/release.yml`` runs this script before publishing a tag ``vX.Y.Z``.
It refuses (exit 1, one ``error: ...`` line on stderr) when:

- the version is not ``X.Y.Z``;
- ``pyproject.toml`` declares another version (a tag pushed before the version bump);
- ``CHANGELOG.md`` has no ``## [X.Y.Z]`` section, or an empty one.

Otherwise it prints the section body (heading and closing ``---`` removed) on stdout,
then, with ``--image``, the ``docker pull`` line of the published image and the
``gh attestation verify`` command that checks its provenance (P5-14). Exit 0.

Standard library only: the workflow runs it with the runner's Python, before any
``uv sync``.
"""

from __future__ import annotations

import argparse
import re
import sys
import tomllib
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
VERSION = re.compile(r"\d+\.\d+\.\d+")
SECTION = re.compile(r"^## \[(?P<version>[^\]]+)\]", re.M)


class ReleaseError(Exception):
    """The release cannot be published as it is."""


def project_version(pyproject: Path) -> str:
    return tomllib.loads(pyproject.read_text(encoding="utf-8"))["project"]["version"]


def changelog_section(changelog: str, version: str) -> str:
    """Body of the ``## [version]`` section, without its heading nor the closing ``---``."""
    headings = list(SECTION.finditer(changelog))
    for index, heading in enumerate(headings):
        if heading.group("version") != version:
            continue
        newline = changelog.find("\n", heading.end())
        start = len(changelog) if newline == -1 else newline + 1
        end = headings[index + 1].start() if index + 1 < len(headings) else len(changelog)
        body = changelog[start:end].strip()
        body = re.sub(r"\n*-{3,}\s*$", "", body).strip()
        if not body:
            raise ReleaseError(f"CHANGELOG.md: the section [{version}] is empty")
        return body
    raise ReleaseError(f"CHANGELOG.md: no section ## [{version}]")


def release_notes(version: str, *, root: Path = PROJECT_ROOT, image: str | None = None) -> str:
    if not VERSION.fullmatch(version):
        raise ReleaseError(f"invalid version {version!r}: expected X.Y.Z")
    declared = project_version(root / "pyproject.toml")
    if declared != version:
        raise ReleaseError(f"pyproject.toml declares version {declared}, not {version}")
    notes = changelog_section((root / "CHANGELOG.md").read_text(encoding="utf-8"), version)
    if image:
        # `ghcr.io/<owner>/<repo>`: the owner is the second path segment (attestations are
        # searched in that account)
        owner = image.split("/")[1]
        notes += (
            f"\n\n### Image\n\n```bash\ndocker pull {image}:{version}\n"
            f"gh attestation verify oci://{image}:{version} --owner {owner}\n```"
        )
    return notes + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("version", help="X.Y.Z, without the leading v")
    parser.add_argument("--image", help="image repository, e.g. ghcr.io/owner/repo")
    args = parser.parse_args(argv)
    try:
        sys.stdout.write(release_notes(args.version, image=args.image))
    except ReleaseError as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
