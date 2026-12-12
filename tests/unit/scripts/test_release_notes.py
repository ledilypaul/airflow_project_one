"""Release notes taken from CHANGELOG.md by scripts/release_notes.py (release workflow)."""

from __future__ import annotations

from pathlib import Path

import pytest

from scripts.release_notes import (
    PROJECT_ROOT,
    ReleaseError,
    changelog_section,
    main,
    project_version,
    release_notes,
)

CHANGELOG = """# Changelog

## [Unreleased]

---

## [1.1.0] — 2026-12-05

### Added

- something

---

## [1.0.0] — 2026-11-29

### Fixed

- a bug
"""


def _project(tmp_path: Path, version: str, changelog: str = CHANGELOG) -> Path:
    (tmp_path / "pyproject.toml").write_text(f'[project]\nname = "x"\nversion = "{version}"\n')
    (tmp_path / "CHANGELOG.md").write_text(changelog)
    return tmp_path


def test_section_body_without_heading_nor_rule():
    assert changelog_section(CHANGELOG, "1.1.0") == "### Added\n\n- something"


def test_last_section_runs_to_the_end_of_the_file():
    assert changelog_section(CHANGELOG, "1.0.0") == "### Fixed\n\n- a bug"


def test_missing_or_empty_section_is_refused():
    with pytest.raises(ReleaseError, match=r"no section ## \[2.0.0\]"):
        changelog_section(CHANGELOG, "2.0.0")
    with pytest.raises(ReleaseError, match="empty"):
        changelog_section(CHANGELOG, "Unreleased")


def test_version_must_match_pyproject(tmp_path):
    root = _project(tmp_path, "1.0.0")
    with pytest.raises(ReleaseError, match="declares version 1.0.0, not 1.1.0"):
        release_notes("1.1.0", root=root)


@pytest.mark.parametrize("version", ["v1.1.0", "1.1", "1.1.0-rc1", "1.1.0\n"])
def test_version_must_be_plain_semver(tmp_path, version):
    with pytest.raises(ReleaseError, match="invalid version"):
        release_notes(version, root=_project(tmp_path, "1.1.0"))


def test_image_line_is_appended(tmp_path):
    notes = release_notes("1.1.0", root=_project(tmp_path, "1.1.0"), image="ghcr.io/o/r")
    assert notes.startswith("### Added")
    assert "docker pull ghcr.io/o/r:1.1.0" in notes
    assert "gh attestation verify oci://ghcr.io/o/r:1.1.0 --owner o" in notes


def test_the_real_changelog_has_the_current_version():
    version = project_version(PROJECT_ROOT / "pyproject.toml")
    assert release_notes(version).strip()


def test_main_reports_one_error_line(capsys):
    assert main(["0.0.1"]) == 1
    err = capsys.readouterr().err
    assert err.startswith("error: ") and err.count("\n") == 1
