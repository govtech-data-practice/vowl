"""Tests for scripts/release.py, the nightly patch release logic."""

import importlib.util
import sys
from pathlib import Path

import pytest

_PATH = Path(__file__).resolve().parents[1] / "scripts" / "release.py"
_SPEC = importlib.util.spec_from_file_location("release", _PATH)
release = importlib.util.module_from_spec(_SPEC)
sys.modules["release"] = release  # dataclasses look the module up by name
_SPEC.loader.exec_module(release)

Commit = release.Commit

PYPROJECT = """\
[build-system]
requires = ["setuptools>=77.0"]

[project]
name = "vowl"
requires-python = ">=3.11"
dependencies = ["pillow>=12.0"]

[dependency-groups]
dev = ["pytest>=8"]

[tool.ruff]
line-length = 120
"""


def commit(n, files, title=None, labels=(), pr=True, before=None, after=None):
    return Commit(
        sha=f"{n:040x}",
        subject=title or f"Change {n}",
        files=list(files),
        pyproject_before=before,
        pyproject_after=after,
        pr_number=n if pr else None,
        pr_title=title or f"Change {n}",
        pr_labels=list(labels),
    )


CHANGELOG = """\
# Changelog

## [Unreleased]

## [0.2.0] - 2027-01-10

### Added
- A feature.

## [0.1.0] - 2026-12-18

### Removed
- Python 3.10.

[Unreleased]: https://example.com/compare/v0.2.0...HEAD
[0.2.0]: https://example.com/compare/v0.1.0...v0.2.0
"""


def decide(commits, latest="v0.1.0", kind="patch", changelog=CHANGELOG):
    return release.decide(latest, {latest}, commits, kind, changelog)


# Versions


@pytest.mark.parametrize(
    ("latest", "expected"),
    [("v0.1.0", "v0.1.1"), ("v0.2.0", "v0.2.1"), ("v0.1.9", "v0.1.10"), ("v1.4.2", "v1.4.3")],
)
def test_patch_only_bumps_the_patch(latest, expected):
    assert release.next_version(latest, "patch", {latest}) == expected


@pytest.mark.parametrize(
    ("latest", "expected"),
    [("v0.0.7", "v0.1.0"), ("v0.1.5", "v0.2.0"), ("v1.9.3", "v1.10.0")],
)
def test_minor_bumps_the_minor_and_resets_the_patch(latest, expected):
    assert release.next_version(latest, "minor", {latest}) == expected


def test_patch_refuses_versions_below_0_1_1():
    with pytest.raises(release.ReleaseError, match="below v0.1.1"):
        release.next_version("v0.0.7", "patch", {"v0.0.7"})


def test_next_version_refuses_an_existing_tag():
    with pytest.raises(release.ReleaseError, match="v0.2.1 already exists"):
        release.next_version("v0.2.0", "patch", {"v0.2.0", "v0.2.1"})


@pytest.mark.parametrize("tag", ["0.1.0", "v0.1", "v0.1.0rc1", "release-1"])
def test_parse_tag_rejects_other_tags(tag):
    with pytest.raises(release.ReleaseError):
        release.parse_tag(tag)


def test_latest_release_ignores_tags_without_a_github_release():
    tags = ["v0.0.7", "v0.1.0", "v9.9.9", "v0.1.1rc1", "nightly"]
    assert release.latest_release(tags, {"v0.0.7", "v0.1.0"}) == "v0.1.0"


def test_latest_release_compares_versions_not_strings():
    assert release.latest_release(["v0.1.9", "v0.1.10"], {"v0.1.9", "v0.1.10"}) == "v0.1.10"


def test_latest_release_needs_a_release():
    with pytest.raises(release.ReleaseError, match="has a GitHub Release"):
        release.latest_release(["v0.1.0"], set())


# Which changes ship


@pytest.mark.parametrize(
    ("files", "ships"),
    [
        (["src/vowl/core.py"], True),
        (["MANIFEST.in"], True),
        (["docs/index.md", "src/vowl/x.py"], True),
        (["docs/index.md"], False),
        (["uv.lock"], False),
        ([".github/workflows/ci.yml", "README.md", "CHANGELOG.md"], False),
        (["examples/6_dq_metrics/otel_stack/Makefile"], False),
        (["tests/src/fixture.py"], False),
    ],
)
def test_path_filter(files, ships):
    assert release.commit_ships(commit(1, files)) is ships


@pytest.mark.parametrize(
    ("old", "new", "ships"),
    [
        ('dependencies = ["pillow>=12.0"]', 'dependencies = ["pillow>=12.1.1"]', True),
        ('requires-python = ">=3.11"', 'requires-python = ">=3.12"', True),
        ('requires = ["setuptools>=77.0"]', 'requires = ["setuptools>=80.0"]', True),
        ('dev = ["pytest>=8"]', 'dev = ["pytest>=9"]', False),
        ("line-length = 120", "line-length = 100", False),
    ],
)
def test_pyproject_only_shipped_tables_count(old, new, ships):
    after = PYPROJECT.replace(old, new)
    assert after != PYPROJECT
    assert release.commit_ships(commit(1, ["pyproject.toml"], before=PYPROJECT, after=after)) is ships


def test_unparseable_pyproject_counts_as_shipped():
    assert release.pyproject_ships(PYPROJECT, "[project\n")


def test_pyproject_formatting_only_doesnt_ship():
    after = PYPROJECT.replace('dependencies = ["pillow>=12.0"]', 'dependencies = [\n    "pillow>=12.0",\n]')
    assert not release.pyproject_ships(PYPROJECT, after)


# Decisions


def test_no_release_when_nothing_ships():
    result = decide([commit(1, ["docs/a.md"]), commit(2, ["uv.lock"])])
    assert result["release"] is False


def test_no_release_with_no_commits():
    assert decide([])["release"] is False


def test_release_lists_every_change_with_shipped_ones_first():
    commits = [
        commit(80, ["docs/a.md"], "Explain DQ metrics"),
        commit(81, ["src/vowl/x.py"], "Fix crash when a contract has no schema"),
        commit(82, ["uv.lock"], "Bump the uv group"),
    ]
    result = decide(commits)
    assert result["release"] is True
    assert result["tag"] == "v0.1.1"
    assert result["environment"] == ""
    assert result["held_by"] == []
    assert result["notes"] == (
        "- Fix crash when a contract has no schema (#81)\n"
        "\n"
        "Other changes:\n"
        "- Explain DQ metrics (#80)\n"
        "- Bump the uv group (#82)\n"
    )


def test_held_batch_needs_approval():
    commits = [commit(81, ["src/a.py"]), commit(82, ["docs/a.md"], labels=["hold-release"])]
    result = decide(commits)
    assert result["environment"] == "release-approval"
    assert result["held_by"] == ["#82"]
    assert result["tag"] == "v0.1.1"  # Still a patch.


def test_held_label_alone_doesnt_release():
    result = decide([commit(82, ["docs/a.md"], labels=["hold-release"])])
    assert result["release"] is False


def test_rebase_merged_pr_is_listed_once():
    commits = [commit(81, ["docs/a.md"], "Add feature"), commit(81, ["src/a.py"], "Add feature")]
    commits[1].sha = "f" * 40
    result = decide(commits)
    assert result["notes"] == "- Add feature (#81)\n"


def test_direct_push_without_a_pr_uses_its_subject_and_sha():
    hotfix = commit(5, ["src/a.py"], "Hotfix", pr=False)
    hotfix.sha = "abcdef1" + "0" * 33
    result = decide([hotfix])
    assert result["notes"] == "- Hotfix (abcdef1)\n"


def test_floor_refusal_shows_what_would_ship():
    with pytest.raises(release.ReleaseError, match=r"(?s)below v0\.1\.1.*Drop Python 3\.10 \(#71\)"):
        decide([commit(71, ["pyproject.toml", "src/a.py"], "Drop Python 3.10")], latest="v0.0.7")


def test_subject_parsing_for_offline_preview():
    squash = Commit("a" * 40, "Drop Python 3.10 (#71)", [])
    merge = Commit("b" * 40, "Merge pull request #80 from org/branch", [])
    direct = Commit("c" * 40, "Fix typo", [])
    release._attach_pr_from_subject(squash)
    release._attach_pr_from_subject(merge, "Add the HDB dashboard\n\nMore detail.")
    release._attach_pr_from_subject(direct)
    assert (squash.pr_number, squash.pr_title) == (71, "Drop Python 3.10")
    assert (merge.pr_number, merge.pr_title) == (80, "Add the HDB dashboard")
    assert direct.pr_number is None


# Release notes


def test_minor_releases_with_its_changelog_section_and_waits_for_approval():
    result = decide([commit(90, ["CHANGELOG.md"], "Release 0.2.0")], latest="v0.1.4", kind="minor")
    assert result["release"] is True
    assert result["tag"] == "v0.2.0"
    assert result["version"] == "0.2.0"
    assert result["environment"] == "release-approval"
    assert result["notes"] == "### Added\n- A feature.\n"


def test_minor_releases_even_when_nothing_ships():
    assert decide([], latest="v0.1.4", kind="minor")["tag"] == "v0.2.0"


def test_minor_needs_its_changelog_section():
    with pytest.raises(release.ReleaseError, match=r"no ## \[0\.3\.0\] section"):
        decide([commit(1, ["src/a.py"])], latest="v0.2.4", kind="minor")


def test_last_changelog_section_stops_at_the_links():
    assert release.changelog_section(CHANGELOG, "0.1.0") == "### Removed\n- Python 3.10.\n"


def test_empty_changelog_section_counts_as_missing():
    assert release.changelog_section("## [0.3.0] - 2027-02-01\n\n## [0.2.0]\n- x\n", "0.3.0") is None


# Pull request summary


def test_pr_summary():
    assert "no release" in release.pr_summary(["docs/a.md"], None, None, [])
    assert "tonight's patch" in release.pr_summary(["src/a.py"], None, None, [])
    assert "approves" in release.pr_summary(["src/a.py"], None, None, ["hold-release"])
