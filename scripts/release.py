"""Work out vowl's nightly patch release.

Standard library only. Run with ``python -I scripts/release.py <command>``.

Commands:
  next      Decide what tonight's release is, as JSON. Used by nightly-release.yml.
  notes     Print the GitHub Release body for a tag. Used by ci.yml.
  pr        Print what a pull request would do, for its job summary.
  preview   ``next`` as readable text, for local use (``make release-preview``).

The decision logic is in pure functions that take plain data, so the tests need
no git repository or network. Only the ``main`` function and the ``_git`` and
``_gh`` helpers talk to git and the GitHub CLI.

See the Release Workflow section of CONTRIBUTING.md for the rules.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess  # nosec B404 # nosemgrep: gitlab.bandit.B404
import sys
import tomllib
from dataclasses import dataclass, field
from pathlib import Path

# Paths whose changes reach users. pyproject.toml is checked table by table.
PACKAGE_PREFIXES = ("src/",)
PACKAGE_FILES = ("MANIFEST.in",)
PYPROJECT = "pyproject.toml"
# The pyproject.toml tables that end up in the published package.
SHIPPED_TABLES = ("project", "build-system")

HOLD_LABEL = "hold-release"
# Nightly releases start at 0.1.0. Anything lower means v0.1.0 isn't tagged yet.
MIN_VERSION = (0, 1, 0)
TAG_RE = re.compile(r"^v(\d+)\.(\d+)\.(\d+)$")
# Used to find a commit's PR when the GitHub API isn't available (``preview``).
SUBJECT_PR_RE = re.compile(r"\(#(\d+)\)\s*$|^Merge pull request #(\d+) ")


class ReleaseError(Exception):
    """A state the nightly run must not release from."""


@dataclass
class Commit:
    """One first-parent commit on main between the last tag and the release commit."""

    sha: str
    subject: str
    files: list[str]
    # pyproject.toml before and after this commit, only when the commit changes it.
    pyproject_before: str | None = None
    pyproject_after: str | None = None
    # The PR that merged it, if any.
    pr_number: int | None = None
    pr_title: str | None = None
    pr_labels: list[str] = field(default_factory=list)


@dataclass
class Change:
    """A PR, or a commit pushed straight to main, as one line of the notes."""

    title: str
    ref: str  # "#81" or a short SHA
    ships: bool
    held: bool


# Versions


def parse_tag(tag: str) -> tuple[int, int, int]:
    match = TAG_RE.match(tag)
    if not match:
        raise ReleaseError(f"{tag!r} is not a vX.Y.Z tag")
    return tuple(int(part) for part in match.groups())  # type: ignore[return-value]


def next_patch(latest_tag: str, existing_tags: set[str]) -> str:
    """The tag after ``latest_tag``. Always a patch, never a minor or major."""
    major, minor, patch = parse_tag(latest_tag)
    version = (major, minor, patch + 1)
    tag = "v{}.{}.{}".format(*version)
    if version < MIN_VERSION:
        floor = "v{}.{}.{}".format(*MIN_VERSION)
        raise ReleaseError(
            f"the next patch would be {tag}, below {floor}. Tag {floor} by hand first (see CONTRIBUTING.md)."
        )
    if tag in existing_tags:
        raise ReleaseError(f"{tag} already exists. Was a release tagged by hand just now?")
    return tag


# Which changes ship


def _shipped_tables(text: str | None) -> dict | None:
    if text is None:
        return None
    data = tomllib.loads(text)
    return {name: data.get(name) for name in SHIPPED_TABLES}


def pyproject_ships(before: str | None, after: str | None) -> bool:
    """Whether a pyproject.toml change touches the tables users install from."""
    try:
        return _shipped_tables(before) != _shipped_tables(after)
    except tomllib.TOMLDecodeError:
        return True  # Can't tell, so treat it as shipped.


def commit_ships(commit: Commit) -> bool:
    for path in commit.files:
        if path.startswith(PACKAGE_PREFIXES) or path in PACKAGE_FILES:
            return True
    if PYPROJECT in commit.files:
        return pyproject_ships(commit.pyproject_before, commit.pyproject_after)
    return False


def group_changes(commits: list[Commit]) -> list[Change]:
    """One Change per PR, plus one per commit pushed without a PR, oldest first.

    A rebase-merged PR puts several commits on main that all map to the same PR,
    so they are merged into one Change.
    """
    changes: list[Change] = []
    by_pr: dict[int, Change] = {}
    for commit in commits:
        ships = commit_ships(commit)
        if commit.pr_number is None:
            changes.append(Change(commit.subject, commit.sha[:7], ships, held=False))
            continue
        change = by_pr.get(commit.pr_number)
        if change is None:
            change = Change(
                commit.pr_title or commit.subject,
                f"#{commit.pr_number}",
                ships,
                held=HOLD_LABEL in commit.pr_labels,
            )
            by_pr[commit.pr_number] = change
            changes.append(change)
        else:
            change.ships = change.ships or ships
            change.held = change.held or HOLD_LABEL in commit.pr_labels
    return changes


def tag_message(changes: list[Change]) -> str:
    """The annotated tag message, which becomes the GitHub Release body."""
    shipped = [c for c in changes if c.ships]
    other = [c for c in changes if not c.ships]
    lines = [f"- {c.title} ({c.ref})" for c in shipped]
    if other:
        lines += ["", "Other changes:"]
        lines += [f"- {c.title} ({c.ref})" for c in other]
    return "\n".join(lines) + "\n"


def decide(latest_tag: str, existing_tags: set[str], commits: list[Commit]) -> dict:
    """What the nightly run should do. Raises ReleaseError if it must not release."""
    changes = group_changes(commits)
    shipped = [c for c in changes if c.ships]
    if not shipped:
        return {
            "release": False,
            "reason": f"nothing that changes the package has merged since {latest_tag}",
            "latest_tag": latest_tag,
        }
    message = tag_message(changes)
    try:
        tag = next_patch(latest_tag, existing_tags)
    except ReleaseError as exc:
        raise ReleaseError(f"{exc}\n\nThe release would include:\n{message}") from exc
    held = [c.ref for c in changes if c.held]
    return {
        "release": True,
        "tag": tag,
        "latest_tag": latest_tag,
        "held_by": held,
        "environment": "release-approval" if held else "release",
        "message": message,
    }


# Release notes


def changelog_section(changelog: str, version: str) -> str | None:
    """The body of ``## [version]`` in CHANGELOG.md, or None if there isn't one."""
    match = re.search(rf"^## \[{re.escape(version)}\][^\n]*\n(.*?)(?=^## \[|^\[[^\]]+\]: |\Z)", changelog, re.S | re.M)
    if not match:
        return None
    return match.group(1).strip() + "\n"


def release_notes(tag: str, changelog: str, tag_message_text: str) -> str:
    """Minors use their CHANGELOG section. Patches use the tag message."""
    version = tag.removeprefix("v")
    section = changelog_section(changelog, version)
    if section:
        return section
    return tag_message_text.strip() + "\n" if tag_message_text.strip() else f"Release {tag}\n"


# git and gh


def _run(args: list[str]) -> str:
    # A fixed list of git and gh arguments, never a shell string.
    return subprocess.run(args, check=True, capture_output=True, text=True).stdout  # nosec B603


def _git(*args: str) -> str:
    return _run(["git", *args])


def _gh_json(*args: str):
    return json.loads(_run(["gh", *args]))


def _git_show(rev: str, path: str) -> str | None:
    try:
        return _git("show", f"{rev}:{path}")
    except subprocess.CalledProcessError:
        return None


def latest_tag(ref: str) -> str:
    try:
        return _git("describe", "--tags", "--abbrev=0", "--match", "v[0-9]*.[0-9]*.[0-9]*", ref).strip()
    except subprocess.CalledProcessError as exc:
        raise ReleaseError(f"no vX.Y.Z tag is reachable from {ref}") from exc


def green_commit(ref: str, stop_at: str, repo: str) -> str | None:
    """The newest first-parent commit of ``ref`` whose ci.yml push run passed.

    Stops at ``stop_at`` (the latest tag's commit), so it never picks a commit
    older than the latest release.
    """
    runs = _gh_json(
        "run", "list", "--repo", repo, "--workflow", "ci.yml", "--branch", "main", "--event", "push",
        "--status", "success", "--limit", "200", "--json", "headSha",
    )  # fmt: skip
    green = {run["headSha"] for run in runs}
    for sha in _git("rev-list", "--first-parent", f"{stop_at}..{ref}").split():
        if sha in green:
            return sha
    return None


def read_commits(since: str, until: str, repo: str | None) -> list[Commit]:
    """First-parent commits in ``since..until``, oldest first, with their files and PRs."""
    commits = []
    for sha in reversed(_git("rev-list", "--first-parent", f"{since}..{until}").split()):
        subject, _, body = _git("log", "-1", "--format=%s%n%b", sha).partition("\n")
        subject = subject.strip()
        # Diff against the first parent, so a merge commit shows the whole PR.
        files = _git("diff-tree", "-r", "--no-commit-id", "--name-only", f"{sha}^1", sha).split()
        commit = Commit(sha, subject, files)
        if PYPROJECT in files:
            commit.pyproject_before = _git_show(f"{sha}^1", PYPROJECT)
            commit.pyproject_after = _git_show(sha, PYPROJECT)
        if repo:
            _attach_pr_from_api(commit, repo)
        else:
            _attach_pr_from_subject(commit, body)
        commits.append(commit)
    return commits


def _attach_pr_from_api(commit: Commit, repo: str) -> None:
    pulls = _gh_json("api", f"repos/{repo}/commits/{commit.sha}/pulls")
    merged = [p for p in pulls if p.get("merged_at") and p.get("base", {}).get("ref") == "main"]
    if merged:
        pr = merged[0]
        commit.pr_number = pr["number"]
        commit.pr_title = pr["title"]
        commit.pr_labels = [label["name"] for label in pr.get("labels", [])]


def _attach_pr_from_subject(commit: Commit, body: str = "") -> None:
    match = SUBJECT_PR_RE.search(commit.subject)
    if not match:
        return
    commit.pr_number = int(match.group(1) or match.group(2))
    if match.group(2):
        # GitHub puts the PR title on the first line of a merge commit's body.
        commit.pr_title = body.strip().splitlines()[0] if body.strip() else commit.subject
    else:
        commit.pr_title = SUBJECT_PR_RE.sub("", commit.subject).strip()


def plan_release(ref: str, repo: str | None) -> dict:
    """Gather the data for ``decide``. Without ``repo``, works offline from git alone."""
    tag = latest_tag(ref)
    existing = set(_git("tag", "--list", "v*").split())
    target = ref
    if repo:
        target = green_commit(ref, tag, repo)
        if target is None:
            return {"release": False, "reason": f"no commit after {tag} has passed CI yet", "latest_tag": tag}
    else:
        target = _git("rev-parse", ref).strip()
    result = decide(tag, existing, read_commits(tag, target, repo))
    result["sha"] = target
    return result


# Pull request summary


def pr_summary(files: list[str], pyproject_before: str | None, pyproject_after: str | None, labels: list[str]) -> str:
    commit = Commit("0" * 40, "", files, pyproject_before, pyproject_after)
    if not commit_ships(commit):
        return "**Release:** no release. This PR doesn't change the published package."
    if HOLD_LABEL in labels:
        return (
            "**Release:** in the next nightly patch after a maintainer approves it, because of the "
            f"`{HOLD_LABEL}` label. The PR title is its release note."
        )
    return "**Release:** in tonight's patch. The PR title is its release note."


# Command line


def _write_github_output(result: dict) -> None:
    path = os.environ.get("GITHUB_OUTPUT")
    if not path:
        return
    with open(path, "a", encoding="utf-8") as out:
        out.write(f"release={'true' if result['release'] else 'false'}\n")
        for key in ("tag", "sha", "environment"):
            if key in result:
                out.write(f"{key}={result[key]}\n")


def _write_step_summary(text: str) -> None:
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if path:
        with open(path, "a", encoding="utf-8") as out:
            out.write(f"```text\n{text.rstrip()}\n```\n")


def _preview_text(result: dict) -> str:
    if not result["release"]:
        return f"No release: {result['reason']}.\n"
    lines = [f"Next release: {result['tag']} (after {result['latest_tag']})"]
    if result["held_by"]:
        lines.append(f"Held for approval by {', '.join(result['held_by'])}")
    lines += ["", result["message"]]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)

    p_next = sub.add_parser("next", help="decide tonight's release, as JSON")
    p_next.add_argument("--ref", default="HEAD")
    p_next.add_argument("--repo", required=True, help="owner/name, for the GitHub API")

    p_preview = sub.add_parser("preview", help="next, as text, offline")
    p_preview.add_argument("--ref", default="HEAD")

    p_notes = sub.add_parser("notes", help="GitHub Release body for a tag")
    p_notes.add_argument("tag")
    p_notes.add_argument("--tag-message-file", type=Path, required=True)
    p_notes.add_argument("--changelog", type=Path, default=Path("CHANGELOG.md"))

    p_pr = sub.add_parser("pr", help="what a pull request would do")
    p_pr.add_argument("--base", required=True)
    p_pr.add_argument("--head", required=True)
    p_pr.add_argument("--labels", default="[]", help="JSON list of label names")

    args = parser.parse_args(argv)
    try:
        if args.command == "next":
            result = plan_release(args.ref, args.repo)
            _write_github_output(result)
            _write_step_summary(_preview_text(result))
            print(json.dumps(result, indent=2))
        elif args.command == "preview":
            print(_preview_text(plan_release(args.ref, None)), end="")
            print("\n(Offline preview: PR labels and CI results aren't checked.)")
        elif args.command == "notes":
            print(
                release_notes(
                    args.tag,
                    args.changelog.read_text(encoding="utf-8"),
                    args.tag_message_file.read_text(encoding="utf-8"),
                ),
                end="",
            )
        elif args.command == "pr":
            base = _git("merge-base", args.base, args.head).strip()
            files = _git("diff", "--name-only", base, args.head).split()
            print(
                pr_summary(files, _git_show(base, PYPROJECT), _git_show(args.head, PYPROJECT), json.loads(args.labels))
            )
    except ReleaseError as exc:
        print(f"release.py: {exc}", file=sys.stderr)
        _write_step_summary(f"Not released: {exc}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
