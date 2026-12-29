"""Reads committed files and tries a patch in a worktree, never in the owner's checkout."""

import hashlib
import subprocess
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

from pipelinedoco.adapters import warehouse
from pipelinedoco.core.contracts import FileChange as FileChange  # callers use git.FileChange

TIMEOUT_SECONDS = 30


class PatchError(RuntimeError):
    """The patch is at fault, not git or the repository."""


def _git(*args: str, stdin: str = "") -> str:
    process = subprocess.run(  # noqa: S603 - no shell, and callers fix the git command
        ["git", "-c", "core.hooksPath=/dev/null", *args],  # noqa: S607 - git is wherever the machine has it
        cwd=warehouse.REPO,
        # Bytes, because text mode would change line endings.
        input=stdin.encode(errors="replace"),
        capture_output=True,
        timeout=TIMEOUT_SECONDS,
    )
    if process.returncode:
        raise RuntimeError(process.stderr.decode(errors="replace").strip())
    return process.stdout.decode(errors="replace")


def head_sha() -> str:
    return _git("rev-parse", "HEAD").strip()


def show(path: str, sha: str = "HEAD") -> str:
    """A committed file."""
    return _git("cat-file", "blob", f"{sha}:{path}")


def model_files(sha: str = "HEAD") -> list[str]:
    """Paths of all committed files under pipeline/models/."""
    listing = _git("ls-tree", "-r", "-z", "--name-only", sha, "--", "pipeline/models/")
    return listing.split("\0")[:-1]


@contextmanager
def patched_worktree(diff: str, sha: str, branch: str | None = None) -> Iterator[Path]:
    """A temporary checkout of `sha` with the patch staged.

    When the body ends without an error, `branch` points at the last commit made in it.
    """
    # shortcut: a killed run leaves its folder here, remove old ones if they start to pile up
    worktree = warehouse.doco_home().absolute() / "worktrees" / uuid4().hex
    # Never on the branch itself: git would then refuse it to every run after a killed one.
    _git("worktree", "add", "--quiet", "--detach", str(worktree), sha)
    try:
        try:
            _git("-C", str(worktree), "apply", "--index", stdin=diff)
        except RuntimeError as exc:
            raise PatchError(str(exc)) from exc
        yield worktree
        if branch:
            commit = _git("-C", str(worktree), "rev-parse", "HEAD").strip()
            _git("update-ref", f"refs/heads/{branch}", commit)
    finally:
        _git("worktree", "remove", "--force", str(worktree))


def staged_changes(worktree: Path) -> list[FileChange]:
    """What is staged in the worktree, as git sees it."""
    # diff-index and not diff: the owner's diff settings do not affect it.
    output = _git(
        *("-C", str(worktree), "diff-index", "--cached", "--no-renames"),
        *("--raw", "--numstat", "-z", "HEAD"),
    )
    # First ":<old mode> <new mode> <sha> <sha> <status>" NUL "<path>" NUL for every file,
    # then "<added> TAB <removed> TAB <path>" NUL for every file.
    fields = iter(output.split("\0")[:-1])
    raw = {}
    changes = []
    for field in fields:
        if field.startswith(":"):
            raw[next(fields)] = field[1:].split()
            continue
        added, removed, path = field.split("\t", 2)
        if added == "-":
            raise PatchError(f"{path} is a binary file, only text can be patched")
        old_mode, new_mode, _, _, status = raw[path]
        changes.append(FileChange(status, old_mode, new_mode, path, int(added), int(removed)))
    return changes


def delete_heal_branch(incident_id: str) -> None:
    """Delete the local branch of this incident's fix. Does nothing when there is none."""
    # Not `git branch -D`, which fails when the branch is absent.
    _git("update-ref", "-d", f"refs/heads/doco/heal-{incident_id[:8]}")


def code_id(paths: Sequence[str]) -> str:
    """The same for two commits when everything under `paths` is the same."""
    return hashlib.sha256(_git("ls-tree", "-r", "HEAD", "--", *paths).encode()).hexdigest()


def stale_commits(sha: str, paths: Sequence[str]) -> int:
    """How many commits since `sha` changed `paths`, or 0 when the code is the same again."""
    try:
        _git("merge-base", "--is-ancestor", sha, "HEAD")
    except RuntimeError as exc:
        raise ValueError(f"{sha!r} is not a commit in the history of HEAD") from exc
    if not _git("diff-tree", "-r", "--name-only", sha, "HEAD", "--", *paths):
        return 0
    # At least 1: git counts no commit when a merge dropped a change that `sha` had.
    return max(1, int(_git("rev-list", "--count", f"{sha}..HEAD", "--", *paths)))


def uncommitted(paths: Sequence[str]) -> list[str]:
    """Files under `paths` that differ from HEAD, untracked ones included."""
    status = _git(
        *("status", "--porcelain", "-z", "--no-renames", "--untracked-files=all", "--", *paths)
    )
    return [entry[3:] for entry in status.split("\0")[:-1]]  # "<XY> <path>"
