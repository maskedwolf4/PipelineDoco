"""Reading committed files and trying a patch in a worktree, in a temporary repository."""

from __future__ import annotations

import subprocess
from collections.abc import Callable
from pathlib import Path

import pytest

from pipelinedoco.adapters import git, warehouse

STAGING = "pipeline/models/staging/stg_trips.sql"
MART = "pipeline/models/marts/fct_daily_revenue.sql"
SCHEMA = "pipeline/models/staging/schema.yml"
FILES = {
    ".gitignore": ".doco/\n",
    "README.md": "readme\n",
    "pipeline/dbt_project.yml": "name: tiny\n",
    STAGING: "select\n    a,\n    b\nfrom t\n",
    MART: "select 1 as total\n",
    SCHEMA: "models: []\n",
}


def run_git(repo: Path, *args: str) -> str:
    identity = ("-c", "user.name=Test", "-c", "user.email=test@localhost")
    return subprocess.run(
        ["git", *identity, *args], cwd=repo, check=True, capture_output=True, text=True, timeout=30
    ).stdout


@pytest.fixture
def repo(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """One commit on `main`, with DOCO_HOME inside the checkout as in real use."""
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", "/dev/null")
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    root = tmp_path / "repo"
    for name, text in FILES.items():
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(text)
    run_git(root, "init", "--quiet", "--initial-branch=main")
    run_git(root, "add", "--all")
    run_git(root, "commit", "--quiet", "--message=first")
    monkeypatch.setattr(warehouse, "REPO", root)
    monkeypatch.setenv("DOCO_HOME", str(root / ".doco"))
    return root


def make_diff(repo: Path, change: Callable[[], object]) -> str:
    """The diff of a change to the checkout, which is undone again."""
    change()
    run_git(repo, "add", "--all")
    diff = run_git(repo, "diff", "--cached", "--find-renames")
    run_git(repo, "reset", "--quiet", "--hard")
    assert diff
    return diff


def edit_staging(repo: Path) -> str:
    return make_diff(repo, lambda: (repo / STAGING).write_text("select\n    a,\n    c\nfrom t\n"))


def checkout(repo: Path) -> tuple[str, str, dict[str, str]]:
    """Branch, status and files of the checkout, without git's and doco's own folders."""
    files = {
        str(path.relative_to(repo)): path.read_text()
        for path in repo.rglob("*")
        if path.is_file() and path.relative_to(repo).parts[0] not in (".git", ".doco")
    }
    return (
        run_git(repo, "symbolic-ref", "HEAD"),
        run_git(repo, "status", "--porcelain", "--branch"),
        files,
    )


def leftovers(repo: Path) -> tuple[int, list[Path]]:
    """Worktrees git still knows besides the checkout, and folders still on disk."""
    known = run_git(repo, "worktree", "list", "--porcelain").count("worktree ") - 1
    folder = repo / ".doco/worktrees"
    return known, list(folder.iterdir()) if folder.exists() else []


def test_reads_commits_not_the_working_tree(repo: Path) -> None:
    first = git.head_sha()
    assert first == run_git(repo, "rev-parse", "HEAD").strip()
    (repo / STAGING).write_text("select 2\n")
    new_model = "pipeline/models/marts/with space.sql"
    (repo / new_model).write_text("select 3\n")

    assert git.show(STAGING) == FILES[STAGING]
    assert sorted(git.model_files()) == sorted([STAGING, MART, SCHEMA])

    run_git(repo, "add", "--all")
    run_git(repo, "commit", "--quiet", "--message=second")

    assert git.head_sha() != first
    assert git.show(STAGING) == "select 2\n"
    assert git.show(STAGING, first) == FILES[STAGING]
    assert sorted(git.model_files()) == sorted([STAGING, MART, SCHEMA, new_model])
    assert sorted(git.model_files(first)) == sorted([STAGING, MART, SCHEMA])


@pytest.mark.parametrize("fails", [False, True], ids=["body-returns", "body-raises"])
def test_patched_worktree_leaves_checkout_alone(repo: Path, fails: bool) -> None:
    diff = edit_staging(repo)
    # The owner is in the middle of something: one staged edit, one unstaged, one new file.
    (repo / "README.md").write_text("staged\n")
    run_git(repo, "add", "README.md")
    (repo / MART).write_text("select 2 as total\n")
    (repo / "notes.txt").write_text("mine\n")
    before = checkout(repo)

    def body() -> None:
        with git.patched_worktree(diff, git.head_sha()) as worktree:
            assert worktree.parent == repo / ".doco/worktrees"
            assert (worktree / STAGING).read_text() == "select\n    a,\n    c\nfrom t\n"
            assert (worktree / MART).read_text() == FILES[MART]
            (worktree / STAGING).write_text("changed again\n")
            (worktree / "extra.txt").write_text("extra\n")
            assert checkout(repo) == before
            if fails:
                raise RuntimeError("body failed")

    if fails:
        with pytest.raises(RuntimeError, match="body failed"):
            body()
    else:
        body()

    assert checkout(repo) == before
    assert leftovers(repo) == (0, [])
    assert run_git(repo, "branch", "--format=%(refname:short)").split() == ["main"]


def test_patch_is_applied_to_the_given_commit(repo: Path) -> None:
    diff = edit_staging(repo)
    tested = git.head_sha()
    (repo / STAGING).write_text("select 2\n")
    run_git(repo, "commit", "--quiet", "--all", "--message=second")

    with git.patched_worktree(diff, tested) as worktree:
        assert run_git(worktree, "rev-parse", "HEAD").strip() == tested
        assert (worktree / STAGING).read_text() == "select\n    a,\n    c\nfrom t\n"


def test_branch_keeps_its_commit(repo: Path) -> None:
    diff = edit_staging(repo)
    before = checkout(repo)

    for message in ("one", "two"):  # The second time, the branch exists already.
        with git.patched_worktree(diff, git.head_sha(), branch="doco/heal-1") as worktree:
            run_git(worktree, "commit", "--quiet", f"--message={message}")

    log = run_git(repo, "log", "--format=%s", "doco/heal-1").split()
    assert log == ["two", "first"]
    assert run_git(repo, "diff", "--name-only", "main", "doco/heal-1").split() == [STAGING]
    assert checkout(repo) == before
    assert leftovers(repo) == (0, [])


def test_only_a_finished_body_moves_the_branch(repo: Path) -> None:
    """A killed run leaves its worktree behind, which must not block the next run."""
    diff = edit_staging(repo)
    killed = repo / ".doco/worktrees/killed"
    run_git(repo, "worktree", "add", "--quiet", "-b", "doco/heal-1", str(killed))

    with git.patched_worktree(diff, git.head_sha(), branch="doco/heal-1") as worktree:
        run_git(worktree, "commit", "--quiet", "--message=fixed")
        commit = run_git(worktree, "rev-parse", "HEAD").strip()

    assert run_git(repo, "rev-parse", "refs/heads/doco/heal-1").strip() == commit
    assert run_git(repo, "log", "--format=%s", "doco/heal-1").split() == ["fixed", "first"]
    assert leftovers(repo) == (1, [killed])

    with (
        pytest.raises(RuntimeError, match="body failed"),
        git.patched_worktree(diff, git.head_sha(), branch="doco/heal-2") as worktree,
    ):
        run_git(worktree, "commit", "--quiet", "--message=failed")
        raise RuntimeError("body failed")

    branches = run_git(repo, "branch", "--format=%(refname:short)").split()
    assert branches == ["doco/heal-1", "main"]


def test_bad_patch_raises_what_git_said(repo: Path, tmp_path: Path) -> None:
    diff = edit_staging(repo)
    before = checkout(repo)
    outside = "--- /dev/null\n+++ b/../../../../outside.txt\n@@ -0,0 +1 @@\n+escaped\n"
    bad = {
        "patch does not apply": diff.replace("    b", "    not there"),
        "invalid path": outside,
        "No valid patches": "this is not a diff\n",
    }

    for reason, patch in bad.items():
        with (
            pytest.raises(git.PatchError, match=reason),
            git.patched_worktree(patch, git.head_sha()),
        ):
            pytest.fail("the body ran although the patch is bad")

    assert checkout(repo) == before
    assert leftovers(repo) == (0, [])
    assert list(tmp_path.rglob("outside.txt")) == []


def test_owner_hooks_never_run(repo: Path) -> None:
    diff = edit_staging(repo)
    ran = repo.parent / "hook-ran"
    hook = repo / ".git/hooks/post-checkout"
    hook.parent.mkdir(exist_ok=True)
    hook.write_text(f'#!/bin/sh\ntouch "{ran}"\n')
    hook.chmod(0o755)
    run_git(repo, "checkout", "--quiet", "main")
    assert ran.exists(), "the hook does not work, so this test would prove nothing"
    ran.unlink()

    with git.patched_worktree(diff, git.head_sha()):
        pass

    assert not ran.exists()


def test_staged_changes_lists_every_kind_of_change(repo: Path) -> None:
    spaced = "pipeline/models/marts/new modèl.sql"

    def change() -> None:
        (repo / STAGING).write_text("select\n    a,\n    c,\n    d\nfrom t\n")
        (repo / MART).unlink()
        (repo / spaced).write_text("select 1\n")
        (repo / "README.md").chmod(0o755)
        (repo / SCHEMA).unlink()
        (repo / SCHEMA).symlink_to("/etc/hostname")

    with git.patched_worktree(make_diff(repo, change), git.head_sha()) as worktree:
        (worktree / "pipeline/dbt_project.yml").write_text("not staged\n")
        changes = {change.path: change for change in git.staged_changes(worktree)}

    assert changes.keys() == {STAGING, MART, spaced, "README.md", SCHEMA}
    assert changes[STAGING] == git.FileChange("M", "100644", "100644", STAGING, 2, 1)
    assert changes[MART] == git.FileChange("D", "100644", "000000", MART, 0, 1)
    assert changes[spaced] == git.FileChange("A", "000000", "100644", spaced, 1, 0)
    assert changes["README.md"] == git.FileChange("M", "100644", "100755", "README.md", 0, 0)
    assert changes[SCHEMA].new_mode == "120000"


def test_rename_is_never_reported_as_an_edit(repo: Path) -> None:
    """Git reports a rename with two paths, which must not shift the entries after it."""

    def change() -> None:
        (repo / MART).rename(repo / "pipeline/models/marts/renamed.sql")
        (repo / STAGING).write_text("select\n    a,\n    c\nfrom t\n")

    diff = make_diff(repo, change)
    assert "rename to" in diff

    with git.patched_worktree(diff, git.head_sha()) as worktree:
        changes = git.staged_changes(worktree)

    edits = [change for change in changes if change.status == "M"]
    assert edits == [git.FileChange("M", "100644", "100644", STAGING, 1, 1)]
    others = {change.path for change in changes if change.status != "M"}
    assert others
    assert others <= {MART, "pipeline/models/marts/renamed.sql"}


def commit_file(repo: Path, path: str, text: str) -> str:
    (repo / path).write_text(text)
    run_git(repo, "add", "--all")
    run_git(repo, "commit", "--quiet", f"--message=change {path}")
    return git.head_sha()


def refs(repo: Path) -> set[str]:
    return set(run_git(repo, "for-each-ref").splitlines())


def test_delete_heal_branch_touches_no_other_branch(repo: Path) -> None:
    incident_id = "0f8fad5b-d9cb-469f-a165-70867728950e"
    diff = edit_staging(repo)
    # The branch has a commit that is nowhere else, so git would call it "not fully merged".
    with git.patched_worktree(diff, git.head_sha(), branch="doco/heal-0f8fad5b") as worktree:
        run_git(worktree, "commit", "--quiet", "--message=fixed")
    [healed] = [ref for ref in refs(repo) if ref.endswith("refs/heads/doco/heal-0f8fad5b")]
    for other in ("doco/heal-0f8fad5b-mine", "doco/heal-0f8fad5", "doco/heal-7c9e6679", "0f8fad5b"):
        run_git(repo, "branch", other)
    run_git(repo, "tag", "doco/heal-0f8fad5b")
    run_git(repo, "update-ref", "refs/remotes/origin/doco/heal-0f8fad5b", "HEAD")
    before, owner = refs(repo), checkout(repo)

    git.delete_heal_branch(incident_id)

    assert refs(repo) == before - {healed}
    git.delete_heal_branch(incident_id)  # it is gone already
    assert refs(repo) == before - {healed}
    assert checkout(repo) == owner


CODE = ["pipeline/models", "pipeline/dbt_project.yml"]


def test_code_id_follows_only_the_committed_code(repo: Path) -> None:
    first = git.code_id(CODE)
    assert len(first) == 64
    assert int(first, 16)

    commit_file(repo, "README.md", "new text\n")
    (repo / MART).write_text("select 'uncommitted'\n")
    assert git.code_id(CODE) == first

    commit_file(repo, MART, "select 2 as total\n")
    second = git.code_id(CODE)
    commit_file(repo, "pipeline/dbt_project.yml", "name: other\n")
    assert len({first, second, git.code_id(CODE)}) == 3

    commit_file(repo, "pipeline/dbt_project.yml", FILES["pipeline/dbt_project.yml"])
    commit_file(repo, MART, FILES[MART])
    assert git.code_id(CODE) == first


def test_agent_commit_is_stale(repo: Path) -> None:
    measured = git.head_sha()
    assert git.stale_commits(measured, CODE) == 0

    commit_file(repo, MART, "select 2 as total\n")
    assert git.stale_commits(measured, CODE) == 1

    commit_file(repo, "README.md", "new text\n")
    commit_file(repo, "pipeline/dbt_project.yml", "name: other\n")
    assert git.stale_commits(measured, CODE) == 2
    assert git.stale_commits(git.head_sha(), CODE) == 0


def test_docs_commit_is_not_stale(repo: Path) -> None:
    measured = git.head_sha()
    commit_file(repo, "README.md", "new text\n")

    assert git.stale_commits(measured, CODE) == 0


def test_undone_change_is_not_stale(repo: Path) -> None:
    measured = git.head_sha()
    commit_file(repo, MART, "select 2 as total\n")
    commit_file(repo, MART, FILES[MART])

    assert git.stale_commits(measured, CODE) == 0


@pytest.mark.parametrize("sha", ["0" * 40, "not-a-commit", ""], ids=["zeros", "text", "empty"])
def test_unknown_sha_is_an_error(repo: Path, sha: str) -> None:
    with pytest.raises(ValueError):
        git.stale_commits(sha, CODE)


def test_commit_outside_the_history_is_an_error(repo: Path) -> None:
    """Also when its code is the same: nobody can see from here what was measured there."""
    run_git(repo, "checkout", "--quiet", "-b", "side")
    aside = commit_file(repo, "README.md", "only on the side\n")
    run_git(repo, "checkout", "--quiet", "main")

    with pytest.raises(ValueError):
        git.stale_commits(aside, CODE)


def test_uncommitted_lists_every_change_below_the_paths(repo: Path) -> None:
    assert git.uncommitted(CODE) == []
    new = "pipeline/models/marts/new modèl.sql"
    (repo / STAGING).write_text("select 'not staged'\n")
    (repo / SCHEMA).write_text("staged: []\n")
    run_git(repo, "add", SCHEMA)
    (repo / MART).unlink()
    (repo / new).write_text("select 'not tracked'\n")
    (repo / "README.md").write_text("outside\n")
    (repo / "notes.txt").write_text("outside\n")

    assert sorted(git.uncommitted(CODE)) == sorted([STAGING, SCHEMA, MART, new])
    assert git.uncommitted(["pipeline/dbt_project.yml"]) == []
