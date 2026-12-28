"""Opening a pull request from a temporary repository, with a local one in place of GitHub."""

from __future__ import annotations

import base64
import io
import json
import re
import shutil
import subprocess
import traceback
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable
from datetime import UTC, datetime
from email.message import Message
from pathlib import Path
from typing import Any

import pytest
from conftest import FAKE_SECRET
from test_git_adapter import (  # noqa: F401 - pytest needs the fixture's name here
    FILES,
    STAGING,
    checkout,
    edit_staging,
    leftovers,
    make_diff,
    repo,
    run_git,
)

from pipelinedoco.adapters import git, github
from pipelinedoco.core.contracts import (
    Diagnosis,
    Evidence,
    FailureKind,
    Incident,
    Patch,
    RelationDiff,
    ValidationResult,
)

INCIDENT_ID = "0f8fad5b-d9cb-469f-a165-70867728950e"
BRANCH = "doco/heal-0f8fad5b"
TOKEN = "fake-github-token-93be"
PULL_URL = "https://github.com/fake-owner/fake-repo/pull/7"


class Opener:
    """The arguments of one call. A test changes what it is about."""

    def __init__(self, root: Path) -> None:
        self.repo = root
        self.incident = Incident(
            id=INCIDENT_ID,
            run_id="run-2",
            failure_kind=FailureKind.MODEL_ERROR,
            failed_node="stg_trips",
            error_text="Binder Error: b was not found",
            schema_diff={"raw.t": RelationDiff(added={"c": "DOUBLE"}, removed={"b": "DOUBLE"})},
            created_at=datetime(2024, 2, 1, 6, 0, tzinfo=UTC),
        )
        self.diagnosis = Diagnosis(
            cause="The query asks for b",
            evidence_ids=["E1", "E3"],
            confidence=0.8,
            fix_in_code=True,
        )
        self.evidence = [
            Evidence(id="E1", tool="get_run_log", content="the log names b"),
            Evidence(id="E2", tool="get_lineage", content="nobody cited this"),
            Evidence(id="E3", tool="get_schema_diff", content="c is new"),
        ]
        self.patch = Patch(diff=edit_staging(root))
        self.validation = ValidationResult(
            status="passed", metrics_compared=62, base_sha=git.head_sha()
        )
        self.llm_mode: Any = "live"

    def open(self, mode: Any = "local") -> str:
        return github.open_pull_request(
            self.incident,
            self.diagnosis,
            self.evidence,
            self.patch,
            self.validation,
            cost_usd=0.0123,
            llm_mode=self.llm_mode,
            mode=mode,
        )

    def branches(self) -> list[str]:
        return run_git(self.repo, "branch", "--format=%(refname:short)").split()


class RecordedProcess(subprocess.Popen):  # type: ignore[type-arg]
    def __init__(self, args: Any, *rest: Any, **kwargs: Any) -> None:
        self.command = [str(arg) for arg in args]
        self.environment = kwargs.get("env") or {}
        super().__init__(args, *rest, **kwargs)

    def communicate(self, input: Any = None, timeout: float | None = None) -> Any:
        assert timeout, f"{self.command} may run forever"
        return super().communicate(input, timeout)


@pytest.fixture
def commands(monkeypatch: pytest.MonkeyPatch) -> list[RecordedProcess]:
    """Every process started from now on."""
    started: list[RecordedProcess] = []

    class Recording(RecordedProcess):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            started.append(self)
            super().__init__(*args, **kwargs)

    monkeypatch.setattr(subprocess, "Popen", Recording)
    return started


class GitHub:
    """The API. It keeps the requests and answers as the test says."""

    def __init__(self, remote: Path) -> None:
        self.remote = remote
        self.requests: list[tuple[urllib.request.Request, float | None]] = []
        self.branch_when_asked = ""
        self.answer: Callable[[], object] = lambda: io.BytesIO(
            json.dumps({"number": 7, "html_url": PULL_URL}).encode()
        )

    def open(self, opener: object, request: Any, data: object = None, timeout: Any = None) -> Any:
        assert isinstance(request, urllib.request.Request)
        self.requests.append((request, timeout))
        self.branch_when_asked = run_git(self.remote, "for-each-ref", f"refs/heads/{BRANCH}")
        return self.answer()


@pytest.fixture
def opener(repo: Path, monkeypatch: pytest.MonkeyPatch) -> Opener:  # noqa: F811
    """A tested patch, a newer commit on main, and an owner in the middle of something."""
    ready = Opener(repo)
    (repo / "README.md").write_text("newer\n")
    run_git(repo, "commit", "--quiet", "--all", "--message=newer")
    (repo / "README.md").write_text("staged\n")
    run_git(repo, "add", "README.md")
    (repo / STAGING).write_text("select 'unfinished'\n")
    (repo / "notes.txt").write_text("mine\n")

    # The owner signs commits and has hooks. Neither may matter, or run.
    run_git(repo, "config", "commit.gpgsign", "true")
    run_git(repo, "config", "gpg.program", "false")
    for name in ("pre-commit", "commit-msg", "post-commit", "pre-push"):
        hook = repo / ".git/hooks" / name
        hook.parent.mkdir(exist_ok=True)
        hook.write_text(f'#!/bin/sh\ntouch "{repo.parent}/hook-ran"\nexit 1\n')
        hook.chmod(0o755)

    for name in ("GITHUB_TOKEN", "GITHUB_REPO"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("GIT_ALLOW_PROTOCOL", "file")
    monkeypatch.setattr(
        urllib.request.OpenerDirector, "open", lambda *a, **k: pytest.fail("no network in tests")
    )
    return ready


@pytest.fixture
def fake_github(opener: Opener, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> GitHub:
    remote = tmp_path / "remote.git"
    run_git(tmp_path, "clone", "--quiet", "--bare", str(opener.repo), str(remote))
    # Git itself sends the real address to the local folder.
    address = "https://github.com/fake-owner/fake-repo.git"
    run_git(opener.repo, "config", f"url.{remote}.insteadOf", address)
    monkeypatch.setenv("GITHUB_TOKEN", TOKEN)
    monkeypatch.setenv("GITHUB_REPO", "fake-owner/fake-repo")
    fake = GitHub(remote)
    monkeypatch.setattr(urllib.request.OpenerDirector, "open", lambda *a, **k: fake.open(*a, **k))
    return fake


def owner_state(root: Path) -> tuple[object, ...]:
    settings = (root / ".git/config").read_bytes()
    return *checkout(root), run_git(root, "rev-parse", "main"), settings


def test_local_mode_never_touches_the_checkout(
    opener: Opener, commands: list[RecordedProcess]
) -> None:
    before = owner_state(opener.repo)

    path = opener.open()

    assert path == str(opener.repo / ".doco/prs" / f"{INCIDENT_ID}.md")
    assert Path(path).read_text().strip()
    assert all("push" not in process.command for process in commands)
    assert owner_state(opener.repo) == before
    assert leftovers(opener.repo) == (0, [])
    assert not (opener.repo.parent / "hook-ran").exists()


def test_branch_has_exactly_the_patch(opener: Opener) -> None:
    opener.open()

    base = opener.validation.base_sha
    assert base != git.head_sha()  # main moved on after the test
    assert opener.branches() == [BRANCH, "main"]
    assert run_git(opener.repo, "rev-list", f"{BRANCH}^@").split() == [base]
    assert run_git(opener.repo, "diff", str(base), BRANCH) == opener.patch.diff
    author = run_git(opener.repo, "log", "-1", "--format=%an <%ae> %cn <%ce>", BRANCH).strip()
    assert author == " ".join(["PipelineDoco <pipelinedoco@localhost>"] * 2)


@pytest.mark.parametrize("mode", ["local", "github"])
@pytest.mark.parametrize(
    "validation",
    [
        {"status": "failed", "stage": "metrics", "errors": ["expected 1, got 2"]},
        {"status": "not_run"},
        {"status": "passed", "base_sha": None},
    ],
    ids=["failed", "not-run", "unknown-commit"],
)
def test_unvalidated_patch_is_refused(
    opener: Opener, fake_github: GitHub, mode: str, validation: dict[str, Any]
) -> None:
    opener.validation = ValidationResult.model_validate(
        {"base_sha": opener.validation.base_sha} | validation
    )

    with pytest.raises(ValueError):
        opener.open(mode)

    assert opener.branches() == ["main"]
    assert not (opener.repo / ".doco/prs").exists()
    assert fake_github.requests == []


def test_patch_that_does_not_apply_opens_nothing(opener: Opener, fake_github: GitHub) -> None:
    opener.patch = Patch(diff=opener.patch.diff.replace("    b", "    not there"))

    with pytest.raises(git.PatchError):
        opener.open("github")

    assert opener.branches() == ["main"]
    assert run_git(fake_github.remote, "branch", "--format=%(refname:short)").split() == ["main"]
    assert fake_github.requests == []


def test_description_says_what_a_reviewer_needs(opener: Opener) -> None:
    text = Path(opener.open()).read_text()

    assert "stg_trips" in text  # what broke
    assert "Binder Error: b was not found" in text
    assert "The query asks for b" in text
    for cited in ("E1", "get_run_log", "the log names b", "E3", "get_schema_diff", "c is new"):
        assert cited in text  # the evidence
    assert "nobody cited this" not in text
    assert "raw.t" in text and "DOUBLE" in text
    assert STAGING in text  # the change
    assert "-    b" in text and "+    c" in text
    assert "passed" in text  # the test results
    assert re.search(r"\b62\b", text)
    assert "0.0123" in text


def test_description_without_a_comparison_says_so(opener: Opener) -> None:
    with_numbers = Path(opener.open()).read_text().lower()
    opener.validation = opener.validation.model_copy(update={"metrics_compared": 0})

    assert "no healthy run" not in with_numbers
    assert "no healthy run" in Path(opener.open()).read_text().lower()


@pytest.mark.parametrize(("mode", "other"), [("mock", "live"), ("live", "mock")])
def test_description_says_whether_a_model_was_called(opener: Opener, mode: str, other: str) -> None:
    opener.llm_mode = mode
    text = Path(opener.open()).read_text().lower()
    assert re.search(rf"\b{mode}\b", text)
    assert not re.search(rf"\b{other}\b", text)


def outside_fences(text: str) -> str:
    """The lines that GitHub reads as Markdown, by the CommonMark rules for code fences."""
    outside, fence = [], ""
    for line in re.split(r"\r\n|\r|\n", text):
        if fence:
            if re.fullmatch(rf" {{0,3}}{fence[0]}{{{len(fence)},}}[ \t]*", line):
                fence = ""
        elif opening := re.match(r" {0,3}(?:(`{3,})[^`]*$|(~{3,}))", line):
            fence = opening[1] or opening[2]
        else:
            outside.append(line)
    return "\n".join(outside)


@pytest.mark.parametrize(
    "escape",
    ["```\n", "`" * 12 + "\n", "~~~~\n", "   ```  \n", "x\r```\r", "</details>\n\n", ""],
    ids=["fence", "long-fence", "tildes", "indented", "carriage-return", "html", "plain"],
)
def test_log_text_cannot_break_out_of_its_fence(
    opener: Opener,
    fake_github: GitHub,
    repo: Path,  # noqa: F811
    escape: str,
) -> None:
    hostile = f"{escape}@octocat closes #1 <img src=x> [link](https://example.com) ```"
    # In a diff, an unchanged line starts with a space, and an indented fence is a fence.
    shutil.rmtree(repo / ".git/hooks")
    run_git(repo, "config", "commit.gpgsign", "false")
    run_git(repo, "reset", "--quiet", "--hard")
    (repo / STAGING).write_text(f"{FILES[STAGING]}/*\n{hostile}\n*/\n", newline="")
    run_git(repo, "commit", "--quiet", "--all", "--message=hostile")
    run_git(repo, "push", "--quiet", str(fake_github.remote), "main")
    diff = f"--- a/{STAGING}\n+++ b/{STAGING}\n@@ -1,7 +1,7 @@\n select\n     a,\n-    b\n+    c\n"
    rest = (repo / STAGING).read_bytes().decode().split("\n")[3:-1]
    diff = diff.replace("1,7", f"1,{3 + len(rest)}") + "".join(f" {line}\n" for line in rest)
    opener.patch = Patch(diff=diff)
    opener.validation = opener.validation.model_copy(update={"base_sha": git.head_sha()})
    opener.diagnosis = opener.diagnosis.model_copy(update={"cause": f"Because {hostile}"})
    opener.evidence[0] = opener.evidence[0].model_copy(update={"content": f"Log {hostile}"})
    opener.incident = opener.incident.model_copy(
        update={
            "error_text": f"Error {hostile}",
            "schema_diff": {"raw.t": RelationDiff(added={hostile: "DOUBLE"})},
        }
    )

    opener.open("github")

    [(request, _)] = fake_github.requests
    sent = json.loads(request.data)  # type: ignore[arg-type]
    assert sent["body"].count("@octocat") >= 5  # shown, but only as code
    outside = outside_fences(sent["body"])
    message = run_git(repo, "log", "-1", "--format=%B", BRANCH)
    for text in (outside, sent["title"], message):
        assert text.strip()
        for part in ("octocat", "#1", "<img", "example.com"):
            assert part not in text


def test_description_hides_secrets(opener: Opener, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FAKE_API_KEY", FAKE_SECRET)
    opener.diagnosis = opener.diagnosis.model_copy(update={"cause": f"cause {FAKE_SECRET}"})
    opener.incident = opener.incident.model_copy(
        update={
            "error_text": f"error {FAKE_SECRET}",
            "schema_diff": {"raw.t": RelationDiff(added={FAKE_SECRET: "DOUBLE"})},
        }
    )

    text = Path(opener.open()).read_text()

    assert "cause ***" in text and "error ***" in text
    assert FAKE_SECRET not in text


def test_long_text_is_trimmed_in_the_description_only(opener: Opener) -> None:
    long_query = "select\n" + "".join(f"    column_{n},\n" for n in range(2000)) + "    a\nfrom t\n"
    run_git(opener.repo, "reset", "--quiet", "--hard")  # only the query belongs in the diff
    (opener.repo / "notes.txt").unlink()
    diff = make_diff(opener.repo, lambda: (opener.repo / STAGING).write_text(long_query))
    opener.patch = Patch(diff=diff)
    log = "".join(f"log line {n}\n" for n in range(2000))
    opener.incident = opener.incident.model_copy(update={"error_text": log})

    text = Path(opener.open()).read_text()

    assert "log line 0\n" in text and "log line 1999" not in text
    assert "column_0," in text and "column_1999" not in text
    assert text.count("... trimmed") == 2
    assert len(text) < 65_536  # GitHub refuses more
    assert run_git(opener.repo, "diff", str(opener.validation.base_sha), BRANCH) == diff


def everything_shown(error: BaseException) -> str:
    """What a crash prints: the message, its causes and their messages."""
    return "".join(traceback.format_exception(error)) + repr(error)


def test_github_mode_sends_one_request_and_hides_the_token(
    opener: Opener,
    fake_github: GitHub,
    commands: list[RecordedProcess],
    tmp_path: Path,
    capfd: pytest.CaptureFixture[str],
) -> None:
    run_git(opener.repo, "branch", "private")
    before = owner_state(opener.repo)
    main = run_git(fake_github.remote, "rev-parse", "main")

    assert opener.open("github") == PULL_URL

    [(request, timeout)] = fake_github.requests  # one: nothing merges it or turns that on
    assert request.get_method() == "POST"
    assert request.full_url == "https://api.github.com/repos/fake-owner/fake-repo/pulls"
    assert timeout == 30
    assert TOKEN in str(request.get_header("Authorization"))
    sent = json.loads(request.data)  # type: ignore[arg-type]
    assert (sent["base"], sent["head"]) == ("main", BRANCH)
    assert sent.keys() <= {"title", "head", "base", "body", "draft", "maintainer_can_modify"}
    assert sent["title"].strip() and "\n" not in sent["title"]
    description = opener.repo / ".doco/prs" / f"{INCIDENT_ID}.md"
    assert sent["body"].strip() == description.read_text().strip()

    # The branch was there before the request, and it is the only thing that was pushed.
    commit = run_git(opener.repo, "rev-parse", BRANCH)
    assert commit.strip() in fake_github.branch_when_asked
    assert run_git(fake_github.remote, "rev-parse", BRANCH) == commit
    assert run_git(fake_github.remote, "rev-parse", "main") == main
    refs = run_git(fake_github.remote, "for-each-ref", "--format=%(refname)").split()
    assert refs == [f"refs/heads/{BRANCH}", "refs/heads/main"]
    assert owner_state(opener.repo) == before
    assert leftovers(opener.repo) == (0, [])
    assert not (opener.repo.parent / "hook-ran").exists()

    # Git gets the token from its environment, in the form that GitHub accepts from git.
    [push] = [process for process in commands if "push" in process.command]
    count = int(push.environment["GIT_CONFIG_COUNT"])
    settings = {
        push.environment[f"GIT_CONFIG_KEY_{n}"].lower(): push.environment[f"GIT_CONFIG_VALUE_{n}"]
        for n in range(count)
    }
    [header] = [value for key, value in settings.items() if key.endswith("extraheader")]
    scheme, _, encoded = header.partition(": ")[2].partition(" ")
    assert (header.partition(":")[0].lower(), scheme.lower()) == ("authorization", "basic")
    assert base64.b64decode(encoded).decode() == f"x-access-token:{TOKEN}"

    shown = "\n".join([*(" ".join(process.command) for process in commands), *capfd.readouterr()])
    files = b"\n".join(path.read_bytes() for path in tmp_path.rglob("*") if path.is_file())
    for secret in (TOKEN, encoded):
        assert secret not in shown
        assert secret.encode() not in files


def test_failed_push_asks_for_nothing_and_hides_the_token(
    opener: Opener, fake_github: GitHub
) -> None:
    hook = fake_github.remote / "hooks/pre-receive"
    hook.parent.mkdir(exist_ok=True)
    hook.write_text('#!/bin/sh\necho "denied for $GITHUB_TOKEN" >&2\nexit 1\n')
    hook.chmod(0o755)

    with pytest.raises(RuntimeError, match="denied for") as error:
        opener.open("github")

    assert TOKEN not in everything_shown(error.value)
    assert fake_github.requests == []
    assert leftovers(opener.repo) == (0, [])


def refuse_request() -> object:
    body = io.BytesIO(json.dumps({"message": f"Bad credentials {TOKEN}"}).encode())
    raise urllib.error.HTTPError("https://api.github.com", 422, f"no {TOKEN}", Message(), body)


def drop_connection() -> object:
    raise urllib.error.URLError(f"timed out {TOKEN}")


@pytest.mark.parametrize(
    ("answer", "reason"), [(refuse_request, "422"), (drop_connection, "timed out")]
)
def test_failed_request_is_not_repeated_and_hides_the_token(
    opener: Opener, fake_github: GitHub, answer: Callable[[], object], reason: str
) -> None:
    fake_github.answer = answer

    with pytest.raises(RuntimeError, match=reason) as error:
        opener.open("github")

    assert TOKEN not in everything_shown(error.value)
    assert len(fake_github.requests) == 1  # a second one could open a second pull request


def test_opening_twice_finds_the_pull_request_that_exists(
    opener: Opener, fake_github: GitHub
) -> None:
    assert opener.open("github") == PULL_URL
    commit = run_git(fake_github.remote, "rev-parse", BRANCH)
    dates = run_git(opener.repo, "log", "-1", "--format=%at %ct", BRANCH).split()
    assert dates == [str(int(opener.incident.created_at.timestamp()))] * 2

    def answer() -> object:
        if fake_github.requests[-1][0].get_method() == "GET":
            return io.BytesIO(json.dumps([{"number": 7, "html_url": PULL_URL}]).encode())
        reason = f"A pull request already exists for fake-owner:{BRANCH}."
        body = {"message": "Validation Failed", "errors": [{"message": reason}]}
        raise urllib.error.HTTPError(
            "https://api.github.com", 422, "", Message(), io.BytesIO(json.dumps(body).encode())
        )

    fake_github.answer = answer
    fake_github.requests.clear()

    assert opener.open("github") == PULL_URL

    assert run_git(fake_github.remote, "rev-parse", BRANCH) == commit
    [(post, _), (lookup, timeout)] = fake_github.requests
    assert (post.get_method(), lookup.get_method(), timeout) == ("POST", "GET", 30)
    address, _, query = lookup.full_url.partition("?")
    assert address == "https://api.github.com/repos/fake-owner/fake-repo/pulls"
    assert urllib.parse.parse_qs(query)["head"] == [f"fake-owner:{BRANCH}"]
    assert TOKEN not in lookup.full_url


def test_different_patch_never_replaces_a_pushed_branch(
    opener: Opener, fake_github: GitHub, commands: list[RecordedProcess]
) -> None:
    opener.open("github")
    pushed = run_git(fake_github.remote, "rev-parse", BRANCH)
    fake_github.requests.clear()
    opener.patch = Patch(diff=opener.patch.diff.replace("+    c", "+    other"))

    with pytest.raises(RuntimeError, match="rejected"):
        opener.open("github")

    assert run_git(fake_github.remote, "rev-parse", BRANCH) == pushed
    assert fake_github.requests == []
    for process in commands:
        if "push" in process.command:
            assert not any(arg.startswith(("-f", "--force", "+")) for arg in process.command)


def newer_commit(root: Path) -> str:
    """A commit on top of main that no branch has yet."""
    return run_git(root, "commit-tree", "main^{tree}", "-p", "main", "-m", "newer").strip()


@pytest.mark.parametrize("case", ["unpushed", "unknown-main", "no-main"])
def test_base_that_is_not_on_github_is_refused(
    opener: Opener,
    fake_github: GitHub,
    commands: list[RecordedProcess],
    tmp_path: Path,
    capfd: pytest.CaptureFixture[str],
    case: str,
) -> None:
    if case == "unpushed":
        base = newer_commit(opener.repo)
        opener.validation = opener.validation.model_copy(update={"base_sha": base})
    elif case == "unknown-main":
        newer = newer_commit(fake_github.remote)
        run_git(fake_github.remote, "update-ref", "refs/heads/main", newer)
    else:
        run_git(fake_github.remote, "update-ref", "-d", "refs/heads/main")
    refs = run_git(fake_github.remote, "for-each-ref")

    with pytest.raises(RuntimeError, match=r"(?i)push or merge.*fetch.*local mode") as error:
        opener.open("github")

    assert run_git(fake_github.remote, "for-each-ref") == refs
    assert all("push" not in process.command for process in commands)
    assert fake_github.requests == []
    assert opener.branches() == ["main"]
    assert not (opener.repo / ".doco/prs").exists()

    encoded = base64.b64encode(f"x-access-token:{TOKEN}".encode()).decode()
    [asked] = [process for process in commands if "ls-remote" in process.command]
    assert any(encoded in value for value in asked.environment.values())
    argv = [" ".join(process.command) for process in commands]
    shown = "\n".join([everything_shown(error.value), *argv, *capfd.readouterr()])
    files = b"\n".join(path.read_bytes() for path in tmp_path.rglob("*") if path.is_file())
    for secret in (TOKEN, encoded):
        assert secret not in shown
        assert secret.encode() not in files

    # Local mode publishes nothing, so it does not ask.
    commands.clear()
    opener.open("local")
    assert all("ls-remote" not in process.command for process in commands)


@pytest.mark.parametrize("case", ["newest", "main-moved-ahead"])
def test_base_that_is_on_github_goes_through(
    opener: Opener, fake_github: GitHub, case: str
) -> None:
    opener.validation = opener.validation.model_copy(update={"base_sha": git.head_sha()})
    if case == "main-moved-ahead":
        newer = newer_commit(fake_github.remote)
        run_git(fake_github.remote, "update-ref", "refs/heads/main", newer)
        run_git(opener.repo, "fetch", "--quiet", str(fake_github.remote), "main")

    assert opener.open("github") == PULL_URL


def test_failed_question_about_main_hides_the_token(opener: Opener, fake_github: GitHub) -> None:
    fake_github.remote.rename(fake_github.remote.with_name("gone.git"))

    with pytest.raises(RuntimeError, match="does not") as error:
        opener.open("github")

    assert TOKEN not in everything_shown(error.value)
    assert fake_github.requests == []
    assert opener.branches() == ["main"]


@pytest.mark.parametrize("name", ["GITHUB_TOKEN", "GITHUB_REPO"])
@pytest.mark.parametrize("value", [None, ""])
def test_missing_setting_stops_before_anything_happens(
    opener: Opener,
    fake_github: GitHub,
    monkeypatch: pytest.MonkeyPatch,
    name: str,
    value: str | None,
) -> None:
    monkeypatch.delenv(name) if value is None else monkeypatch.setenv(name, value)

    with pytest.raises(RuntimeError, match=name):
        opener.open("github")

    assert opener.branches() == ["main"]
    assert fake_github.requests == []
