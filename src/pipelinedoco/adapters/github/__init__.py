"""Turns a tested patch into a branch and a description, and on request into a pull request.

It never merges. A person does that.
"""

import json
import os
import re
import subprocess
import textwrap
import urllib.error
import urllib.request
from base64 import b64encode
from http.client import HTTPException
from typing import Any
from urllib.parse import urlencode

from pipelinedoco.adapters import git, warehouse
from pipelinedoco.core.contracts import (
    Diagnosis,
    Evidence,
    Incident,
    LlmMode,
    Patch,
    PrMode,
    RelationDiff,
    ValidationResult,
)
from pipelinedoco.core.policies.text import mask

TIMEOUT_SECONDS = 30
BASE_BRANCH = "main"
# GitHub refuses descriptions above 65,536 characters.
MAX_TEXT = 1_500
MAX_DIFF = 15_000


def open_pull_request(
    incident: Incident,
    diagnosis: Diagnosis,
    evidence: list[Evidence],
    patch: Patch,
    validation: ValidationResult,
    cost_usd: float,
    llm_mode: LlmMode,
    mode: PrMode,
) -> str:
    """The path of the description in local mode, the address of the pull request in github mode."""
    if validation.status != "passed" or not validation.base_sha:
        raise ValueError("Only a patch that passed validation on a known commit can be opened")
    if mode == "github":
        token, repo = _setting("GITHUB_TOKEN"), _setting("GITHUB_REPO")
        _require_on_github(validation.base_sha, token, repo)

    branch = f"doco/heal-{incident.id[:8]}"
    # A node is a name from dbt. Without other characters it cannot be a link or a mention.
    node = re.sub(r"[^\w.-]", "", mask(incident.failed_node))[:100]
    title = f"Heal {incident.failure_kind.replace('_', ' ')} in {node}"
    # The environment beats the owner's git settings, and a fixed date gives the same commit again.
    who = {
        f"GIT_{role}_{key}": value
        for role in ("AUTHOR", "COMMITTER")
        for key, value in {
            "NAME": "PipelineDoco",
            "EMAIL": "pipelinedoco@localhost",
            "DATE": f"@{int(incident.created_at.timestamp())} +0000",
        }.items()
    }
    with git.patched_worktree(patch.diff, validation.base_sha, branch) as worktree:
        message = f"{title}\n\nIncident {incident.id}"
        _git("-C", str(worktree), "commit", "--quiet", "--no-gpg-sign", "-m", message, env=who)

    body = _description(incident, node, diagnosis, evidence, patch, validation, cost_usd, llm_mode)
    path = warehouse.doco_home() / "prs" / f"{incident.id}.md"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body, encoding="utf-8")
    if mode != "github":
        return str(path)

    _push(branch, token, repo)
    return _request_pull(title, branch, body, token, repo)


def _setting(name: str) -> str:
    value = os.environ.get(name, "")
    # Other characters could change the address, or make an HTTP error quote the token.
    if not re.fullmatch(r"[\w./-]+", value, re.ASCII):
        raise RuntimeError(f"{name} is missing or has characters that do not belong in it")
    return value


def _git(*args: str, env: dict[str, str] | None = None) -> str:
    try:
        process = subprocess.run(  # noqa: S603 - no shell, and callers fix the git command
            ["git", "-c", "core.hooksPath=/dev/null", *args],  # noqa: S607 - git is wherever the machine has it
            cwd=warehouse.REPO,
            env=os.environ | (env or {}),
            capture_output=True,
            timeout=TIMEOUT_SECONDS,
        )
    except subprocess.TimeoutExpired:
        raise RuntimeError(f"git did not finish in {TIMEOUT_SECONDS} seconds") from None
    if process.returncode:
        raise RuntimeError(mask(process.stderr.decode(errors="replace").strip()))
    return process.stdout.decode(errors="replace")


def _require_on_github(sha: str, token: str, repo: str) -> None:
    """Refuse a commit that is not part of main on GitHub: a push would publish the owner's work."""
    ref = f"refs/heads/{BASE_BRANCH}"
    tip = _git_with_login(token, "ls-remote", f"https://github.com/{repo}.git", ref).split("\t")[0]
    try:
        # Also fails when the tip is empty (no such branch) or a commit this repository lacks.
        _git("merge-base", "--is-ancestor", sha, tip)
    except RuntimeError:
        raise RuntimeError(
            f"Commit {sha[:8]} is not known to be part of {BASE_BRANCH} on GitHub, and opening a "
            "pull request would publish it. Push or merge it first, run `git fetch` if it is "
            "already there, or use local mode."
        ) from None


def _push(branch: str, token: str, repo: str) -> None:
    """Push this one branch, without force: a branch that differs on GitHub is an error."""
    ref = f"refs/heads/{branch}"
    url = f"https://github.com/{repo}.git"
    _git_with_login(token, "push", "--quiet", "--no-follow-tags", url, f"{ref}:{ref}")


def _git_with_login(token: str, *args: str) -> str:
    login = b64encode(f"x-access-token:{token}".encode()).decode()
    env = {
        "GIT_CONFIG_COUNT": "1",
        "GIT_CONFIG_KEY_0": "http.https://github.com/.extraHeader",
        "GIT_CONFIG_VALUE_0": f"Authorization: Basic {login}",
        # When the token is refused, fail. Do not ask, and do not use the owner's own login.
        "GIT_TERMINAL_PROMPT": "0",
        "GIT_ASKPASS": "",
    }
    return _git("-c", "credential.helper=", *args, env=env)


def _request_pull(title: str, branch: str, body: str, token: str, repo: str) -> str:
    pulls = f"https://api.github.com/repos/{repo}/pulls"
    new = {"title": title, "head": branch, "base": BASE_BRANCH, "body": body}
    try:
        try:
            return str(_call(pulls, token, json.dumps(new).encode())["html_url"])
        except urllib.error.HTTPError as exc:
            answer = mask(exc.read().decode(errors="replace"))[:1000]
            if exc.code != 422 or "pull request already exists" not in answer:
                raise RuntimeError(f"{exc}: {answer}") from None
        # An earlier run opened it and stopped before it could say so.
        head = f"{repo.split('/')[0]}:{branch}"
        query = urlencode({"head": head, "base": BASE_BRANCH, "state": "open"})
        return str(_call(f"{pulls}?{query}", token)[0]["html_url"])
    # `from None`: a traceback would show the causes, and they are not masked.
    except (OSError, HTTPException, RuntimeError, ValueError, LookupError) as exc:
        raise RuntimeError(mask(f"GitHub did not open the pull request: {exc}")) from None


def _call(url: str, token: str, data: bytes | None = None) -> Any:
    """One request, never repeated. It is a POST when there is data."""
    headers = {"Accept": "application/vnd.github+json", "Content-Type": "application/json"}
    request = urllib.request.Request(url, data, headers)  # noqa: S310 - fixed https address
    # Not among the headers above: urllib would send those on to wherever a redirect points.
    request.add_unredirected_header("Authorization", f"Bearer {token}")
    with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:  # noqa: S310 - as above
        return json.load(response)


def _description(
    incident: Incident,
    node: str,
    diagnosis: Diagnosis,
    evidence: list[Evidence],
    patch: Patch,
    validation: ValidationResult,
    cost_usd: float,
    llm_mode: LlmMode,
) -> str:
    """Markdown for a reviewer. Text from logs, data or a model is only ever inside a fence."""
    problem = incident.failure_kind.replace("_", " ").capitalize()
    cause = textwrap.fill(mask(diagnosis.cause), 90, break_long_words=False, break_on_hyphens=False)
    cited = [
        f"**{item.id}**, from `{item.tool}`\n\n{_fenced(item.content)}"
        for item in evidence
        if item.id in diagnosis.evidence_ids
    ]
    if incident.schema_diff is None:
        columns = "Source columns were not compared, because there was no healthy run before this."
    elif lines := _column_changes(incident.schema_diff):
        columns = (
            f"Source columns that changed since the last healthy run:\n\n{_fenced(lines, 'diff')}"
        )
    else:
        columns = "No source column changed since the last healthy run."
    if validation.metrics_compared:
        numbers = f"{validation.metrics_compared} numbers match the last healthy run."
    else:
        numbers = (
            "**No numbers were compared**, because there was no healthy run to compare with. "
            "Check the results yourself."
        )
    model = (
        "A live model wrote the diagnosis and the change."
        if llm_mode == "live"
        else "This is a mock run: the diagnosis and the change are handwritten test data, "
        "and no model was called."
    )
    parts = [
        f"## What broke\n\n{problem} in `{node}`.",
        _fenced(incident.error_text),
        columns,
        f"## Why\n\nThe agent's explanation, with a confidence of {diagnosis.confidence:.0%}:",
        _fenced(cause),
        "## Evidence it cites",
        *cited,
        "## The change",
        _fenced(patch.diff, "diff", MAX_DIFF),
        f"## Checks\n\n- The dbt build and its tests passed on a copy of the data.\n- {numbers}",
        f"## Cost\n\n${cost_usd:.4f}. {model}",
        "## Before you merge\n\n"
        "The checks compare results only. They cannot tell a repair from a query that lists "
        "the known results.\n\n"
        "- Confirm that the change repairs the logic and has no known results written into it.\n"
        "- Confirm that it fits the cause and the evidence above.",
    ]
    return "\n\n".join(parts) + "\n"


def _column_changes(schema_diff: dict[str, RelationDiff]) -> str:
    lines = []
    for relation, diff in schema_diff.items():
        lines += [f"- {relation}.{name} {kind}" for name, kind in diff.removed.items()]
        lines += [f"+ {relation}.{name} {kind}" for name, kind in diff.added.items()]
        lines += [
            f"! {relation}.{name} {old} -> {new}" for name, (old, new) in diff.type_changed.items()
        ]
    return "\n".join(lines)


def _fenced(text: str, language: str = "", limit: int = MAX_TEXT) -> str:
    """The text as a code block that it cannot close, so it adds no links or mentions."""
    text = mask(text).strip("\n")
    if len(text) > limit:
        text = f"{text[:limit]}\n... trimmed"
    # Longer than any run of backticks in the text.
    fence = "`" * max([3, *(len(run) + 1 for run in re.findall("`+", text))])
    return f"{fence}{language}\n{text}\n{fence}"
