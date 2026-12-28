"""Hiding secrets in text before it is stored, logged or shown to a model."""

from __future__ import annotations

import pytest

from pipelinedoco.core.policies.text import mask


@pytest.mark.parametrize(
    "name", ["FAKE_API_KEY", "FAKE_TOKEN", "FAKE_SECRET", "FAKE_PASSWORD", "FAKE_KEY_ID"]
)
def test_secret_values_are_hidden_everywhere(monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    monkeypatch.setenv(name, "fake-value.+1")

    masked = mask("before fake-value.+1 middle\n'fake-value.+1' after")

    assert "fake-value.+1" not in masked
    assert masked.startswith("before ")
    assert " middle\n" in masked
    assert masked.endswith(" after")


def test_a_secret_inside_a_longer_one_leaves_no_rest(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FAKE_A_KEY", "fake-abc")
    monkeypatch.setenv("FAKE_B_KEY", "fake-abc-remainder")
    monkeypatch.setenv("FAKE_C_KEY", "fake-abc-remainder-tail")

    masked = mask("x fake-abc-remainder-tail y fake-abc-remainder z")

    assert "remainder" not in masked
    assert "tail" not in masked


def test_only_long_values_of_secret_names_are_hidden(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FAKE_EMPTY_TOKEN", "")
    monkeypatch.setenv("FAKE_SHORT_KEY", "seven77")
    monkeypatch.setenv("FAKE_LIMIT_KEY", "eight888")
    monkeypatch.setenv("FAKE_MODEL_NAME", "ordinary-value")

    assert mask("seven77 ordinary-value") == "seven77 ordinary-value"
    assert "eight888" not in mask("a eight888 b")


@pytest.mark.parametrize(
    ("url", "secrets", "kept"),
    [
        ("postgresql://doco:fake-pass@localhost:5432/db", ["fake-pass"], "localhost:5432/db"),
        ("https://fake-token@github.example/a/b.git", ["fake-token"], "github.example/a/b.git"),
        ("redis://:fake-pass@cache:6379/0", ["fake-pass"], "cache:6379/0"),
        ("postgresql://doco:fake@pass@db/x", ["fake@", "pass"], "db/x"),
    ],
    ids=["password", "token", "no-user", "at-sign-in-password"],
)
def test_credentials_in_urls_are_hidden(url: str, secrets: list[str], kept: str) -> None:
    masked = mask(f"could not reach {url} in time")

    assert [secret for secret in secrets if secret in masked] == []
    assert masked.startswith("could not reach ")
    assert masked.endswith(f"{kept} in time")


def test_ordinary_text_is_unchanged() -> None:
    text = (
        'Binder Error: Referenced column "fare_amount" not found\nLINE 10: cast(t.fare_amount)\n'
        "see https://docs.example/page?user=a@b.example or write to a@b.example"
    )
    assert mask(text) == text
