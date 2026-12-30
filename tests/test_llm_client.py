"""The LLM client with the network replaced below the real groq and boto3 libraries."""

from __future__ import annotations

import json
import math
import socket
import sys
import time
import traceback
from collections.abc import Callable, Iterator
from contextlib import contextmanager, nullcontext
from types import SimpleNamespace

import httpx
import psycopg
import pytest
from botocore.awsrequest import AWSPreparedRequest, AWSResponse
from botocore.httpsession import URLLib3Session
from pydantic import BaseModel, ConfigDict

from pipelinedoco.adapters import postgres
from pipelinedoco.adapters.llm import client, tracing
from pipelinedoco.core.contracts import Diagnosis

INCIDENT = "0f8fad5b-d9cb-469f-a165-70867728950e"
OTHER_INCIDENT = "7c9e6679-7425-40de-944b-e07fc1f90ae7"
TRACE_ID = INCIDENT.replace("-", "")
MAX_OUTPUT_TOKENS = 3000
SYSTEM, USER = "s" * 1000, "u" * 2000

GROQ_KEY = "fake-groq-key-5d21"
AWS_SECRET = "fake-aws-secret-88c0"
ENV = {
    "LLM_MODE": "live",
    "LLM_PRIMARY_PROVIDER": "groq",
    "LLM_PRIMARY_MODEL": "fake-primary",
    "LLM_FALLBACK_PROVIDER": "bedrock",
    "LLM_PRIMARY_INPUT_USD_PER_MTOK": "1.0",
    "LLM_PRIMARY_OUTPUT_USD_PER_MTOK": "10.0",
    "MAX_COST_PER_INCIDENT_USD": "0.10",
    "DAILY_LLM_BUDGET_USD": "1.00",
    "GROQ_API_KEY": GROQ_KEY,
    "AWS_ACCESS_KEY_ID": "fake-aws-id-41aa",
    "AWS_SECRET_ACCESS_KEY": AWS_SECRET,
    "AWS_REGION": "eu-west-1",
    "AWS_EC2_METADATA_DISABLED": "true",
    "AWS_CONFIG_FILE": "/dev/null",
    "AWS_SHARED_CREDENTIALS_FILE": "/dev/null",
}
FALLBACK_ENV = {
    "LLM_FALLBACK_MODEL": "fake-fallback",
    "LLM_FALLBACK_INPUT_USD_PER_MTOK": "2.0",
    "LLM_FALLBACK_OUTPUT_USD_PER_MTOK": "20.0",
}
# boto3 does not read AWS_REGION, so the client has to pass it on.
UNSET = [
    *FALLBACK_ENV,
    "AWS_DEFAULT_REGION",
    "AWS_PROFILE",
    "AWS_SESSION_TOKEN",
    "AWS_BEARER_TOKEN_BEDROCK",
    "GROQ_BASE_URL",
    "LANGFUSE_PUBLIC_KEY",
    "LANGFUSE_SECRET_KEY",
]


class Part(BaseModel):
    model_config = ConfigDict(extra="forbid")
    size: int


class Answer(BaseModel):
    model_config = ConfigDict(extra="forbid")
    text: str
    parts: list[Part]


ANSWER = {"text": "hello", "parts": [{"size": 1}]}
USAGE = {"prompt_tokens": 1000, "completion_tokens": 500, "total_tokens": 1500}


def groq_reply(
    content: str | None, usage: dict[str, int] | None = USAGE, finish_reason: str = "stop"
) -> httpx.Response:
    message = {"role": "assistant", "content": content}
    choice = {"index": 0, "message": message, "finish_reason": finish_reason, "logprobs": None}
    body = {
        "id": "fake",
        "object": "chat.completion",
        "created": 1,
        "model": "fake-primary",
        "choices": [choice],
    }
    return httpx.Response(200, json=body | ({"usage": usage} if usage else {}))


def groq_error(status: int, message: str = "no") -> httpx.Response:
    return httpx.Response(status, json={"error": {"message": message, "type": "fake"}})


def bedrock_reply(content: str) -> tuple[int, dict[str, object]]:
    # Reasoning models answer with a reasoning block before the text.
    blocks = [{"reasoningContent": {"reasoningText": {"text": "hmm"}}}, {"text": content}]
    return 200, {
        "output": {"message": {"role": "assistant", "content": blocks}},
        "stopReason": "end_turn",
        "usage": {"inputTokens": 1000, "outputTokens": 500, "totalTokens": 1500},
        "metrics": {"latencyMs": 1},
    }


class World:
    """The two providers and the cost table. Every request and every saved call is recorded."""

    def __init__(self) -> None:
        self.groq: Callable[[], httpx.Response] = lambda: groq_reply(json.dumps(ANSWER))
        self.bedrock: tuple[int, dict[str, object]] = bedrock_reply(json.dumps(ANSWER))
        self.groq_requests: list[httpx.Request] = []
        self.bedrock_requests: list[AWSPreparedRequest] = []
        self.saved: list[dict[str, object]] = []
        self.spent = {INCIDENT: 0.0}
        self.spent_today = 0.0

    def handle_request(self, transport: object, request: httpx.Request) -> httpx.Response:
        request.read()
        self.groq_requests.append(request)
        return self.groq()

    def send(self, session: object, request: AWSPreparedRequest) -> AWSResponse:
        self.bedrock_requests.append(request)
        status, body = self.bedrock
        raw = SimpleNamespace(stream=lambda: [json.dumps(body).encode()])
        headers = {"content-type": "application/json"}
        if status != 200:
            headers["x-amzn-errortype"] = "AccessDeniedException"
        return AWSResponse(request.url, status, headers, raw)

    def llm_spend(self, incident_id: str | None) -> tuple[float, float]:
        return self.spent.get(incident_id or "", 0.0), self.spent_today

    def save_llm_call(self, **call: object) -> None:
        self.saved.append(call)
        incident, cost = str(call["incident_id"]), float(str(call["cost_usd"]))
        self.spent[incident] = self.spent.get(incident, 0.0) + cost
        self.spent_today += cost

    @property
    def requests(self) -> int:
        return len(self.groq_requests) + len(self.bedrock_requests)


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> World:
    """Live mode with fake keys, and no way out to a network or a database."""
    fake = World()
    for name in UNSET:
        monkeypatch.delenv(name, raising=False)
    for name, value in ENV.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(
        httpx.HTTPTransport, "handle_request", lambda t, r: fake.handle_request(t, r)
    )
    monkeypatch.setattr(URLLib3Session, "send", lambda s, r: fake.send(s, r))
    monkeypatch.setattr(postgres, "lock", lambda key: nullcontext())
    monkeypatch.setattr(postgres, "llm_spend", fake.llm_spend)
    monkeypatch.setattr(postgres, "save_llm_call", fake.save_llm_call)

    def refuse(*args: object, **kwargs: object) -> None:
        pytest.fail("a test tried to reach the network or the database")

    monkeypatch.setattr(postgres, "connect", refuse)
    monkeypatch.setattr(socket.socket, "connect", refuse)
    monkeypatch.setattr(socket, "getaddrinfo", refuse)
    monkeypatch.setattr(time, "sleep", lambda seconds: None)  # both libraries wait before a retry
    return fake


@pytest.fixture
def fallback(world: World, monkeypatch: pytest.MonkeyPatch) -> World:
    for name, value in FALLBACK_ENV.items():
        monkeypatch.setenv(name, value)
    return world


def ask(incident_id: str = INCIDENT, user: str = USER) -> Answer:
    return client.complete("diagnose", SYSTEM, user, Answer, incident_id)


def raise_timeout() -> httpx.Response:
    raise httpx.ReadTimeout("too slow")


def refuse_connection() -> httpx.Response:
    raise httpx.ConnectError("refused")


def test_mode_is_mock_unless_live_is_chosen(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("LLM_MODE", raising=False)
    assert client.mode() == "mock"
    monkeypatch.setenv("LLM_MODE", "")
    assert client.mode() == "mock"
    monkeypatch.setenv("LLM_MODE", "live")
    assert client.mode() == "live"
    monkeypatch.setenv("LLM_MODE", "production")
    with pytest.raises(client.LlmError, match="LLM_MODE"):
        client.mode()


def test_mock_mode_makes_no_call(fallback: World, monkeypatch: pytest.MonkeyPatch) -> None:
    class Edits(BaseModel):
        model_config = ConfigDict(extra="forbid")
        edits: list[str]

    monkeypatch.setenv("LLM_MODE", "mock")
    monkeypatch.setattr(postgres, "llm_spend", lambda incident: pytest.fail("no need for Postgres"))

    diagnosis = client.complete("diagnose", SYSTEM, USER, Diagnosis, INCIDENT)
    proposal = client.complete("propose", SYSTEM, USER, Edits, INCIDENT)

    assert diagnosis.evidence_ids == ["E1"]
    assert diagnosis.confidence == 0
    assert "no model was called" in diagnosis.cause.lower()
    assert proposal.edits == []  # an empty proposal can never look like a fix
    assert (fallback.requests, fallback.saved) == (0, [])


def test_live_call_is_sent_and_recorded(world: World) -> None:
    assert ask() == Answer(text="hello", parts=[Part(size=1)])

    [request] = world.groq_requests
    body = json.loads(request.content)
    assert body["model"] == "fake-primary"
    assert [(m["role"], m["content"]) for m in body["messages"]] == [
        ("system", SYSTEM),
        ("user", USER),
    ]
    # Without this cap, the worst case that the budget check assumes could be exceeded.
    assert body["max_completion_tokens"] == client.MAX_OUTPUT_TOKENS == MAX_OUTPUT_TOKENS
    assert request.extensions["timeout"]["read"] == 60

    [call] = world.saved
    assert call["cost_usd"] == pytest.approx((1000 * 1.0 + 500 * 10.0) / 1e6)
    assert (call["input_tokens"], call["output_tokens"]) == (1000, 500)
    assert (call["incident_id"], call["step"]) == (INCIDENT, "diagnose")
    assert (call["provider"], call["model"]) == ("groq", "fake-primary")
    assert call["trace_id"] in (None, TRACE_ID)


def test_schema_is_sent_in_strict_mode(world: World) -> None:
    ask()

    sent = json.loads(world.groq_requests[0].content)["response_format"]
    assert sent["type"] == "json_schema"
    assert sent["json_schema"]["strict"] is True
    schema = sent["json_schema"]["schema"]
    objects = [schema, *schema["$defs"].values()]
    assert len(objects) == 2
    for item in objects:
        assert item["additionalProperties"] is False
        assert sorted(item["required"]) == sorted(item["properties"])


@pytest.mark.parametrize(
    ("incident", "today", "user"),
    [
        (0.08, 0.08, USER),  # each limit still has room, but not for the worst case
        (0.0, 0.98, USER),
        (0.10, 0.10, USER),
        (0.0, 0.0, "u" * 240_000),  # 80,000 input tokens cost 0.08
    ],
    ids=["incident", "day", "spent", "long-prompt"],
)
def test_budget_stops_before_the_call(
    fallback: World, incident: float, today: float, user: str
) -> None:
    fallback.spent[INCIDENT], fallback.spent_today = incident, today

    with pytest.raises(client.BudgetExceeded):
        ask(user=user)

    assert (fallback.requests, fallback.saved) == (0, [])


def test_budget_allows_a_call_that_fits(world: World) -> None:
    world.spent[INCIDENT], world.spent_today = 0.05, 0.95
    ask()
    assert world.requests == 1


def test_each_incident_has_its_own_budget(world: World) -> None:
    world.spent[INCIDENT] = world.spent_today = 0.10
    ask(OTHER_INCIDENT)
    assert world.saved[0]["incident_id"] == OTHER_INCIDENT


def test_no_call_when_the_spend_is_unknown(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    def unreachable(incident_id: str | None) -> tuple[float, float]:
        raise psycopg.OperationalError("no database")

    monkeypatch.setattr(postgres, "llm_spend", unreachable)

    with pytest.raises((psycopg.OperationalError, client.LlmError)):
        ask()

    assert world.requests == 0


BAD_NUMBERS = [None, "", "0", "0.0", "free", "-1", "nan"]


@pytest.mark.parametrize("value", BAD_NUMBERS)
@pytest.mark.parametrize("side", ["INPUT", "OUTPUT"])
def test_missing_price_refuses_live_calls(
    world: World, monkeypatch: pytest.MonkeyPatch, side: str, value: str | None
) -> None:
    name = f"LLM_PRIMARY_{side}_USD_PER_MTOK"
    monkeypatch.delenv(name) if value is None else monkeypatch.setenv(name, value)

    with pytest.raises(client.LlmError, match=name):
        ask()

    assert (world.requests, world.saved) == (0, [])


@pytest.mark.parametrize("value", BAD_NUMBERS)
def test_missing_fallback_price_refuses_before_any_call(
    fallback: World, monkeypatch: pytest.MonkeyPatch, value: str | None
) -> None:
    name = "LLM_FALLBACK_OUTPUT_USD_PER_MTOK"
    monkeypatch.delenv(name) if value is None else monkeypatch.setenv(name, value)

    with pytest.raises(client.LlmError, match=name):
        ask()

    assert fallback.requests == 0


@pytest.mark.parametrize("value", [None, "", "lots", "nan"])
@pytest.mark.parametrize("name", ["MAX_COST_PER_INCIDENT_USD", "DAILY_LLM_BUDGET_USD"])
def test_missing_limit_is_not_unlimited(
    world: World, monkeypatch: pytest.MonkeyPatch, name: str, value: str | None
) -> None:
    monkeypatch.delenv(name) if value is None else monkeypatch.setenv(name, value)

    with pytest.raises(client.LlmError, match=name):
        ask()

    assert world.requests == 0


def test_missing_model_name_refuses_live_calls(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("LLM_PRIMARY_MODEL", "")
    with pytest.raises(client.LlmError, match="LLM_PRIMARY_MODEL"):
        ask()
    assert world.requests == 0


def assert_worst_case(call: dict[str, object], input_price: float, output_price: float) -> None:
    tokens_in, tokens_out = int(str(call["input_tokens"])), int(str(call["output_tokens"]))
    assert tokens_in >= math.floor(len(SYSTEM + USER) / 3)
    assert tokens_out == MAX_OUTPUT_TOKENS
    expected = (tokens_in * input_price + tokens_out * output_price) / 1e6
    assert call["cost_usd"] == pytest.approx(expected)


def test_timeout_is_charged_at_the_worst_case(world: World) -> None:
    """The provider may have finished the answer that we stopped waiting for."""
    world.groq = raise_timeout

    with pytest.raises(client.LlmError):
        ask()

    assert world.saved
    for call in world.saved:
        assert_worst_case(call, 1.0, 10.0)


def test_missing_usage_is_charged_at_the_worst_case(world: World) -> None:
    world.groq = lambda: groq_reply(json.dumps(ANSWER), usage=None)

    assert ask().text == "hello"

    [call] = world.saved
    assert_worst_case(call, 1.0, 10.0)


@pytest.mark.parametrize(
    "failure",
    [lambda: groq_error(429), lambda: groq_error(503), refuse_connection, raise_timeout],
    ids=["429", "503", "refused", "timeout"],
)
def test_fallback_for_temporary_errors(
    fallback: World, monkeypatch: pytest.MonkeyPatch, failure: Callable[[], httpx.Response]
) -> None:
    monkeypatch.setenv("MAX_COST_PER_INCIDENT_USD", "0.50")  # a timeout costs money as well
    fallback.groq = failure

    assert ask() == Answer(text="hello", parts=[Part(size=1)])

    assert len(fallback.groq_requests) == 3  # the first try and two retries
    [request] = fallback.bedrock_requests
    assert "eu-west-1" in request.url
    assert "/model/fake-fallback/converse" in request.url
    body = json.loads(request.body)
    assert body["inferenceConfig"]["maxTokens"] == MAX_OUTPUT_TOKENS
    text_format = body["outputConfig"]["textFormat"]
    assert text_format["type"] == "json_schema"
    schema = json.loads(text_format["structure"]["jsonSchema"]["schema"])
    assert schema["required"] == ["text", "parts"]
    assert SYSTEM in json.dumps(body["system"])
    assert USER in json.dumps(body["messages"])
    call = fallback.saved[-1]
    assert (call["provider"], call["model"]) == ("bedrock", "fake-fallback")
    assert call["cost_usd"] == pytest.approx((1000 * 2.0 + 500 * 20.0) / 1e6)


@pytest.mark.parametrize("status", [400, 401, 403, 404])
def test_no_fallback_for_our_own_mistakes(fallback: World, status: int) -> None:
    fallback.groq = lambda: groq_error(status)

    with pytest.raises(client.LlmError):
        ask()

    assert len(fallback.groq_requests) == 1
    assert fallback.bedrock_requests == []


def test_rate_limit_is_retried_twice_and_then_given_up(world: World) -> None:
    """Shows the client's max_retries=2. Groq's library does the waiting for `retry-after`."""
    world.groq = lambda: groq_error(429)

    with pytest.raises(client.LlmError):
        ask()

    assert len(world.groq_requests) == 3
    assert world.bedrock_requests == []  # no fallback model is set


def test_budget_is_checked_again_before_the_fallback(fallback: World) -> None:
    # The fallback's worst case of 0.062 still fits in 0.10, but not after a timeout for 0.031.
    fallback.spent[INCIDENT] = 0.02
    fallback.groq = raise_timeout

    with pytest.raises(client.BudgetExceeded):
        ask()

    assert len(fallback.saved) >= 1
    assert fallback.bedrock_requests == []


@pytest.mark.parametrize(
    "content",
    [
        "not json",
        "",
        None,
        "[]",
        '{"text": "hello"}',
        '{"text": "hello", "parts": [{"size": "big"}]}',
        '{"text": "hello", "parts": [], "merge": true}',
    ],
)
def test_reply_outside_the_schema_is_invalid(world: World, content: str | None) -> None:
    world.groq = lambda: groq_reply(content)

    with pytest.raises(client.InvalidReply):
        ask()

    assert len(world.saved) == 1  # a useless answer costs money too


def test_reply_cut_off_by_the_limit_is_invalid_and_charged(world: World) -> None:
    """It fits the schema here, so only the finish reason tells that something is missing."""
    world.groq = lambda: groq_reply(json.dumps(ANSWER), finish_reason="length")

    with pytest.raises(client.InvalidReply):
        ask()

    [call] = world.saved
    assert (call["input_tokens"], call["output_tokens"]) == (1000, 500)
    assert call["cost_usd"] == pytest.approx((1000 * 1.0 + 500 * 10.0) / 1e6)


def changed_reply(**fields: object) -> httpx.Response:
    return httpx.Response(200, json=groq_reply(json.dumps(ANSWER)).json() | fields)


GOOD_CHOICE = groq_reply(json.dumps(ANSWER)).json()["choices"][0]


@pytest.mark.parametrize(
    "reply",
    [
        lambda: httpx.Response(200, html="<html>Back soon</html>"),
        lambda: httpx.Response(
            200, content=b"<html>", headers={"content-type": "application/json"}
        ),
        lambda: httpx.Response(200, json=[]),
        lambda: httpx.Response(200, json={}),
        lambda: changed_reply(choices=[]),
        lambda: changed_reply(choices=[GOOD_CHOICE | {"message": None}]),
        lambda: changed_reply(choices=[GOOD_CHOICE | {"message": {"content": [1]}}]),
        lambda: changed_reply(usage={"prompt_tokens": 1000}),
    ],
    ids=[
        *("html", "not-json", "list", "empty", "no-choices", "no-message", "no-text"),
        "half-usage",
    ],
)
def test_unexpected_body_is_invalid_and_charged(
    fallback: World, reply: Callable[[], httpx.Response]
) -> None:
    """A 200 is billed, whatever it looks like."""
    fallback.groq = reply

    with pytest.raises(client.InvalidReply):
        ask()

    [call] = fallback.saved
    assert_worst_case(call, 1.0, 10.0)
    assert fallback.requests == 1


@pytest.mark.parametrize(
    "body",
    [{}, {"output": None}, bedrock_reply("{}")[1] | {"usage": {"inputTokens": 1000}}],
    ids=["empty", "no-output", "half-usage"],
)
def test_unexpected_bedrock_body_is_invalid_and_charged(
    fallback: World, body: dict[str, object]
) -> None:
    fallback.groq = lambda: groq_error(503)
    fallback.bedrock = (200, body)

    with pytest.raises(client.InvalidReply):
        ask()

    [call] = fallback.saved
    assert_worst_case(call, 2.0, 20.0)


@pytest.mark.parametrize("escape", [r"\ud800", r"\\ud800"], ids=["in-the-body", "in-the-reply"])
def test_text_that_cannot_be_stored_is_invalid(world: World, escape: str) -> None:
    """Half of a character pair, which neither UTF-8 nor Postgres can store."""
    body = json.dumps(groq_reply('{"text": "HALF", "parts": []}').json()).replace("HALF", escape)
    json_type = {"content-type": "application/json"}
    world.groq = lambda: httpx.Response(200, content=body, headers=json_type)

    with pytest.raises(client.InvalidReply) as error:
        ask()

    str(error.value).encode()  # the message is stored too
    assert len(world.saved) == 1


def groq_400(code: str) -> httpx.Response:
    error = {"message": "no", "type": "invalid_request_error", "code": code}
    return httpx.Response(400, json={"error": error | {"failed_generation": ""}})


def test_json_cut_off_by_the_limit_is_invalid_and_charged(fallback: World) -> None:
    """Groq answers with a 400 and no usage when the limit cuts strict JSON off."""
    fallback.groq = lambda: groq_400("json_validate_failed")

    with pytest.raises(client.InvalidReply):
        ask()

    [call] = fallback.saved
    assert_worst_case(call, 1.0, 10.0)
    assert fallback.requests == 1


def test_any_other_400_is_not_an_invalid_reply(world: World) -> None:
    world.groq = lambda: groq_400("context_length_exceeded")

    with pytest.raises(client.LlmError):
        ask()

    assert world.saved == []


def everything_shown(error: BaseException) -> str:
    """What a crash prints: the message, its causes and their messages."""
    return "".join(traceback.format_exception(error)) + repr(error)


@pytest.mark.parametrize("status", [400, 401, 429])
def test_groq_key_is_in_no_exception(world: World, status: int) -> None:
    world.groq = lambda: groq_error(status, f"Invalid API Key: {GROQ_KEY}")

    with pytest.raises(client.LlmError) as error:
        ask()

    assert GROQ_KEY not in everything_shown(error.value)


def test_aws_secret_is_in_no_exception(fallback: World) -> None:
    fallback.groq = lambda: groq_error(429, f"Slow down, {GROQ_KEY}")
    fallback.bedrock = (403, {"message": f"Not allowed: {AWS_SECRET}"})

    with pytest.raises(client.LlmError) as error:
        ask()

    assert len(fallback.bedrock_requests) == 1
    assert AWS_SECRET not in everything_shown(error.value)
    assert GROQ_KEY not in everything_shown(error.value)


@pytest.mark.parametrize("key", [None, "LANGFUSE_PUBLIC_KEY", "LANGFUSE_SECRET_KEY"])
def test_tracing_without_keys_does_not_import_langfuse(
    world: World, monkeypatch: pytest.MonkeyPatch, key: str | None
) -> None:
    monkeypatch.setitem(sys.modules, "langfuse", None)  # an import now raises ImportError
    if key:
        monkeypatch.setenv(key, "fake-langfuse-key")

    ran = []
    with tracing.span("diagnose", INCIDENT, input="text"):
        ran.append(True)
    tracing.flush()

    assert ran == [True]
    with pytest.raises(RuntimeError, match="body failed"), tracing.span("diagnose", INCIDENT):
        raise RuntimeError("body failed")


def test_tracing_with_keys_uses_the_incident_as_trace(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    spans: list[dict[str, object]] = []
    flushed: list[bool] = []

    def start(**span: object) -> object:
        spans.append(span)
        return nullcontext()

    langfuse = SimpleNamespace(
        start_as_current_observation=start, flush=lambda: flushed.append(True)
    )
    monkeypatch.setitem(sys.modules, "langfuse", SimpleNamespace(get_client=lambda: langfuse))
    monkeypatch.setenv("LANGFUSE_PUBLIC_KEY", "fake-langfuse-public")
    monkeypatch.setenv("LANGFUSE_SECRET_KEY", "fake-langfuse-secret")

    with tracing.span("diagnose", INCIDENT, as_type="generation"):
        pass
    tracing.flush()

    assert [(s["name"], s["as_type"], s["trace_context"]) for s in spans] == [
        ("diagnose", "generation", {"trace_id": TRACE_ID})
    ]
    assert flushed == [True]


def test_error_in_a_span_reaches_langfuse_masked(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: list[object] = []

    @contextmanager
    def start(**span: object) -> Iterator[SimpleNamespace]:
        try:
            yield SimpleNamespace(update=lambda **fields: seen.append(fields))
        except Exception as exc:  # the real one stores the text of an error that passes it
            seen.append(everything_shown(exc))
            raise

    langfuse = SimpleNamespace(start_as_current_observation=start)
    monkeypatch.setitem(sys.modules, "langfuse", SimpleNamespace(get_client=lambda: langfuse))
    monkeypatch.setenv("LANGFUSE_PUBLIC_KEY", "fake-langfuse-public")
    monkeypatch.setenv("LANGFUSE_SECRET_KEY", "fake-langfuse-secret")

    with pytest.raises(RuntimeError, match="refused"), tracing.span("diagnose", INCIDENT):
        raise RuntimeError(f"refused {GROQ_KEY}")

    assert "refused" in str(seen)  # the trace still tells what went wrong
    assert GROQ_KEY not in str(seen)
