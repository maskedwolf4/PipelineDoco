"""The only way to a model: Groq first, then an optional fallback, with hard cost limits."""

import json
import math
import os
import time
from functools import cache
from pathlib import Path
from typing import Any, NamedTuple

import groq
from pydantic import BaseModel, NonNegativeInt, ValidationError

from pipelinedoco.adapters import postgres
from pipelinedoco.adapters.llm import tracing
from pipelinedoco.core.contracts import LlmMode
from pipelinedoco.core.policies.text import mask

MAX_OUTPUT_TOKENS = 3000  # the account refuses a prompt plus this above 8,000 tokens
CHARACTERS_PER_TOKEN = 3  # low on purpose, so that the estimate is too high rather than too low
TIMEOUT_SECONDS = 60
MAX_RETRIES = 2


class BudgetExceeded(Exception):
    """The next call could cost more than is left."""


class LlmError(Exception):
    """No provider answered, or the setup is wrong."""


class InvalidReply(Exception):
    """The model's text does not match the schema."""


class _Unavailable(LlmError):
    """A temporary error, so another provider may still answer."""

    def __init__(self, message: str, timed_out: bool) -> None:
        super().__init__(message)
        self.timed_out = timed_out


class _Model(NamedTuple):
    provider: str
    name: str
    input_price: float  # USD per million tokens
    output_price: float


class _Reply(BaseModel):  # checks its values, which the libraries do not
    text: str
    # Input and output, None when the provider did not say.
    tokens: tuple[NonNegativeInt, NonNegativeInt] | None
    cut_off: bool


def mode() -> LlmMode:
    match os.environ.get("LLM_MODE") or "mock":
        case "mock":
            return "mock"
        case "live":
            return "live"
        case other:
            raise LlmError(f"LLM_MODE must be mock or live, not {other}")


def _setting(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise LlmError(f"{name} is not set, see .env.example")
    return value


def _amount(name: str) -> float:
    try:
        value = float(_setting(name))
    except ValueError:
        value = 0
    if not 0 < value < math.inf:  # also false for nan
        raise LlmError(f"{name} must be a number above 0")
    return value


def _model(role: str) -> _Model:
    provider = _setting(f"LLM_{role}_PROVIDER")
    if provider not in PROVIDERS:
        raise LlmError(f"LLM_{role}_PROVIDER must be one of: {', '.join(PROVIDERS)}")
    return _Model(
        provider,
        _setting(f"LLM_{role}_MODEL"),
        _amount(f"LLM_{role}_INPUT_USD_PER_MTOK"),
        _amount(f"LLM_{role}_OUTPUT_USD_PER_MTOK"),
    )


def only_model() -> str:
    """The name of the live model, when a measurement must not mix two of them."""
    if os.environ.get("LLM_FALLBACK_MODEL"):
        raise LlmError("A fallback could answer in between: empty LLM_FALLBACK_MODEL for this")
    return _setting("LLM_PRIMARY_MODEL")


@cache
def _groq_client() -> groq.Groq:
    # The library waits as long as `retry-after` says, up to 60 seconds.
    return groq.Groq(
        api_key=_setting("GROQ_API_KEY"), timeout=TIMEOUT_SECONDS, max_retries=MAX_RETRIES
    )


def _ask_groq(model: str, system: str, user: str, schema: type[BaseModel]) -> _Reply:
    try:
        completion = _groq_client().chat.completions.create(
            model=model,
            messages=[{"role": "system", "content": system}, {"role": "user", "content": user}],
            max_completion_tokens=MAX_OUTPUT_TOKENS,
            response_format={
                "type": "json_schema",
                "json_schema": {
                    "name": schema.__name__,
                    "strict": True,
                    "schema": schema.model_json_schema(),
                },
            },
        )
    # `from None` everywhere: a traceback would show the provider's own text, which can quote a key.
    except (groq.APIConnectionError, groq.RateLimitError, groq.InternalServerError) as exc:
        timed_out = isinstance(exc, groq.APITimeoutError)
        raise _Unavailable(mask(f"groq: {exc}"), timed_out) from None
    except groq.GroqError as exc:
        match getattr(exc, "body", None):
            case {"error": {"code": "json_validate_failed"}}:
                # Groq's answer, without usage, when the output limit cuts the JSON off.
                return _Reply(text="", tokens=None, cut_off=True)
        raise LlmError(mask(f"groq: {exc}")) from None
    [choice] = completion.choices
    usage = completion.usage
    return _Reply(
        text=choice.message.content or "",
        tokens=(usage.prompt_tokens, usage.completion_tokens) if usage else None,
        cut_off=choice.finish_reason == "length",
    )


@cache
def _bedrock_client() -> Any:
    import boto3
    from botocore.config import Config

    config = Config(
        connect_timeout=TIMEOUT_SECONDS,
        read_timeout=TIMEOUT_SECONDS,
        retries={"mode": "standard", "total_max_attempts": 1 + MAX_RETRIES},
    )
    return boto3.client("bedrock-runtime", region_name=_setting("AWS_REGION"), config=config)


def _ask_bedrock(model: str, system: str, user: str, schema: type[BaseModel]) -> _Reply:
    from botocore import exceptions  # slow to import, and only the fallback needs it

    json_schema = {"name": schema.__name__, "schema": json.dumps(schema.model_json_schema())}
    try:
        response = _bedrock_client().converse(
            modelId=model,
            system=[{"text": system}],
            messages=[{"role": "user", "content": [{"text": user}]}],
            inferenceConfig={"maxTokens": MAX_OUTPUT_TOKENS},
            outputConfig={
                "textFormat": {"type": "json_schema", "structure": {"jsonSchema": json_schema}}
            },
        )
    except (exceptions.ConnectionError, exceptions.HTTPClientError) as exc:
        timed_out = isinstance(exc, exceptions.ReadTimeoutError)
        raise _Unavailable(mask(f"bedrock: {exc}"), timed_out) from None
    except exceptions.ClientError as exc:
        status = exc.response["ResponseMetadata"]["HTTPStatusCode"]
        if status == 429 or status >= 500:
            raise _Unavailable(mask(f"bedrock: {exc}"), timed_out=False) from None
        raise LlmError(mask(f"bedrock: {exc}")) from None
    except exceptions.BotoCoreError as exc:
        raise LlmError(mask(f"bedrock: {exc}")) from None
    usage = response.get("usage")
    return _Reply(
        # Reasoning models send a block without text first.
        text="".join(block.get("text", "") for block in response["output"]["message"]["content"]),
        tokens=(usage["inputTokens"], usage["outputTokens"]) if usage else None,
        cut_off=response["stopReason"] == "max_tokens",
    )


PROVIDERS = {"groq": _ask_groq, "bedrock": _ask_bedrock}


def _cost(model: _Model, tokens: tuple[int, int]) -> float:
    return (tokens[0] * model.input_price + tokens[1] * model.output_price) / 1e6


def _call(
    model: _Model,
    step: str,
    system: str,
    user: str,
    schema: type[BaseModel],
    incident_id: str | None,
) -> _Reply:
    """One paid call: refused when its worst case does not fit the budget, recorded otherwise."""
    limits = _amount("MAX_COST_PER_INCIDENT_USD"), _amount("DAILY_LLM_BUDGET_USD")
    worst_case = math.ceil(len(system + user) / CHARACTERS_PER_TOKEN), MAX_OUTPUT_TOKENS
    # shortcut: two workers can both pass this check before either saves its cost, take a lock
    # around check and call when phase 5 runs several workers
    for name, spent, limit in zip(
        ("incident", "day"), postgres.llm_spend(incident_id), limits, strict=True
    ):
        if spent + _cost(model, worst_case) > limit:
            raise BudgetExceeded(
                f"{step} can cost ${_cost(model, worst_case):.4f}, but ${spent:.4f} of the "
                f"${limit:.2f} for this {name} is spent"
            )

    started = time.monotonic()

    def save(tokens: tuple[int, int]) -> None:
        postgres.save_llm_call(
            incident_id=incident_id,
            step=step,
            provider=model.provider,
            model=model.name,
            input_tokens=tokens[0],
            output_tokens=tokens[1],
            cost_usd=_cost(model, tokens),
            latency_ms=round((time.monotonic() - started) * 1000),
            trace_id=tracing.trace_id(incident_id),
        )

    try:
        with tracing.span(step, incident_id, "generation", f"{system}\n\n{user}"):
            reply = PROVIDERS[model.provider](model.name, system, user, schema)
    except _Unavailable as exc:
        if exc.timed_out:
            # The provider may have finished, and billed, every try that we stopped waiting for.
            # shortcut: a timeout followed by a good retry is not charged, because the libraries
            # hide it. Retry here instead if timeouts turn out to be common
            for _ in range(1 + MAX_RETRIES):
                save(worst_case)
        raise
    except (AttributeError, LookupError, TypeError, ValueError) as exc:
        # An answer in another form than the provider promises is billed like any other.
        save(worst_case)
        name = type(exc).__name__
        raise InvalidReply(f"{model.provider} sent an unexpected answer ({name})") from None
    save(reply.tokens or worst_case)
    return reply


def complete[T: BaseModel](
    step: str, system: str, user: str, schema: type[T], incident_id: str | None
) -> T:
    """The model's answer to one step. Mock mode returns a handwritten one and calls nothing.

    Without an incident, only this one call has to fit the limit per incident.
    """
    if mode() == "mock":
        saved = Path(__file__).parent / "mock" / f"{step}.json"
        return schema.model_validate(json.loads(saved.read_text())["reply"])

    # Both are read before the first call, so a wrong setup never fails halfway.
    models = [_model("PRIMARY")]
    if os.environ.get("LLM_FALLBACK_MODEL"):
        models.append(_model("FALLBACK"))
    errors = []
    for model in models:
        try:
            reply = _call(model, step, system, user, schema, incident_id)
            break
        except _Unavailable as exc:
            errors.append(str(exc))
    else:
        raise LlmError("; ".join(errors))

    if reply.cut_off:
        raise InvalidReply(f"The reply was cut off at {MAX_OUTPUT_TOKENS} tokens")
    try:
        return schema.model_validate_json(reply.text)
    except ValidationError as exc:
        raise InvalidReply(mask(str(exc))) from None
