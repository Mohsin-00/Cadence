"""Language models as durable steps, through LangChain.

One model turn is one step. If a worker dies in the ninth turn of an agent, the next one
reads eight answers from the log and asks only for the ninth, and the tools the agent used
in between are not used again.

Names that start with `claude-` go to Anthropic. `@chat_model` adds any other LangChain
chat model.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import re
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any, Literal, overload

from pydantic import BaseModel, ConfigDict, ValidationError

from cadence.context import WorkflowContext, activity_name
from cadence.errors import NonRetryableError, RetryAfter, StepFailed, explain
from cadence.registry import activity, input_type
from cadence.retry import RetryPolicy

if TYPE_CHECKING:
    from langchain_core.language_models import BaseChatModel
    from langchain_core.messages import AIMessage, BaseMessage
    from langchain_core.runnables import Runnable

Effort = Literal["low", "medium", "high", "xhigh", "max"]

TIMEOUT_S = 900.0


class ChatRequest(BaseModel):
    """The input of an `llm.chat` step: everything that can influence the answer."""

    model_config = ConfigDict(extra="forbid")

    model: str
    messages: list[dict[str, Any]]
    system: str = ""
    tools: list[dict[str, Any]] = []
    answer_schema: dict[str, Any] | None = None
    effort: Effort = "medium"
    max_tokens: int = 16_000


class OutOfTurns(Exception):
    """An agent went on for longer than it was allowed to."""


# --- For workflow code ---------------------------------------------------------------------


@overload
async def agent[T: BaseModel](
    ctx: WorkflowContext, name: str, *, model: str, system: str, prompt: str,
    tools: Sequence[Callable[..., Any]] = (), answer: type[T],
    effort: Effort = "medium", max_turns: int = 10,
) -> T: ...  # fmt: skip


@overload
async def agent(
    ctx: WorkflowContext, name: str, *, model: str, system: str, prompt: str,
    tools: Sequence[Callable[..., Any]] = (), answer: None = None,
    effort: Effort = "medium", max_turns: int = 10,
) -> str: ...  # fmt: skip


async def agent(
    ctx: WorkflowContext,
    name: str,
    *,
    model: str,
    system: str,
    prompt: str,
    tools: Sequence[Callable[..., Any]] = (),
    answer: type[BaseModel] | None = None,
    effort: Effort = "medium",
    max_turns: int = 10,
) -> Any:
    """Let a model work on something, using tools, until it has an answer.

    Each of its turns and each use of a tool is a step of the workflow. `tools` are
    activities that take a pydantic model. With `answer`, a pydantic model too, that is
    what comes back; without it, text.
    """
    toolbox = {spec["name"]: (tool, spec) for tool in tools for spec in [describe_tool(tool)]}
    request = ChatRequest(
        model=model,
        system=system,
        messages=[{"role": "user", "content": prompt}],
        tools=[spec for _, spec in toolbox.values()],
        answer_schema=answer.model_json_schema() if answer else None,
        effort=effort,
    )
    for _ in range(max_turns):
        reply = await ctx.step(chat, request, name=name)
        # Only ever added to. Models that sign their reasoning reject an edited history.
        request.messages.append(reply["message"])
        if reply["tool_calls"]:
            for call in reply["tool_calls"]:
                tool, _ = toolbox.get(call["name"], (None, None))
                request.messages.append(await _use(ctx, f"{name}.{call['name']}", tool, call))
        elif answer is None:
            return reply["text"]
        else:
            try:
                return answer.model_validate(reply["parsed"])
            except ValidationError as exc:
                problem = f"That answer cannot be used: {explain(exc)}. Please correct it."
                request.messages.append({"role": "user", "content": problem})
    raise OutOfTurns(f"{name} had no answer after {max_turns} turns")


async def _use(
    ctx: WorkflowContext, step: str, tool: Callable[..., Any] | None, call: dict[str, Any]
) -> dict[str, Any]:
    """Use a tool. If that fails the model is told, since it may know what to do about it."""
    message = {"role": "tool", "tool_call_id": call["id"]}
    if tool is None:
        problem = f"there is no tool called {call['name']}"
    else:
        try:
            result = await ctx.step(tool, call["args"], name=step)
        except StepFailed as exc:
            problem = exc.error["message"]
        else:
            text = result if isinstance(result, str) else json.dumps(result, ensure_ascii=False)
            return {**message, "content": text}
    return {**message, "content": problem, "status": "error"}


def describe_tool(tool: Callable[..., Any]) -> dict[str, Any]:
    """What a model is told about an activity: its name, its docstring, and what it takes."""
    name, takes = activity_name(tool), input_type(tool)
    if takes is None:
        raise TypeError(
            f"{name} cannot be used as a tool until its parameter is annotated with a "
            f"pydantic model, because that is how a model knows what to send"
        )
    return {
        "name": re.sub(r"[^A-Za-z0-9_-]", "_", name),
        "description": inspect.getdoc(tool) or "",
        "input_schema": takes.model_json_schema(),
    }


# --- The activity --------------------------------------------------------------------------


@activity(
    "llm.chat",
    timeout_s=TIMEOUT_S,
    retry=RetryPolicy(max_attempts=6, base_s=2, max_s=120),
    noise=("message", "model", "usage", "tool_calls.*.id"),
)
async def chat(request: ChatRequest) -> dict[str, Any]:
    """One turn of a conversation with a language model."""
    try:
        # Importing a provider's SDK can take ten seconds the first time. That must not
        # happen on this thread, which has the worker's leases to renew.
        model, messages = await asyncio.to_thread(_prepare, request)
        reply = await model.ainvoke(messages)
    except (ImportError, TypeError, ValueError) as exc:  # no package, no key, bad settings
        raise NonRetryableError(f"{type(exc).__name__}: {exc}") from exc
    except Exception as exc:
        status = getattr(exc, "status_code", None)
        if status is None:
            raise  # the connection broke, say
        if status not in (408, 409, 429) and status < 500:
            raise NonRetryableError(f"{type(exc).__name__}: {exc}") from exc
        wait = _wait_asked_for(exc)
        if wait is None:
            raise
        raise RetryAfter(f"{type(exc).__name__}: {exc}", wait) from exc
    return _read(reply, request)


def _prepare(request: ChatRequest) -> tuple[Runnable[Any, AIMessage], list[BaseMessage]]:
    from langchain_core.messages import convert_to_messages

    build = next((f for start, f in _models.items() if request.model.startswith(start)), None)
    if build is None:
        raise ValueError(f"no chat model is registered for {request.model!r}")
    options: dict[str, Any] = {}
    if request.answer_schema:
        schema = {"name": "answer", "schema": request.answer_schema}
        options["response_format"] = {"type": "json_schema", "json_schema": schema}
    model = build(request)
    ready = model.bind_tools(request.tools, **options) if request.tools else model.bind(**options)
    system = [{"role": "system", "content": request.system}] if request.system else []
    return ready, convert_to_messages([*system, *request.messages])


def _wait_asked_for(exc: Exception) -> float | None:
    """The delay in a `Retry-After` header, if the provider sent one."""
    headers = getattr(getattr(exc, "response", None), "headers", {})
    try:
        return max(0.0, float(headers["retry-after"]))
    except (KeyError, ValueError):  # it may also be a date, which nobody uses here
        return None


def _read(reply: AIMessage, request: ChatRequest) -> dict[str, Any]:
    """Turn a reply into a step's output, or into the reason there is none."""
    about = reply.response_metadata
    stop = about.get("stop_reason") or about.get("finish_reason")
    if stop in ("refusal", "content_filter"):
        category = (about.get("stop_details") or {}).get("category")
        raise NonRetryableError("the model declined" + (f" ({category})" if category else ""))
    if stop in ("max_tokens", "length", "model_context_window_exceeded"):
        raise NonRetryableError(f"the answer was cut off ({stop}, max_tokens={request.max_tokens})")
    if stop == "schema_enforcement_failed":  # asking again can work
        raise RuntimeError("the model could not make its answer fit the schema")
    if stop not in ("end_turn", "stop", "stop_sequence", "tool_use", "tool_calls", None):
        raise NonRetryableError(f"the model stopped for a reason unknown here: {stop}")

    content = reply.content if isinstance(reply.content, list) else [
        {"type": "text", "text": reply.content}
    ]  # fmt: skip
    texts = [b["text"] for b in content if isinstance(b, dict) and b.get("type") == "text"]
    parsed = None
    if request.answer_schema and not reply.tool_calls:
        try:
            parsed = json.loads(texts[-1])
        except (IndexError, ValueError):
            raise RuntimeError(f"the model's answer is not JSON: {texts[-1:]}") from None
    usage: Any = reply.usage_metadata or {}
    return {
        "text": "".join(texts) if parsed is None else "",
        "parsed": parsed,
        "tool_calls": [
            {"id": c["id"], "name": c["name"], "args": c["args"]} for c in reply.tool_calls
        ],
        # What to send back on the next turn, reasoning included.
        "message": {
            "role": "assistant",
            "content": [_as_sent(block) for block in content],
            "tool_calls": reply.tool_calls,
        },
        "model": about.get("model_name", request.model),
        "usage": {
            "input_tokens": usage.get("input_tokens", 0),
            "output_tokens": usage.get("output_tokens", 0),
            "cached_tokens": (usage.get("input_token_details") or {}).get("cache_read", 0),
        },
    }


def _as_sent(block: Any) -> Any:
    """Undo a renaming. Python cannot call a field `from`, so Anthropic's SDK says `from_`,
    LangChain passes that on, and the API would refuse to have it back."""
    if isinstance(block, dict) and "from_" in block:
        return {("from" if key == "from_" else key): value for key, value in block.items()}
    return block


# --- Models --------------------------------------------------------------------------------

BuildModel = Callable[[ChatRequest], "BaseChatModel"]
_models: dict[str, BuildModel] = {}


def chat_model(prefix: str) -> Callable[[BuildModel], BuildModel]:
    """Decorate a function that builds the LangChain model for names starting with `prefix`."""

    def register(build: BuildModel) -> BuildModel:
        _models[prefix] = build
        return build

    return register


@chat_model("claude-")
def claude(request: ChatRequest) -> BaseChatModel:
    """Claude 4.6 and later. Credentials come from the environment, as for any Anthropic app."""
    from langchain_anthropic import ChatAnthropic

    # If a safety classifier stops the newer models, the API can hand the request to another.
    has_fallback = request.model.startswith(("claude-fable-5", "claude-opus-5", "claude-sonnet-5-"))
    options: dict[str, Any] = {
        "model": request.model,
        "max_tokens": request.max_tokens,
        "thinking": {"type": "adaptive", "display": "summarized"},  # the summary is for the trace
        "effort": request.effort,
        "timeout": TIMEOUT_S,
        "max_retries": 0,  # retrying is Cadence's job: it backs off durably and leaves a record
        # An agent resends its whole conversation every turn. Caching makes that cheap.
        "model_kwargs": {"cache_control": {"type": "ephemeral"}},
    }
    if has_fallback:
        options["betas"] = ["server-side-fallback-2026-07-01"]
        options["model_kwargs"]["fallbacks"] = "default"
    return ChatAnthropic(**options)
