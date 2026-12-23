"""The LangChain adapter, against a local stand-in for the Claude API.

Everything up to the network is real: LangChain, Anthropic's SDK, HTTP. The stand-in
refuses what the documentation says the real API refuses for this model, which is what
makes these tests worth having. No key is needed and nothing leaves the machine.
"""

from __future__ import annotations

import asyncio
import json
import socket
from collections import deque
from collections.abc import AsyncIterator
from typing import Any, Literal

import pytest
import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from cadence import NonRetryableError, RetryAfter, RetryPolicy
from cadence.executor import Ending
from cadence.llm import ChatRequest, agent, chat, describe_tool
from cadence.registry import Registry
from cadence.verify import check
from tests.conftest import Harness

MODEL = "claude-opus-5-6"
FALLBACK_BETA = "server-side-fallback-2026-07-01"


class FakeClaude:
    """Answers from a script, and checks every request like the real thing would."""

    def __init__(self) -> None:
        self.script: deque[Any] = deque()
        self.requests: list[dict[str, Any]] = []

    def says(self, *content: dict[str, Any], stop: str = "end_turn", **more: Any) -> None:
        self.script.append(
            {
                "id": f"msg_{len(self.script)}", "type": "message", "role": "assistant",
                "model": MODEL, "content": list(content), "stop_reason": stop,
                "stop_sequence": None, "usage": {"input_tokens": 100, "output_tokens": 20},
            } | more
        )  # fmt: skip

    def fails(self, status: int, **headers: str) -> None:
        self.script.append((status, {k.replace("_", "-"): v for k, v in headers.items()}))

    async def messages(self, request: Request) -> JSONResponse:
        body = await request.json()
        problem = self._objection(body, request.headers)
        if problem:
            return self._error(400, problem)
        self.requests.append(body)
        answer = self.script.popleft()
        if isinstance(answer, asyncio.Event):
            await answer.wait()
            return self._error(500, "gone")
        if isinstance(answer, tuple):
            return self._error(answer[0], "scripted failure", answer[1])
        return JSONResponse(answer)

    def _objection(self, body: dict[str, Any], headers: Any) -> str | None:
        if headers.get("authorization") != "Bearer test-key" or "anthropic-version" not in headers:
            return f"missing headers, got {dict(headers)}"
        for field in ("temperature", "top_p", "top_k"):
            if field in body:
                return f"{field} is not supported by this model"
        if body.get("tool_choice", {}).get("type") in ("any", "tool"):
            return "this model cannot be forced to use a tool"
        if body.get("thinking", {}).get("type") not in (None, "adaptive"):
            return "thinking cannot be configured that way"
        if "fallbacks" in body and FALLBACK_BETA not in headers.get("anthropic-beta", ""):
            return "fallbacks needs a beta header"
        for message in body["messages"]:
            for block in message["content"] if isinstance(message["content"], list) else ():
                if block["type"] == "fallback" and "from" not in block:
                    return "fallback.from: Field required"
        # Reasoning is signed together with everything before it, so nothing may change.
        if self.requests and len(body["messages"]) > 1:
            last = self.requests[-1]
            if body["messages"][: len(last["messages"])] != last["messages"]:
                return "the conversation was edited"
            if (body.get("system"), body.get("tools")) != (last.get("system"), last.get("tools")):
                return "the system prompt or the tools were edited"
        return None

    @staticmethod
    def _error(status: int, message: str, headers: Any = None) -> JSONResponse:
        error = {"type": "error", "error": {"type": "some_error", "message": message}}
        return JSONResponse(error, status, headers)


@pytest.fixture
async def claude(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[FakeClaude]:
    fake = FakeClaude()
    app = FastAPI()
    app.post("/v1/messages")(fake.messages)
    listener = socket.create_server(("127.0.0.1", 0))
    server = uvicorn.Server(uvicorn.Config(app, log_level="warning", timeout_graceful_shutdown=1))
    serving = asyncio.create_task(server.serve([listener]))
    monkeypatch.setenv("ANTHROPIC_BASE_URL", f"http://127.0.0.1:{listener.getsockname()[1]}")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test-key")
    try:
        yield fake
    finally:
        server.should_exit = True
        await serving


def thinking(signature: str) -> dict[str, Any]:
    return {"type": "thinking", "thinking": "Let me see.", "signature": signature}


def tool_use(id: str, **input: Any) -> dict[str, Any]:
    return {"type": "tool_use", "id": id, "name": "shop_lookup", "input": input}


def text(value: Any) -> dict[str, Any]:
    return {"type": "text", "text": value if isinstance(value, str) else json.dumps(value)}


class Lookup(BaseModel):
    order: str = Field(description="Like PK-1")


class Verdict(BaseModel):
    decision: Literal["refund", "refuse"]
    amount: int = Field(ge=0)


def define(engine: Harness, **options: Any) -> None:
    engine.activity("llm.chat", retry=RetryPolicy(max_attempts=3, base_s=0.01))(chat)

    @engine.activity("shop.lookup", retry=RetryPolicy(max_attempts=1))
    async def lookup(args: Lookup) -> dict[str, Any]:
        """Find an order."""
        if args.order == "PK-404":
            raise LookupError("no such order")
        return {"order": args.order, "amount": 1500}

    @engine.workflow("desk", version=1)
    async def desk(ctx, ticket):
        verdict = await agent(
            ctx, "clerk", model=MODEL, system="Be fair.", prompt=ticket,
            tools=[lookup], answer=Verdict, **options,
        )  # fmt: skip
        return verdict.model_dump()


async def test_what_is_sent_to_claude(engine: Harness, claude: FakeClaude) -> None:
    define(engine)
    claude.says(thinking("s1"), tool_use("toolu_1", order="PK-1"), stop="tool_use")
    claude.says(thinking("s2"), text({"decision": "refund", "amount": 1500}))
    run_id = await engine.start("desk", "My kettle is broken. PK-1")
    state = await engine.finish(run_id)
    assert state.output == {"decision": "refund", "amount": 1500}, state.error
    assert [s.name for s in state.steps.values()] == ["clerk", "clerk.shop_lookup", "clerk"]

    first, second = claude.requests
    assert first["model"] == MODEL
    assert first["system"] == "Be fair."
    assert first["max_tokens"] == 16_000
    assert first["thinking"] == {"type": "adaptive", "display": "summarized"}
    assert first["fallbacks"] == "default"
    assert first["cache_control"] == {"type": "ephemeral"}
    assert first["tools"] == [
        {
            "name": "shop_lookup",
            "description": "Find an order.",
            "input_schema": Lookup.model_json_schema(),
        }
    ]
    assert first["output_config"]["effort"] == "medium"
    schema = first["output_config"]["format"]["schema"]
    assert set(schema["properties"]) == {"decision", "amount"}
    assert schema["additionalProperties"] is False

    # Claude's own turn has to come back exactly as it left, even though in between it was
    # written to Postgres and read again. The stand-in checked the rest of the history.
    assert second["messages"][1]["content"] == [
        thinking("s1"), tool_use("toolu_1", order="PK-1")
    ]  # fmt: skip
    (result,) = second["messages"][2]["content"]
    assert result["tool_use_id"] == "toolu_1"
    assert json.loads(result["content"]) == {"order": "PK-1", "amount": 1500}

    state, memo = await engine.store.load(run_id)
    assert memo[1]["usage"] == {"input_tokens": 100, "output_tokens": 20, "cached_tokens": 0}
    assert check(engine.registry.get_workflow("desk"), state, memo)["verdict"] == "pass"


async def test_a_worker_dying_mid_conversation_repeats_only_the_turn_it_was_in(
    engine: Harness, claude: FakeClaude
) -> None:
    define(engine)
    hang = asyncio.Event()
    claude.says(tool_use("toolu_1", order="PK-1"), stop="tool_use")
    claude.script.append(hang)
    claude.says(text({"decision": "refund", "amount": 1500}))
    run_id = await engine.start("desk", "Broken. PK-1")

    doomed = asyncio.create_task(engine.execute(run_id, "w1"))
    async with asyncio.timeout(30):
        while len(claude.requests) < 2:
            await asyncio.sleep(0.01)
    doomed.cancel()
    await asyncio.gather(doomed, return_exceptions=True)
    hang.set()
    await engine.expire_leases()

    state = await engine.finish(run_id)
    assert state.status == "completed"
    assert len(claude.requests) == 3
    turns = [len(r["messages"]) for r in claude.requests]
    assert turns == [1, 3, 3], "the first turn was asked once, the interrupted one twice"


async def test_a_tool_that_fails_is_reported_to_the_model(
    engine: Harness, claude: FakeClaude
) -> None:
    define(engine)
    claude.says(tool_use("toolu_1", order="PK-404"), stop="tool_use")
    claude.says(tool_use("toolu_2", number=7), stop="tool_use")
    claude.says(tool_use("toolu_3", order="PK-1") | {"name": "teleport"}, stop="tool_use")
    claude.says(text({"decision": "refuse", "amount": 0}))
    state = await engine.finish(await engine.start("desk", "Broken. PK-404"))
    assert state.output == {"decision": "refuse", "amount": 0}
    results = [m["content"][0] for m in claude.requests[-1]["messages"] if m["role"] == "user"
               and isinstance(m["content"], list)]  # fmt: skip
    assert [r["is_error"] for r in results] == [True, True, True]
    assert "no such order" in results[0]["content"]
    assert "order: Field required" in results[1]["content"]
    assert results[2]["content"] == "there is no tool called teleport"


async def test_an_unusable_answer_is_sent_back_for_correction(
    engine: Harness, claude: FakeClaude
) -> None:
    define(engine)
    claude.says(text({"decision": "refund", "amount": -5}))
    claude.says(text({"decision": "refund", "amount": 5}))
    state = await engine.finish(await engine.start("desk", "Broken. PK-1"))
    assert state.output == {"decision": "refund", "amount": 5}
    assert "greater than or equal to 0" in claude.requests[1]["messages"][-1]["content"]


async def test_a_reply_from_the_fallback_model_can_be_continued(
    engine: Harness, claude: FakeClaude
) -> None:
    define(engine)
    handover = {
        "type": "fallback", "from": {"model": MODEL}, "to": {"model": "claude-opus-4-8"},
        "trigger": {"type": "refusal", "category": None},
    }  # fmt: skip
    claude.says(handover, tool_use("toolu_1", order="PK-1"), stop="tool_use",
                model="claude-opus-4-8")  # fmt: skip
    claude.says(text({"decision": "refund", "amount": 1500}))
    run_id = await engine.start("desk", "Broken. PK-1")
    assert (await engine.finish(run_id)).status == "completed"
    assert claude.requests[1]["messages"][1]["content"][0]["from"] == {"model": MODEL}
    _, memo = await engine.store.load(run_id)
    assert memo[1]["model"] == "claude-opus-4-8", "the trace says who really answered"


async def test_an_agent_that_never_answers_is_stopped(engine: Harness, claude: FakeClaude) -> None:
    define(engine, max_turns=2)
    for n in range(2):
        claude.says(tool_use(f"toolu_{n}", order="PK-1"), stop="tool_use")
    state = await engine.finish(await engine.start("desk", "Broken. PK-1"))
    assert state.status == "failed"
    assert state.error == {"type": "OutOfTurns", "message": "clerk had no answer after 2 turns"}


async def test_overload_is_retried_when_the_api_says_so(
    engine: Harness, claude: FakeClaude
) -> None:
    define(engine)
    claude.fails(529)
    claude.fails(429, retry_after="0.6")
    claude.says(text({"decision": "refund", "amount": 5}))
    run_id = await engine.start("desk", "Broken. PK-1")
    # Half a second is more than a worker waits for, so it gives the run up in the meantime.
    assert await engine.execute(run_id) is Ending.PARKED
    assert (await engine.finish(run_id)).status == "completed"
    assert len(claude.requests) == 3


def ask(**changes: Any) -> ChatRequest:
    question = {"model": MODEL, "messages": [{"role": "user", "content": "hi"}]}
    return ChatRequest(**(question | changes))


@pytest.mark.parametrize(
    ("status", "headers", "raises"),
    [
        (400, {}, NonRetryableError),
        (401, {}, NonRetryableError),
        (404, {}, NonRetryableError),
        (429, {"retry_after": "7"}, RetryAfter),
        (529, {"retry_after": "7"}, RetryAfter),
    ],
)
async def test_failures_are_sorted_into_hopeless_and_not(
    claude: FakeClaude, status: int, headers: dict[str, str], raises: type[Exception]
) -> None:
    claude.fails(status, **headers)
    with pytest.raises(raises) as caught:
        await chat(ask())
    assert "scripted failure" in str(caught.value)
    assert getattr(caught.value, "delay_s", 7) == 7
    assert len(claude.requests) == 1, "LangChain must not retry behind Cadence's back"


@pytest.mark.parametrize("status", [429, 500, 529])
async def test_other_failures_are_left_to_the_retry_policy(claude: FakeClaude, status: int) -> None:
    claude.fails(status)
    with pytest.raises(Exception) as caught:
        await chat(ask())
    assert not isinstance(caught.value, (NonRetryableError, RetryAfter))
    assert len(claude.requests) == 1


async def test_answers_that_must_not_be_used(claude: FakeClaude) -> None:
    details = {"type": "refusal", "category": "cyber", "explanation": None}
    claude.says(text("I will"), stop="refusal", stop_details=details)
    with pytest.raises(NonRetryableError, match=r"declined \(cyber\)"):
        await chat(ask())
    claude.says(text('{"decision": "ref'), stop="max_tokens")
    with pytest.raises(NonRetryableError, match="cut off"):
        await chat(ask(answer_schema=Verdict.model_json_schema()))
    claude.says(stop="schema_enforcement_failed")
    with pytest.raises(RuntimeError, match="fit the schema"):
        await chat(ask(answer_schema=Verdict.model_json_schema()))


async def test_mistakes_are_explained_at_once(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(NonRetryableError, match="no chat model is registered for 'gpt'"):
        await chat(ask(model="gpt"))
    monkeypatch.setenv("ANTHROPIC_BASE_URL", "http://127.0.0.1:9")
    with pytest.raises(Exception, match="Connection") as caught:
        monkeypatch.setenv("ANTHROPIC_API_KEY", "test-key")
        await chat(ask())
    assert not isinstance(caught.value, NonRetryableError), "the network may come back"


def test_a_tool_has_to_say_what_it_takes() -> None:
    @Registry().activity()
    async def vague(input: dict[str, Any]) -> None: ...

    with pytest.raises(TypeError, match="annotated with a pydantic model"):
        describe_tool(vague)
