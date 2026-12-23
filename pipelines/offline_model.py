"""A stand-in for a language model, so that the refund desk runs without a key.

It is a LangChain chat model like any other and goes through the same adapter as Claude,
but there is no intelligence in it. It works out from the request which of the three agents
it is supposed to be, and follows the rules it finds in the prompt with regular
expressions. So its answers are the same every time, and editing the policy in the prompt
changes its decisions, which is what the regression demo is about.
"""

from __future__ import annotations

import asyncio
import json
import re
from typing import Any

from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, BaseMessage, ToolMessage
from langchain_core.outputs import ChatGeneration, ChatResult

from cadence import activity_info

_PROBLEMS = {
    "damaged": r"crack|broken|damage|dent|leak|does not (work|turn on)|stopped",
    "wrong item": r"wrong|not what i ordered|different",
    "changed mind": r"changed my mind|do not need|don't need|no longer|too big|too small|return",
}


class Overloaded(Exception):
    """What a busy API answers. The adapter treats it like the real thing."""

    status_code = 529


class OfflineModel(BaseChatModel):
    seconds: float = 0
    flaky: bool = False

    @property
    def _llm_type(self) -> str:
        return "offline"

    def bind_tools(self, tools: Any, **kwargs: Any) -> Any:
        return self.bind(tools=tools, **kwargs)

    async def _agenerate(
        self, messages: list[BaseMessage], *args: Any, **kwargs: Any
    ) -> ChatResult:
        await asyncio.sleep(self.seconds)
        return self._generate(messages, *args, **kwargs)

    def _generate(
        self, messages: list[BaseMessage], stop: Any = None, run_manager: Any = None, **kwargs: Any
    ) -> ChatResult:
        if kwargs.get("tools"):
            reply = _investigate(messages)
        elif kwargs.get("response_format"):
            reply = _decide(policy=messages[0].text, facts=json.loads(messages[1].text))
        elif self.flaky and activity_info().attempt == 1:
            raise Overloaded("the model is overloaded, try again later")
        else:
            reply = _write(json.loads(messages[1].text))
        return ChatResult(generations=[ChatGeneration(message=reply)])


def _investigate(messages: list[BaseMessage]) -> AIMessage:
    ticket = messages[1].text
    found: dict[str, Any] = {}
    used = [m for m in messages if isinstance(m, ToolMessage)]
    for result in used:
        if result.status != "error":
            found |= json.loads(result.text)
    order_id = re.search(r"\b[A-Z]{2}-\d{4}\b", ticket)
    if order_id and not used:
        return _use("shop_order", len(used), order_id=order_id[0])
    if found and "name" not in found:
        return _use("shop_customer", len(used), customer_id=found["customer_id"])
    problem = next(
        (p for p, words in _PROBLEMS.items() if re.search(words, ticket, re.I)), "unclear"
    )
    summary = (
        f"{found['name']} asks for a refund of the {found['item'].lower()}: {problem}."
        if found
        else "The customer asks for a refund, but the order cannot be found."
    )
    return _answer(
        {
            "order_id": found.get("order_id"),
            "customer": found.get("name"),
            "item": found.get("item"),
            "paid": found.get("paid"),
            "days_since_delivery": found.get("days_since_delivery"),
            "problem": problem,
            "summary": summary,
        }
    )


def _decide(policy: str, facts: dict[str, Any]) -> AIMessage:
    window = re.search(r"no more\s+than (\d+) days", policy)
    assert window, "the policy has no refund window"
    days, item = int(window[1]), (facts["item"] or "").lower()
    if facts["order_id"] is None:
        return _answer(
            {"amount": 0, "reason": "We could not find your order. Which number is on the invoice?"}
        )
    if facts["problem"] in ("damaged", "wrong item"):
        reason = f"Your {item} did not arrive as it should have, so you get back what you paid."
        return _answer({"amount": facts["paid"], "reason": reason})
    if facts["days_since_delivery"] <= days:
        reason = f"You returned your {item} within {days} days, so you get back what you paid."
        return _answer({"amount": facts["paid"], "reason": reason})
    ago = facts["days_since_delivery"]
    reason = f"We accept returns for {days} days, and your {item} arrived {ago} days ago."
    return _answer({"amount": 0, "reason": reason})


def _write(case: dict[str, Any]) -> AIMessage:
    outcome = (
        f"We have refunded Rs {case['amount']:,}."
        if case["amount"]
        else "We cannot offer a refund."
    )
    greeting = f"Dear {case['customer']}" if case["customer"] else "Hello"
    return AIMessage(f"{greeting},\n\n{outcome} {case['reason']}\n\nThe refund desk")


def _use(tool: str, nth: int, **args: Any) -> AIMessage:
    call = {"name": tool, "args": args, "id": f"call_{nth + 1}", "type": "tool_call"}
    return AIMessage("", tool_calls=[call])


def _answer(value: dict[str, Any]) -> AIMessage:
    return AIMessage(json.dumps(value))
