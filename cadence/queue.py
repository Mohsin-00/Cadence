"""Redis: where to look for work, quickly.

Nothing here is trusted. Postgres decides who may run what, and every entry below can be
rebuilt from it, so Redis can lose data, restart, or be flushed mid-run and the cost is
latency: a worker's sweep of the `leases` table finds whatever went missing. Each method
is therefore best effort. While Redis is unreachable they do nothing, `healthy` is
False, and workers poll Postgres instead.

    ready    sorted set, scored by arrival   runs someone should claim
    delayed  sorted set, scored by due time  runs waiting out a backoff or a timer
    held     sorted set, scored by expiry    a copy of live leases, so that a dead worker
                                             is noticed in milliseconds, not at next sweep
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import AsyncIterator, Awaitable, Iterable
from datetime import datetime
from typing import Any
from uuid import UUID

import redis.asyncio as redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.exceptions import RedisError

log = logging.getLogger("cadence.queue")

_TROUBLE = (RedisError, OSError, asyncio.TimeoutError)
# After a failure, leave Redis alone for this long, doubling up to the second number. A
# Redis that hangs is worse than one that is down, since every call has to time out.
_PENALTY_S = (1.0, 30.0)


class Queue:
    def __init__(self, url: str, prefix: str) -> None:
        self._redis = redis.from_url(
            url,
            decode_responses=True,
            socket_connect_timeout=1.0,
            socket_timeout=3.0,  # must exceed the longest blocking call, which is pop's 1 s
            retry=Retry(NoBackoff(), 1),
        )
        self._ready = f"{prefix}ready"
        self._delayed = f"{prefix}delayed"
        self._held = f"{prefix}held"
        self._workers = f"{prefix}workers"
        self.log_channel = f"{prefix}log"
        self.control_channel = f"{prefix}control"
        self._skip_until = 0.0
        self._penalty_s = 0.0

    @property
    def healthy(self) -> bool:
        return self._penalty_s == 0.0

    async def close(self) -> None:
        await self._redis.aclose()

    async def _try[T](self, operation: Awaitable[T], default: T) -> T:
        if time.monotonic() < self._skip_until:
            if asyncio.iscoroutine(operation):
                operation.close()
            return default
        try:
            result = await operation
        except _TROUBLE as exc:
            if self.healthy:
                log.warning("Redis is unreachable, polling Postgres instead: %s", exc)
            if time.monotonic() >= self._skip_until:  # one step up per outage, not per caller
                self._penalty_s = min(max(self._penalty_s * 2, _PENALTY_S[0]), _PENALTY_S[1])
                self._skip_until = time.monotonic() + self._penalty_s
            return default
        if not self.healthy:
            log.info("Redis is back")
            self._penalty_s = self._skip_until = 0.0
        return result

    # --- Dispatch ------------------------------------------------------------------

    async def push(self, run_ids: Iterable[UUID]) -> None:
        """Announce that runs can be claimed. A run already waiting keeps its place."""
        entries = {str(run_id): time.time() for run_id in run_ids}
        if entries:
            await self._try(self._redis.zadd(self._ready, entries, nx=True), None)

    async def pop(self, timeout_s: float) -> UUID | None:
        """Wait for a run that might be claimable. Being told about it grants nothing."""
        hit = await self._try(self._redis.bzpopmin(self._ready, timeout_s), None)
        return UUID(str(hit[1])) if hit else None

    async def schedule(self, run_id: UUID, at: datetime) -> None:
        await self._try(self._redis.zadd(self._delayed, {str(run_id): at.timestamp()}), None)

    async def hold(self, run_ids: Iterable[UUID], ttl_s: float) -> None:
        expiry = time.time() + ttl_s
        entries = {str(run_id): expiry for run_id in run_ids}
        if entries:
            await self._try(self._redis.zadd(self._held, entries), None)

    async def let_go(self, run_id: UUID) -> None:
        await self._try(self._redis.zrem(self._held, str(run_id)), None)

    async def promote(self) -> int:
        """Move runs whose moment has come, or whose worker has died, to `ready`."""
        return await self._try(self._promote(), 0)

    async def _promote(self) -> int:
        moved = 0
        for source in (self._delayed, self._held):
            due = await self._redis.zrangebyscore(source, "-inf", time.time(), start=0, num=200)
            for run_id in map(str, due):
                # Every worker runs this loop. ZREM returns 1 to exactly one of them.
                if await self._redis.zrem(source, run_id):
                    await self._redis.zadd(self._ready, {run_id: time.time()}, nx=True)
                    moved += 1
        return moved

    # --- Doorbells -----------------------------------------------------------------

    async def ring(self, channel: str, run_id: UUID) -> None:
        """Tell listeners that a run's log has grown. They read the log to find out how."""
        await self._try(self._redis.publish(channel, str(run_id)), None)

    async def listen(self, channel: str) -> AsyncIterator[UUID]:
        """Every run id rung on a channel, reconnecting for as long as it is iterated."""
        while True:
            try:
                async with self._redis.pubsub() as pubsub:
                    await pubsub.subscribe(channel)
                    while True:
                        message = await pubsub.get_message(
                            ignore_subscribe_messages=True, timeout=5.0
                        )
                        if message is not None:
                            yield UUID(message["data"])
            except _TROUBLE:
                await asyncio.sleep(_PENALTY_S[0])

    # --- Who is alive ----------------------------------------------------------------

    async def announce(self, worker_id: str, info: dict[str, Any], ttl_s: float) -> None:
        key = f"{self._workers}:{worker_id}"
        await self._try(self._redis.set(key, json.dumps(info), px=int(ttl_s * 1000)), None)

    async def retire(self, worker_id: str) -> None:
        await self._try(self._redis.delete(f"{self._workers}:{worker_id}"), 0)

    async def workers(self) -> list[dict[str, Any]]:
        async def find() -> list[dict[str, Any]]:
            keys = [key async for key in self._redis.scan_iter(f"{self._workers}:*")]
            values = await self._redis.mget(keys) if keys else []
            return sorted((json.loads(v) for v in values if v), key=lambda w: str(w["worker_id"]))

        return await self._try(find(), [])

    async def forget_everything(self) -> None:
        """Delete all of Cadence's keys. Tests use this to prove that losing them is fine."""
        keys = [key async for key in self._redis.scan_iter(f"{self._ready[:-5]}*")]
        if keys:
            await self._redis.delete(*keys)
