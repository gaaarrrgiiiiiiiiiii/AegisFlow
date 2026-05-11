"""Stale job reclaimer for AegisFlow.

Periodically scans the Redis Streams Pending Entries List (PEL) for messages
that have been idle beyond a configurable threshold. Stale messages are
reclaimed via XAUTOCLAIM and re-processed by the current worker, ensuring
that worker crashes never leave orphaned jobs.
"""

from __future__ import annotations

import asyncio
import logging

from redis.asyncio import Redis

from app.core.config import Settings

logger = logging.getLogger(__name__)


class StaleJobReclaimer:
    """Background task that reclaims idle pending messages from dead consumers."""

    def __init__(
        self,
        settings: Settings,
        redis_client: Redis,
        consumer_name: str,
    ) -> None:
        self.settings = settings
        self.redis_client = redis_client
        self.consumer_name = consumer_name
        self._running = False

    async def run_forever(self) -> None:
        """Periodically scan and reclaim stale pending messages."""
        self._running = True
        logger.info(
            "reclaimer started interval=%ds idle_threshold=%dms consumer=%s",
            self.settings.reclaim_interval_seconds,
            self.settings.reclaim_idle_threshold_ms,
            self.consumer_name,
        )

        while self._running:
            try:
                reclaimed = await self._reclaim_once()
                if reclaimed > 0:
                    logger.info("reclaimed %d stale messages", reclaimed)
            except Exception:
                logger.exception("reclaim cycle failed")

            await asyncio.sleep(self.settings.reclaim_interval_seconds)

    async def _reclaim_once(self) -> int:
        """Execute a single reclaim cycle. Returns number of messages reclaimed."""
        reclaimed_count = 0
        start_id = "0-0"

        while True:
            # XAUTOCLAIM transfers idle messages to this consumer automatically
            result = await self.redis_client.xautoclaim(
                name=self.settings.task_stream_key,
                groupname=self.settings.task_consumer_group,
                consumername=self.consumer_name,
                min_idle_time=self.settings.reclaim_idle_threshold_ms,
                start_id=start_id,
                count=50,
            )

            # xautoclaim returns (next_start_id, [(msg_id, fields), ...], [deleted_ids])
            next_start_id, messages, _deleted_ids = result

            if not messages:
                break

            reclaimed_count += len(messages)

            for msg_id, _fields in messages:
                logger.debug("reclaimed message=%s", msg_id)

            # Continue scanning from where we left off
            if next_start_id == "0-0" or next_start_id == start_id:
                break
            start_id = next_start_id

        return reclaimed_count

    def stop(self) -> None:
        """Signal the reclaimer to stop after the current cycle."""
        self._running = False
