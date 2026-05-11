"""Metrics computation service for AegisFlow observability."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from sqlalchemy import case, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import DeadLetterQueue, Task, TaskAttempt, TaskStatus


class MetricsService:
    """Computes operational metrics from task and attempt data."""

    def __init__(self, db_session: AsyncSession) -> None:
        self.db_session = db_session

    async def compute_summary(self, window_minutes: int = 15) -> dict:
        """Return a summary of throughput, latency, and error metrics.

        Args:
            window_minutes: Time window for rate calculations (default 15 min).

        Returns:
            Dictionary with throughput, latency percentiles, error rate,
            retry count, and DLQ depth.
        """
        cutoff = datetime.now(timezone.utc) - timedelta(minutes=window_minutes)

        # --- Throughput: tasks completed (succeeded) in the window ---
        succeeded_in_window = await self.db_session.scalar(
            select(func.count(Task.task_id)).where(
                Task.status == TaskStatus.SUCCEEDED,
                Task.updated_at >= cutoff,
            )
        ) or 0

        throughput_ops_per_min = round(succeeded_in_window / max(window_minutes, 1), 2)

        # --- Total task counts by status ---
        status_counts = dict(
            (await self.db_session.execute(
                select(Task.status, func.count(Task.task_id)).group_by(Task.status)
            )).all()
        )
        total_tasks = sum(status_counts.values())

        # --- Latency percentiles: enqueue-to-completion for succeeded tasks ---
        # We compute latency as (attempt.ended_at - task.created_at) in seconds
        latency_subquery = (
            select(
                func.extract(
                    "epoch",
                    TaskAttempt.ended_at - Task.created_at,
                ).label("latency_seconds")
            )
            .join(Task, TaskAttempt.task_id == Task.task_id)
            .where(
                TaskAttempt.result_code == "success",
                TaskAttempt.ended_at.isnot(None),
                Task.updated_at >= cutoff,
            )
            .subquery()
        )

        latency_stats = (
            await self.db_session.execute(
                select(
                    func.count(latency_subquery.c.latency_seconds).label("count"),
                    func.avg(latency_subquery.c.latency_seconds).label("avg"),
                    func.min(latency_subquery.c.latency_seconds).label("min"),
                    func.max(latency_subquery.c.latency_seconds).label("max"),
                )
            )
        ).one()

        latency_count = latency_stats.count or 0
        avg_latency_ms = round((latency_stats.avg or 0) * 1000, 2)
        min_latency_ms = round((latency_stats.min or 0) * 1000, 2)
        max_latency_ms = round((latency_stats.max or 0) * 1000, 2)

        # --- Approximate percentiles using ordered latencies ---
        p50_ms, p95_ms, p99_ms = 0.0, 0.0, 0.0
        if latency_count > 0:
            all_latencies = (
                await self.db_session.execute(
                    select(latency_subquery.c.latency_seconds).order_by(
                        latency_subquery.c.latency_seconds
                    )
                )
            ).scalars().all()

            p50_ms = round(all_latencies[int(len(all_latencies) * 0.50)] * 1000, 2)
            p95_ms = round(all_latencies[min(int(len(all_latencies) * 0.95), len(all_latencies) - 1)] * 1000, 2)
            p99_ms = round(all_latencies[min(int(len(all_latencies) * 0.99), len(all_latencies) - 1)] * 1000, 2)

        # --- Error rate ---
        failed_count = status_counts.get(TaskStatus.FAILED, 0) + status_counts.get(TaskStatus.DEAD_LETTER, 0)
        error_rate = round(failed_count / max(total_tasks, 1) * 100, 2)

        # --- Retry count: attempts with result_code='retry_scheduled' in the window ---
        retry_count = await self.db_session.scalar(
            select(func.count(TaskAttempt.attempt_id)).where(
                TaskAttempt.result_code == "retry_scheduled",
                TaskAttempt.started_at >= cutoff,
            )
        ) or 0

        # --- DLQ depth ---
        dlq_depth = await self.db_session.scalar(
            select(func.count(DeadLetterQueue.dlq_id)).where(
                DeadLetterQueue.replayed_at.is_(None),
            )
        ) or 0

        # --- Active workers (distinct worker_ids with recent activity) ---
        active_workers = await self.db_session.scalar(
            select(func.count(func.distinct(TaskAttempt.worker_id))).where(
                TaskAttempt.started_at >= cutoff,
            )
        ) or 0

        return {
            "window_minutes": window_minutes,
            "throughput_ops_per_min": throughput_ops_per_min,
            "total_tasks": total_tasks,
            "status_breakdown": {s.value: c for s, c in status_counts.items()},
            "latency": {
                "sample_count": latency_count,
                "avg_ms": avg_latency_ms,
                "min_ms": min_latency_ms,
                "max_ms": max_latency_ms,
                "p50_ms": p50_ms,
                "p95_ms": p95_ms,
                "p99_ms": p99_ms,
            },
            "error_rate_percent": error_rate,
            "retry_count": retry_count,
            "dlq_depth": dlq_depth,
            "active_workers": active_workers,
        }
