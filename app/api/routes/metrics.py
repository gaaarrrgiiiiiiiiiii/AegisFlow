"""Metrics API route for AegisFlow observability."""

from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import get_current_user
from app.db.session import get_db_session
from app.services.metrics_service import MetricsService

router = APIRouter(prefix="/metrics")


@router.get("/summary")
async def get_metrics_summary(
    window: int = Query(default=15, ge=1, le=1440, description="Time window in minutes"),
    _current_user: str = Depends(get_current_user),
    db_session: AsyncSession = Depends(get_db_session),
) -> dict:
    """Return operational metrics: throughput, latency percentiles, error rate, and more."""
    service = MetricsService(db_session)
    return await service.compute_summary(window_minutes=window)
