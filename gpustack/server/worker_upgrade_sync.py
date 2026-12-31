"""Server-side Docker worker upgrade command dispatch and status report ingestion."""

from __future__ import annotations

from datetime import datetime, timezone
import logging
from typing import Dict, Optional

from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from gpustack.k8s.upgrade import truncate_log_tail
from gpustack.schemas.cluster_upgrades import (
    ClusterUpgradeAttempt,
    ClusterUpgradeAttemptPhase,
    ClusterUpgradeRun,
    ClusterUpgradeRunPhase,
    WorkerUpgradeReport,
)
from gpustack.schemas.clusters import Cluster, ClusterProvider
from gpustack.schemas.workers import Worker
from gpustack.server.cluster_upgrade import (
    maybe_rewrite_image_override,
    recompute_run_counts,
    restore_worker_maintenance_if_owned,
)
from gpustack.server.db import async_session
from gpustack.server.services import ClusterService

logger = logging.getLogger(__name__)

_DOCKER_SYNC_DISPATCH_PHASES = (
    ClusterUpgradeAttemptPhase.PREPULLING.value,
    ClusterUpgradeAttemptPhase.REQUESTED.value,
)

_ALLOWED_DOCKER_FAILURE_REASONS = frozenset(
    {
        "rolled_back",
        "port_in_use",
        "crashloop",
        "timeout",
        "not_ready",
        "pull_failed",
        "switch_failed",
        "unverifiable",
    }
)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _format_attempt_message(
    message: Optional[str],
    *,
    prev_container_name: Optional[str] = None,
    source: Optional[str] = None,
) -> Optional[str]:
    parts = []
    if prev_container_name:
        marker = f"prev={prev_container_name}"
        if not message or marker not in message:
            parts.append(marker)
    if source:
        marker = f"source={source}"
        if not message or marker not in message:
            parts.append(marker)
    if message:
        parts.append(message)
    if not parts:
        return None
    return truncate_log_tail("; ".join(parts))


def _normalize_failure_reason(reason: Optional[str]) -> str:
    cleaned = (reason or "").strip().lower()
    if cleaned in _ALLOWED_DOCKER_FAILURE_REASONS:
        return cleaned
    return "switch_failed"


async def apply_worker_upgrade_report_in_session(
    session: AsyncSession,
    worker_id: int,
    report: WorkerUpgradeReport,
    *,
    now: Optional[datetime] = None,
) -> bool:
    """Apply a worker's upgrade report to its matching attempt row inside ``session``.

    Returns True if the report updated the attempt row, False if the report was
    unknown, stale, mismatched, or ignored.
    """
    if not report.request_id:
        return False

    res = await session.exec(
        select(ClusterUpgradeAttempt).where(
            ClusterUpgradeAttempt.request_id == report.request_id,
            ClusterUpgradeAttempt.worker_id == worker_id,
            ClusterUpgradeAttempt.deleted_at.is_(None),
        )
    )
    attempt = res.first() if res is not None else None
    if attempt is None:
        return False

    if ClusterUpgradeAttemptPhase(attempt.phase).is_terminal:
        return False

    run = await ClusterUpgradeRun.one_by_id(session, attempt.run_id)
    cluster = await Cluster.one_by_id(session, attempt.cluster_id)
    if (
        run is None
        or run.deleted_at is not None
        or ClusterUpgradeRunPhase(run.phase).is_terminal
        or cluster is None
        or cluster.deleted_at is not None
        or cluster.active_upgrade_id != run.id
    ):
        return False

    worker = await Worker.one_by_id(session, worker_id)
    tick_now = now or _utc_now()
    updated = _apply_report_transition(
        cluster=cluster,
        run=run,
        attempt=attempt,
        worker=worker,
        report=report,
        now=tick_now,
    )
    if not updated:
        return False

    att_res = await session.exec(
        select(ClusterUpgradeAttempt).where(
            ClusterUpgradeAttempt.run_id == run.id,
            ClusterUpgradeAttempt.deleted_at.is_(None),
        )
    )
    all_attempts = list(att_res.all()) if att_res is not None else [attempt]
    recompute_run_counts(run, all_attempts)

    session.add(cluster)
    session.add(run)
    session.add(attempt)
    if worker is not None:
        session.add(worker)
    return True


def _apply_report_transition(
    *,
    cluster: Cluster,
    run: ClusterUpgradeRun,
    attempt: ClusterUpgradeAttempt,
    worker: Optional[Worker],
    report: WorkerUpgradeReport,
    now: datetime,
) -> bool:
    phase = (report.phase or "").strip().lower()

    if phase == ClusterUpgradeAttemptPhase.PREPULLED.value:
        if attempt.phase not in (
            ClusterUpgradeAttemptPhase.PENDING.value,
            ClusterUpgradeAttemptPhase.PREPULLING.value,
        ):
            return False
        attempt.phase = ClusterUpgradeAttemptPhase.PREPULLED.value
        msg = _format_attempt_message(
            report.message,
            source=report.source or "registry",
        )
        if msg:
            attempt.message = msg
        if worker is not None:
            worker.upgrade_phase = ClusterUpgradeAttemptPhase.PREPULLED.value
        maybe_rewrite_image_override(cluster, run)
        return True

    if phase in (
        ClusterUpgradeAttemptPhase.SWITCHING.value,
        ClusterUpgradeAttemptPhase.COMPLETED.value,
    ):
        # Completion is exclusively written by ClusterUpgradeController after
        # verifying target version, /readyz, 60 s stability, and restart_count.
        # A worker reporting "completed" on its first post-takeover sync moves
        # the attempt into switching (if needed) and records the prev container
        # name while server verification proceeds.
        if attempt.phase not in (
            ClusterUpgradeAttemptPhase.REQUESTED.value,
            ClusterUpgradeAttemptPhase.SWITCHING.value,
        ):
            return False
        attempt.phase = ClusterUpgradeAttemptPhase.SWITCHING.value
        msg = _format_attempt_message(
            report.message,
            prev_container_name=report.prev_container_name,
        )
        if msg:
            attempt.message = msg
        if worker is not None:
            worker.upgrade_phase = ClusterUpgradeAttemptPhase.SWITCHING.value
        return True

    if phase in (
        ClusterUpgradeAttemptPhase.FAILED.value,
        ClusterUpgradeAttemptPhase.SKIPPED.value,
    ):
        if attempt.phase in (
            ClusterUpgradeAttemptPhase.PENDING.value,
            ClusterUpgradeAttemptPhase.PREPULLING.value,
        ):
            attempt.phase = ClusterUpgradeAttemptPhase.SKIPPED.value
            attempt.reason = "pull_failed"
            attempt.message = _format_attempt_message(report.message)
            attempt.finished_at = now
            if worker is not None:
                worker.upgrade_phase = ClusterUpgradeAttemptPhase.SKIPPED.value
            return True

        if attempt.phase in (
            ClusterUpgradeAttemptPhase.REQUESTED.value,
            ClusterUpgradeAttemptPhase.SWITCHING.value,
        ):
            attempt.phase = ClusterUpgradeAttemptPhase.FAILED.value
            attempt.reason = _normalize_failure_reason(report.reason)
            attempt.message = _format_attempt_message(
                report.message,
                prev_container_name=report.prev_container_name,
            )
            attempt.finished_at = now
            if worker is not None:
                restore_worker_maintenance_if_owned(worker, attempt)
                worker.upgrade_phase = ClusterUpgradeAttemptPhase.FAILED.value
            return True

    return False


async def apply_worker_upgrade_report(
    worker_id: int,
    report: WorkerUpgradeReport,
    *,
    now: Optional[datetime] = None,
) -> bool:
    """Open a DB session and apply a worker upgrade report."""
    async with async_session() as session:
        updated = await apply_worker_upgrade_report_in_session(
            session, worker_id, report, now=now
        )
        if updated:
            await session.commit()
        return updated


async def get_pending_worker_upgrade_request_in_session(
    session: AsyncSession,
    worker_id: int,
    cluster_id: int,
) -> Optional[Dict[str, str]]:
    """Query the active upgrade command for a non-Kubernetes worker, if any."""
    cluster = await Cluster.one_by_id(session, cluster_id)
    if (
        cluster is None
        or cluster.deleted_at is not None
        or cluster.provider == ClusterProvider.Kubernetes
        or cluster.active_upgrade_id is None
    ):
        return None

    run = await ClusterUpgradeRun.one_by_id(session, cluster.active_upgrade_id)
    if (
        run is None
        or run.deleted_at is not None
        or ClusterUpgradeRunPhase(run.phase).is_terminal
    ):
        return None

    att_res = await session.exec(
        select(ClusterUpgradeAttempt)
        .where(
            ClusterUpgradeAttempt.run_id == run.id,
            ClusterUpgradeAttempt.worker_id == worker_id,
            ClusterUpgradeAttempt.phase.in_(_DOCKER_SYNC_DISPATCH_PHASES),
            ClusterUpgradeAttempt.deleted_at.is_(None),
        )
        .order_by(ClusterUpgradeAttempt.id.desc())
        .limit(1)
    )
    attempt = att_res.first() if att_res is not None else None
    if attempt is None:
        return None

    action = (
        "prepull"
        if attempt.phase == ClusterUpgradeAttemptPhase.PREPULLING.value
        else "switch"
    )
    return {
        "request_id": attempt.request_id,
        "action": action,
        "image": run.target_image,
    }


async def get_pending_worker_upgrade_request(
    worker: Worker,
) -> Optional[Dict[str, str]]:
    """Return ``{request_id, action, image}`` when this worker has a pending Docker upgrade action.

    Avoids DB queries on the hot status-sync path when the worker has no active
    upgrade phase and its cluster has no claimed upgrade run.
    """
    if worker.id is None or worker.cluster_id is None:
        return None

    if worker.upgrade_phase not in _DOCKER_SYNC_DISPATCH_PHASES:
        cached_cluster = await ClusterService().get_by_id(worker.cluster_id)
        if (
            cached_cluster is None
            or cached_cluster.deleted_at is not None
            or cached_cluster.provider == ClusterProvider.Kubernetes
            or cached_cluster.active_upgrade_id is None
        ):
            return None

    async with async_session() as session:
        return await get_pending_worker_upgrade_request_in_session(
            session, worker.id, worker.cluster_id
        )
