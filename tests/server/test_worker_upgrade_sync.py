"""Unit tests for server-side Docker upgrade sync dispatch, reporting, offline retry, and cluster delete FK."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.orm import sessionmaker
from sqlmodel import SQLModel
from sqlmodel.ext.asyncio.session import AsyncSession

from gpustack.api.tenant import TenantContext
from gpustack.routes.clusters import delete_cluster
from gpustack.schemas.cluster_upgrades import (
    ClusterUpgradeAttempt,
    ClusterUpgradeAttemptPhase,
    ClusterUpgradeRun,
    ClusterUpgradeRunPhase,
    WorkerUpgradeReport,
)
from gpustack.schemas.clusters import Cluster, ClusterProvider
from gpustack.schemas.config import PredefinedConfigNoDefaults
from gpustack.schemas.principals import Principal, PrincipalType
from gpustack.schemas.workers import Maintenance, Worker, WorkerStateEnum
from gpustack.server.cluster_upgrade import (
    ATTEMPT_TIMEOUT_SECONDS,
    ClusterUpgradeController,
    READY_HOLD_SECONDS,
)
from gpustack.server.worker_upgrade_sync import (
    apply_worker_upgrade_report_in_session,
    get_pending_worker_upgrade_request_in_session,
)


async def _make_session() -> tuple[AsyncSession, Any]:
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(SQLModel.metadata.create_all)
    factory = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    return factory(), engine


async def _seed_docker_cluster(
    session: AsyncSession,
    *,
    provider: ClusterProvider = ClusterProvider.Docker,
    override: str | None = None,
) -> tuple[Principal, Cluster, Worker]:
    principal = Principal(name="org-a", kind=PrincipalType.ORG)
    session.add(principal)
    await session.flush()

    worker_cfg = (
        PredefinedConfigNoDefaults(image_name_override=override) if override else None
    )
    cluster = Cluster(
        name="docker-cluster",
        provider=provider,
        owner_principal_id=principal.id,
        worker_config=worker_cfg,
    )
    session.add(cluster)
    await session.flush()

    worker = Worker(
        name="worker-1",
        hostname="worker-1",
        ip="10.0.0.10",
        ifname="eth0",
        port=10150,
        worker_uuid="00000000-0000-0000-0000-000000000001",
        cluster_id=cluster.id,
        owner_principal_id=principal.id,
        worker_version="v2.3.0",
        upgrade_capability="self",
        state=WorkerStateEnum.READY,
        heartbeat_time=datetime.now(timezone.utc),
    )
    session.add(worker)
    await session.commit()
    return principal, cluster, worker


@pytest.mark.asyncio
async def test_sync_dispatch_and_report_by_request_id():
    session, engine = await _make_session()
    try:
        principal, cluster, worker = await _seed_docker_cluster(
            session, override="registry.local/gpustack/gpustack:v2.3.0"
        )
        run = ClusterUpgradeRun(
            cluster_id=cluster.id,
            owner_principal_id=principal.id,
            phase=ClusterUpgradeRunPhase.PREPULLING.value,
            target_image="registry.local/gpustack/gpustack:v2.4.0",
            target_version="v2.4.0",
            options={"batch_size": 1, "max_failures": 1},
        )
        session.add(run)
        await session.flush()
        cluster.active_upgrade_id = run.id
        cluster.upgrade_phase = ClusterUpgradeRunPhase.PREPULLING.value

        attempt = ClusterUpgradeAttempt(
            run_id=run.id,
            cluster_id=cluster.id,
            owner_principal_id=principal.id,
            worker_id=worker.id,
            worker_name=worker.name,
            request_id="req-docker-1",
            phase=ClusterUpgradeAttemptPhase.PREPULLING.value,
        )
        worker.upgrade_phase = ClusterUpgradeAttemptPhase.PREPULLING.value
        session.add(attempt)
        session.add(cluster)
        session.add(worker)
        await session.commit()

        # Dispatch returns {request_id, action: prepull, image} without version.
        req = await get_pending_worker_upgrade_request_in_session(
            session, worker.id, cluster.id
        )
        assert req == {
            "request_id": "req-docker-1",
            "action": "prepull",
            "image": "registry.local/gpustack/gpustack:v2.4.0",
        }
        assert "version" not in req

        # Stale / unknown request_id is discarded without modifying rows.
        accepted_stale = await apply_worker_upgrade_report_in_session(
            session,
            worker.id,
            WorkerUpgradeReport(request_id="req-unknown", phase="prepulled"),
        )
        assert accepted_stale is False
        assert attempt.phase == ClusterUpgradeAttemptPhase.PREPULLING.value

        # Valid prepulled report updates attempt, worker.upgrade_phase, and rewrites override.
        accepted = await apply_worker_upgrade_report_in_session(
            session,
            worker.id,
            WorkerUpgradeReport(
                request_id="req-docker-1", phase="prepulled", source="registry"
            ),
        )
        assert accepted is True
        assert attempt.phase == ClusterUpgradeAttemptPhase.PREPULLED.value
        assert worker.upgrade_phase == ClusterUpgradeAttemptPhase.PREPULLED.value
        assert (
            cluster.worker_config.image_name_override
            == "registry.local/gpustack/gpustack:v2.4.0"
        )
        assert run.image_override_before == "registry.local/gpustack/gpustack:v2.3.0"
        assert run.image_override_after == "registry.local/gpustack/gpustack:v2.4.0"

        # Transition attempt to requested -> dispatch returns action=switch.
        attempt.phase = ClusterUpgradeAttemptPhase.REQUESTED.value
        worker.upgrade_phase = ClusterUpgradeAttemptPhase.REQUESTED.value
        worker.maintenance = Maintenance(
            enabled=True, message="upgrading", upgrade_task_id=attempt.id
        )
        run.phase = ClusterUpgradeRunPhase.RUNNING.value
        await session.flush()

        req_switch = await get_pending_worker_upgrade_request_in_session(
            session, worker.id, cluster.id
        )
        assert req_switch == {
            "request_id": "req-docker-1",
            "action": "switch",
            "image": "registry.local/gpustack/gpustack:v2.4.0",
        }

        # Worker reporting "completed" cannot bypass server verification; it moves
        # to switching and records the prev container name for visibility.
        accepted_comp = await apply_worker_upgrade_report_in_session(
            session,
            worker.id,
            WorkerUpgradeReport(
                request_id="req-docker-1",
                phase="completed",
                prev_container_name="gpustack-worker-prev-1700000000",
            ),
        )
        assert accepted_comp is True
        assert attempt.phase == ClusterUpgradeAttemptPhase.SWITCHING.value
        assert "prev=gpustack-worker-prev-1700000000" in (attempt.message or "")
    finally:
        await session.close()
        await engine.dispose()


@pytest.mark.asyncio
async def test_k8s_cluster_never_dispatches_docker_sync_requests():
    session, engine = await _make_session()
    try:
        principal, cluster, worker = await _seed_docker_cluster(
            session, provider=ClusterProvider.Kubernetes
        )
        run = ClusterUpgradeRun(
            cluster_id=cluster.id,
            owner_principal_id=principal.id,
            phase=ClusterUpgradeRunPhase.RUNNING.value,
            target_image="gpustack/gpustack:v2.4.0",
            target_version="v2.4.0",
        )
        session.add(run)
        await session.flush()
        cluster.active_upgrade_id = run.id
        attempt = ClusterUpgradeAttempt(
            run_id=run.id,
            cluster_id=cluster.id,
            owner_principal_id=principal.id,
            worker_id=worker.id,
            worker_name=worker.name,
            request_id="req-k8s",
            phase=ClusterUpgradeAttemptPhase.REQUESTED.value,
        )
        session.add(attempt)
        session.add(cluster)
        await session.commit()

        req = await get_pending_worker_upgrade_request_in_session(
            session, worker.id, cluster.id
        )
        assert req is None
    finally:
        await session.close()
        await engine.dispose()


@pytest.mark.asyncio
async def test_offline_retry_under_paused_dispatches_on_return_and_times_out_at_20m():
    session, engine = await _make_session()
    try:
        principal, cluster, worker = await _seed_docker_cluster(session)
        t0 = datetime(2026, 12, 31, 12, 0, 0, tzinfo=timezone.utc)
        run = ClusterUpgradeRun(
            cluster_id=cluster.id,
            owner_principal_id=principal.id,
            phase=ClusterUpgradeRunPhase.PAUSED.value,
            target_image="gpustack/gpustack:v2.4.0",
            target_version="v2.4.0",
            options={"batch_size": 1, "max_failures": 1},
        )
        session.add(run)
        await session.flush()
        cluster.active_upgrade_id = run.id
        cluster.upgrade_phase = ClusterUpgradeRunPhase.PAUSED.value

        retry_attempt = ClusterUpgradeAttempt(
            run_id=run.id,
            cluster_id=cluster.id,
            owner_principal_id=principal.id,
            worker_id=worker.id,
            worker_name=worker.name,
            request_id="req-offline-retry",
            phase=ClusterUpgradeAttemptPhase.REQUESTED.value,
            started_at=t0,
        )
        session.add(retry_attempt)
        await session.flush()
        worker.upgrade_phase = ClusterUpgradeAttemptPhase.REQUESTED.value
        worker.maintenance = Maintenance(
            enabled=True, message="upgrading", upgrade_task_id=retry_attempt.id
        )
        session.add(cluster)
        session.add(worker)
        await session.commit()

        # Worker returns before 20 min and syncs -> receives switch request even while run is paused.
        req = await get_pending_worker_upgrade_request_in_session(
            session, worker.id, cluster.id
        )
        assert req == {
            "request_id": "req-offline-retry",
            "action": "switch",
            "image": "gpustack/gpustack:v2.4.0",
        }

        # If worker never returns, controller times it out at 20 min with reason=timeout.
        controller = ClusterUpgradeController(cfg=SimpleNamespace(api_port=30080))
        with patch.object(
            controller, "_check_worker_readyz", AsyncMock(return_value=False)
        ):
            await controller.reconcile_cluster_run(
                session,
                cluster,
                run,
                now=t0 + timedelta(seconds=ATTEMPT_TIMEOUT_SECONDS + 1),
            )
        assert retry_attempt.phase == ClusterUpgradeAttemptPhase.FAILED.value
        assert retry_attempt.reason == "timeout"
        assert worker.maintenance is None
    finally:
        await session.close()
        await engine.dispose()


@pytest.mark.asyncio
async def test_docker_report_failure_reason_restores_maintenance_and_preserves_prev():
    session, engine = await _make_session()
    try:
        principal, cluster, worker = await _seed_docker_cluster(session)
        run = ClusterUpgradeRun(
            cluster_id=cluster.id,
            owner_principal_id=principal.id,
            phase=ClusterUpgradeRunPhase.RUNNING.value,
            target_image="gpustack/gpustack:v2.4.0",
            target_version="v2.4.0",
        )
        session.add(run)
        await session.flush()
        cluster.active_upgrade_id = run.id
        attempt = ClusterUpgradeAttempt(
            run_id=run.id,
            cluster_id=cluster.id,
            owner_principal_id=principal.id,
            worker_id=worker.id,
            worker_name=worker.name,
            request_id="req-rb",
            phase=ClusterUpgradeAttemptPhase.SWITCHING.value,
            maintenance_before=None,
        )
        session.add(attempt)
        await session.flush()
        worker.maintenance = Maintenance(
            enabled=True, message="upgrading", upgrade_task_id=attempt.id
        )
        session.add(cluster)
        session.add(worker)
        await session.commit()

        accepted = await apply_worker_upgrade_report_in_session(
            session,
            worker.id,
            WorkerUpgradeReport(
                request_id="req-rb",
                phase="failed",
                reason="rolled_back",
                message="registration failed for 10m",
                prev_container_name="gpustack-worker-prev-1700000999",
            ),
        )
        assert accepted is True
        assert attempt.phase == ClusterUpgradeAttemptPhase.FAILED.value
        assert attempt.reason == "rolled_back"
        assert "prev=gpustack-worker-prev-1700000999" in (attempt.message or "")
        assert worker.maintenance is None
        assert worker.upgrade_phase == ClusterUpgradeAttemptPhase.FAILED.value
    finally:
        await session.close()
        await engine.dispose()


@pytest.mark.asyncio
async def test_controller_preserves_prev_name_when_appending_restart_count():
    session, engine = await _make_session()
    try:
        principal, cluster, worker = await _seed_docker_cluster(session)
        t0 = datetime(2026, 12, 31, 12, 0, 0, tzinfo=timezone.utc)
        worker.worker_version = "v2.4.0"
        worker.heartbeat_time = t0
        run = ClusterUpgradeRun(
            cluster_id=cluster.id,
            owner_principal_id=principal.id,
            phase=ClusterUpgradeRunPhase.RUNNING.value,
            target_image="gpustack/gpustack:v2.4.0",
            target_version="v2.4.0",
            options={"batch_size": 1, "max_failures": 1},
            k8s={},
        )
        session.add(run)
        await session.flush()
        cluster.active_upgrade_id = run.id
        attempt = ClusterUpgradeAttempt(
            run_id=run.id,
            cluster_id=cluster.id,
            owner_principal_id=principal.id,
            worker_id=worker.id,
            worker_name=worker.name,
            request_id="req-done",
            phase=ClusterUpgradeAttemptPhase.SWITCHING.value,
            message="prev=gpustack-worker-prev-1700000100",
            started_at=t0,
        )
        session.add(attempt)
        await session.flush()
        run.k8s = {
            "attempt_meta": {
                str(attempt.id): {
                    "ready_since": t0.isoformat(),
                    "restart_counts": {"101": 0},
                }
            }
        }
        session.add(cluster)
        session.add(run)
        session.add(worker)
        await session.commit()

        controller = ClusterUpgradeController(cfg=SimpleNamespace(api_port=30080))
        with (
            patch.object(
                controller, "_check_worker_readyz", AsyncMock(return_value=True)
            ),
            patch(
                "gpustack.server.cluster_upgrade.snapshot_worker_instance_restarts",
                AsyncMock(return_value={"101": 1}),
            ),
        ):
            worker.heartbeat_time = t0 + timedelta(seconds=READY_HOLD_SECONDS)
            await controller.reconcile_cluster_run(
                session,
                cluster,
                run,
                now=t0 + timedelta(seconds=READY_HOLD_SECONDS + 1),
            )

        assert attempt.phase == ClusterUpgradeAttemptPhase.COMPLETED.value
        assert "prev=gpustack-worker-prev-1700000100" in (attempt.message or "")
        assert "1 instance(s) restarted during upgrade" in (attempt.message or "")
    finally:
        await session.close()
        await engine.dispose()


@pytest.mark.asyncio
async def test_delete_cluster_clears_active_upgrade_id_before_delete():
    events = []
    cluster = Cluster(
        id=42,
        name="c-del",
        provider=ClusterProvider.Docker,
        owner_principal_id=None,
        active_upgrade_id=99,
    )

    async def fake_delete(self, session=None):
        events.append(("delete", self.active_upgrade_id))

    session = MagicMock()
    session.exec = AsyncMock(return_value=SimpleNamespace(first=lambda: None))

    def fake_add(obj):
        if obj is cluster:
            events.append(("add", cluster.active_upgrade_id))

    async def fake_flush():
        events.append(("flush", cluster.active_upgrade_id))

    session.add = fake_add
    session.flush = fake_flush

    ctx = TenantContext(
        user=Principal(id=1, name="admin", kind=PrincipalType.USER),
        is_platform_admin=True,
        current_principal_id=None,
        org_role=None,
    )
    with (
        patch.object(Cluster, "one_by_id", AsyncMock(return_value=cluster)),
        patch.object(Cluster, "delete", fake_delete),
    ):
        await delete_cluster(session=session, ctx=ctx, id=42)

    assert events == [
        ("add", None),
        ("flush", None),
        ("delete", None),
    ]
