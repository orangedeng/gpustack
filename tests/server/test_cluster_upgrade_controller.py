"""Unit tests for ClusterUpgradeController state machine, recovery, and convergence."""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.orm import sessionmaker
from sqlmodel import SQLModel
from sqlmodel.ext.asyncio.session import AsyncSession

from gpustack.k8s.upgrade import ActiveHelperPodInfo, BootstrapApplyResult
from gpustack.schemas.cluster_upgrades import (
    ClusterUpgradeAttempt,
    ClusterUpgradeAttemptPhase,
    ClusterUpgradeRun,
    ClusterUpgradeRunPhase,
)
from gpustack.schemas.clusters import Cluster, ClusterProvider
from gpustack.schemas.config import PredefinedConfigNoDefaults
from gpustack.schemas.models import Model, ModelInstance
from gpustack.schemas.principals import Principal, PrincipalType
from gpustack.schemas.workers import Maintenance, Worker, WorkerStateEnum
from gpustack.server.cluster_upgrade import (
    ATTEMPT_TIMEOUT_SECONDS,
    HELPER_SILENT_TIMEOUT_SECONDS,
    HELPER_STALE_SECONDS,
    PENDING_TIMEOUT_SECONDS,
    READY_HOLD_SECONDS,
    ClusterUpgradeController,
)
from gpustack.server.cluster_upgrade_utils import should_enable_upgrade_gate


@pytest_asyncio.fixture
async def db_session():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    tables = [
        Principal.__table__,
        Cluster.__table__,
        Worker.__table__,
        Model.__table__,
        ModelInstance.__table__,
        ClusterUpgradeRun.__table__,
        ClusterUpgradeAttempt.__table__,
    ]
    async with engine.begin() as conn:
        await conn.run_sync(lambda c: SQLModel.metadata.create_all(c, tables=tables))
    factory = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    async with factory() as session:
        yield session
    await engine.dispose()


async def _seed_k8s_cluster(
    session: AsyncSession,
    *,
    worker_versions=("v2.3.1", "v2.3.1"),
    image_override=None,
):
    org = Principal(name="org-ctrl", kind=PrincipalType.ORG)
    session.add(org)
    await session.flush()

    cluster = Cluster(
        name="k8s-1",
        provider=ClusterProvider.Kubernetes,
        owner_principal_id=org.id,
        server_url="http://server:30080",
        registration_token="reg-token",
        worker_config=(
            PredefinedConfigNoDefaults(image_name_override=image_override)
            if image_override
            else None
        ),
    )
    session.add(cluster)
    await session.flush()

    now = datetime(2026, 12, 31, 12, 0, tzinfo=timezone.utc)
    workers = []
    for idx, ver in enumerate(worker_versions, start=1):
        w = Worker(
            name=f"node-{idx}",
            hostname=f"node-{idx}",
            ip=f"10.0.0.{idx}",
            ifname="eth0",
            port=10150,
            worker_uuid=f"uuid-{idx}",
            cluster_id=cluster.id,
            owner_principal_id=org.id,
            state=WorkerStateEnum.READY,
            worker_version=ver,
            heartbeat_time=now,
        )
        session.add(w)
        workers.append(w)
    await session.flush()
    return org, cluster, workers, now


def _make_controller(readyz_ok=True):
    ctrl = ClusterUpgradeController(SimpleNamespace(api_port=30080))
    ctrl._check_worker_readyz = AsyncMock(return_value=readyz_ok)

    class _FakeK8sCtx:
        async def __aenter__(self):
            return SimpleNamespace()

        async def __aexit__(self, *args):
            return False

    ctrl._open_k8s_client = lambda cluster: _FakeK8sCtx()
    return ctrl


@pytest.mark.asyncio
async def test_unclaimed_run_is_not_advanced(db_session):
    org, cluster, workers, now = await _seed_k8s_cluster(db_session)
    run = ClusterUpgradeRun(
        cluster_id=cluster.id,
        owner_principal_id=org.id,
        phase=ClusterUpgradeRunPhase.PENDING.value,
        target_image="gpustack/gpustack:v2.4.0",
        target_version="v2.4.0",
    )
    db_session.add(run)
    await db_session.commit()

    ctrl = _make_controller()
    # active_upgrade_id is None, so controller must not advance run.
    await ctrl.reconcile_cluster_run(db_session, cluster, run, now=now)
    assert run.phase == ClusterUpgradeRunPhase.PENDING.value


@pytest.mark.asyncio
async def test_pending_timeout_only_fires_when_helper_pod_absent(
    db_session, monkeypatch
):
    org, cluster, workers, now = await _seed_k8s_cluster(db_session)
    run = ClusterUpgradeRun(
        cluster_id=cluster.id,
        owner_principal_id=org.id,
        phase=ClusterUpgradeRunPhase.PENDING.value,
        target_image="gpustack/gpustack:v2.4.0",
        target_version="v2.4.0",
        created_at=now - timedelta(seconds=PENDING_TIMEOUT_SECONDS + 30),
    )
    db_session.add(run)
    await db_session.flush()
    cluster.active_upgrade_id = run.id
    attempt = ClusterUpgradeAttempt(
        run_id=run.id,
        cluster_id=cluster.id,
        owner_principal_id=org.id,
        worker_id=workers[0].id,
        worker_name=workers[0].name,
        request_id="req-pending-1",
        phase=ClusterUpgradeAttemptPhase.PENDING.value,
    )
    db_session.add(attempt)
    await db_session.commit()

    ctrl = _make_controller()
    # Case 1: helper pod already exists -> does NOT fail on timeout, advances to prepulling.
    monkeypatch.setattr(
        "gpustack.server.cluster_upgrade.has_active_helper_pod",
        AsyncMock(return_value=True),
    )
    await ctrl.reconcile_cluster_run(db_session, cluster, run, now=now)
    assert run.phase == ClusterUpgradeRunPhase.PREPULLING.value
    assert cluster.active_upgrade_id == run.id

    # Case 2: helper pod absent and creation fails after 10 min -> fails and releases claim.
    run.phase = ClusterUpgradeRunPhase.PENDING.value
    attempt.phase = ClusterUpgradeAttemptPhase.PENDING.value
    db_session.add(run)
    db_session.add(attempt)
    await db_session.commit()

    monkeypatch.setattr(
        "gpustack.server.cluster_upgrade.has_active_helper_pod",
        AsyncMock(return_value=False),
    )
    monkeypatch.setattr(
        "gpustack.server.cluster_upgrade.create_helper_pod",
        AsyncMock(side_effect=RuntimeError("apiserver down")),
    )
    await ctrl.reconcile_cluster_run(db_session, cluster, run, now=now)
    assert run.phase == ClusterUpgradeRunPhase.FAILED.value
    assert cluster.active_upgrade_id is None


@pytest.mark.asyncio
async def test_k8s_full_lifecycle_prepull_override_helm_batch_ready_60s_and_restart_count(
    db_session, monkeypatch
):
    org, cluster, workers, now = await _seed_k8s_cluster(
        db_session,
        worker_versions=("v2.3.1", "v2.3.1"),
        image_override="myreg.io/gpustack/gpustack:v2.3.1",
    )
    # Seed a ModelInstance on worker 0 so we verify restart_count comparison.
    model = Model(
        name="m1",
        source="huggingface",
        cluster_id=cluster.id,
        owner_principal_id=org.id,
        backend="vllm",
        replicas=1,
    )
    db_session.add(model)
    await db_session.flush()
    mi = ModelInstance(
        name="m1-inst",
        source="huggingface",
        model_id=model.id,
        model_name=model.name,
        cluster_id=cluster.id,
        owner_principal_id=org.id,
        worker_id=workers[0].id,
        worker_name=workers[0].name,
        restart_count=1,
    )
    db_session.add(mi)

    run = ClusterUpgradeRun(
        cluster_id=cluster.id,
        owner_principal_id=org.id,
        phase=ClusterUpgradeRunPhase.PENDING.value,
        target_image="myreg.io/gpustack/gpustack:v2.4.0",
        target_version="v2.4.0",
        options={"batch_size": 1, "max_failures": 1},
        apply_params={
            "gpu_vendors": ["nvidia"],
            "cpu_worker_enabled": True,
            "server_url": "http://server:30080",
        },
        k8s={"namespace": "gpustack-system"},
    )
    db_session.add(run)
    await db_session.flush()
    cluster.active_upgrade_id = run.id
    attempts = []
    for idx, w in enumerate(workers, start=1):
        a = ClusterUpgradeAttempt(
            run_id=run.id,
            cluster_id=cluster.id,
            owner_principal_id=org.id,
            worker_id=w.id,
            worker_name=w.name,
            request_id=f"req-{idx}",
            phase=ClusterUpgradeAttemptPhase.PENDING.value,
            from_version=w.worker_version,
        )
        db_session.add(a)
        attempts.append(a)
    await db_session.commit()

    ctrl = _make_controller(readyz_ok=True)
    create_helper_mock = AsyncMock(return_value="gpustack-upgrade-helper-1")
    monkeypatch.setattr(
        "gpustack.server.cluster_upgrade.has_active_helper_pod",
        AsyncMock(return_value=False),
    )
    monkeypatch.setattr(
        "gpustack.server.cluster_upgrade.create_helper_pod", create_helper_mock
    )

    # 1. Pending -> prepulling
    await ctrl.reconcile_cluster_run(db_session, cluster, run, now=now)
    assert run.phase == ClusterUpgradeRunPhase.PREPULLING.value
    assert all(a.phase == ClusterUpgradeAttemptPhase.PREPULLING.value for a in attempts)
    assert (
        cluster.worker_config.image_name_override == "myreg.io/gpustack/gpustack:v2.3.1"
    )

    # 2. First worker prepulled -> override rewritten, helm NOT triggered yet because node-2 still prepulling
    attempts[0].phase = ClusterUpgradeAttemptPhase.PREPULLED.value
    db_session.add(attempts[0])
    await db_session.commit()

    apply_mock = AsyncMock(
        return_value=BootstrapApplyResult(
            pod_name="gpustack-bootstrap-1",
            desired_revision="rev-new",
            chart_digest="cd1",
            operator_image="op:v1",
            namespace="gpustack-system",
        )
    )
    monkeypatch.setattr(
        "gpustack.server.cluster_upgrade.apply_manifest_via_bootstrap_pod", apply_mock
    )
    monkeypatch.setattr(
        "gpustack.server.cluster_upgrade.build_upgrade_template_config",
        AsyncMock(return_value=SimpleNamespace()),
    )
    verify_mock = AsyncMock(return_value=(False, 1, 2))
    monkeypatch.setattr(
        "gpustack.server.cluster_upgrade.verify_prepull_pods_ready", verify_mock
    )

    await ctrl.reconcile_cluster_run(
        db_session, cluster, run, now=now + timedelta(seconds=10)
    )
    assert (
        cluster.worker_config.image_name_override == "myreg.io/gpustack/gpustack:v2.4.0"
    )
    assert run.image_override_before == "myreg.io/gpustack/gpustack:v2.3.1"
    assert run.image_override_after == "myreg.io/gpustack/gpustack:v2.4.0"
    apply_mock.assert_not_awaited()

    # 3. Second worker prepulled -> server verifies prepull pods; while not ready, helm waits
    attempts[1].phase = ClusterUpgradeAttemptPhase.PREPULLED.value
    db_session.add(attempts[1])
    await db_session.commit()

    await ctrl.reconcile_cluster_run(
        db_session, cluster, run, now=now + timedelta(seconds=20)
    )
    apply_mock.assert_not_awaited()

    # Once verified -> helm triggered
    verify_mock.return_value = (True, 2, 2)
    await ctrl.reconcile_cluster_run(
        db_session, cluster, run, now=now + timedelta(seconds=30)
    )
    apply_mock.assert_awaited_once()
    assert run.k8s["bootstrap_pod_name"] == "gpustack-bootstrap-1"

    # 4. Bootstrap succeeds -> run enters running
    monkeypatch.setattr(
        "gpustack.server.cluster_upgrade.check_bootstrap_status",
        AsyncMock(return_value=("succeeded", None)),
    )
    await ctrl.reconcile_cluster_run(
        db_session, cluster, run, now=now + timedelta(seconds=40)
    )
    assert run.phase == ClusterUpgradeRunPhase.RUNNING.value

    # 5. Running dispatches batch_size=1 -> worker 0 becomes requested with maintenance
    await ctrl.reconcile_cluster_run(
        db_session, cluster, run, now=now + timedelta(seconds=45)
    )
    await db_session.refresh(workers[0])
    assert attempts[0].phase == ClusterUpgradeAttemptPhase.REQUESTED.value
    assert attempts[1].phase == ClusterUpgradeAttemptPhase.PREPULLED.value
    assert workers[0].maintenance.enabled is True
    assert workers[0].maintenance.upgrade_task_id == attempts[0].id

    # 6. Worker 0 re-registers with v2.4.0, instance restarted once; needs 60s hold
    attempts[0].phase = ClusterUpgradeAttemptPhase.SWITCHING.value
    workers[0].worker_version = "v2.4.0"
    workers[0].heartbeat_time = now + timedelta(seconds=50)
    mi.restart_count = 2
    db_session.add_all([attempts[0], workers[0], mi])
    await db_session.commit()

    t_ready = now + timedelta(seconds=50)
    await ctrl.reconcile_cluster_run(db_session, cluster, run, now=t_ready)
    assert attempts[0].phase == ClusterUpgradeAttemptPhase.SWITCHING.value

    # After 60s hold -> attempt 0 completes, maintenance restored, restart noted, worker 1 dispatched!
    t_done = t_ready + timedelta(seconds=READY_HOLD_SECONDS + 1)
    workers[0].heartbeat_time = t_done
    db_session.add(workers[0])
    await db_session.commit()

    await ctrl.reconcile_cluster_run(db_session, cluster, run, now=t_done)
    await db_session.refresh(workers[0])
    assert attempts[0].phase == ClusterUpgradeAttemptPhase.COMPLETED.value
    assert "1 instance(s) restarted" in (attempts[0].message or "")
    assert workers[0].maintenance is None
    assert attempts[1].phase == ClusterUpgradeAttemptPhase.REQUESTED.value

    # 7. Admin overrides worker 1 maintenance (clears upgrade_task_id); completion must NOT overwrite admin!
    workers[1].maintenance = Maintenance(
        enabled=True, message="admin hold", upgrade_task_id=None
    )
    workers[1].worker_version = "v2.4.0"
    workers[1].heartbeat_time = t_done + timedelta(seconds=5)
    attempts[1].phase = ClusterUpgradeAttemptPhase.SWITCHING.value
    db_session.add_all([workers[1], attempts[1]])
    await db_session.commit()

    t_w2_ready = t_done + timedelta(seconds=5)
    await ctrl.reconcile_cluster_run(db_session, cluster, run, now=t_w2_ready)
    t_w2_done = t_w2_ready + timedelta(seconds=READY_HOLD_SECONDS + 1)
    workers[1].heartbeat_time = t_w2_done
    db_session.add(workers[1])
    await db_session.commit()

    await ctrl.reconcile_cluster_run(db_session, cluster, run, now=t_w2_done)
    await db_session.refresh(workers[1])
    assert attempts[1].phase == ClusterUpgradeAttemptPhase.COMPLETED.value
    assert workers[1].maintenance is not None
    assert workers[1].maintenance.enabled is True
    assert workers[1].maintenance.message == "admin hold"
    assert run.phase == ClusterUpgradeRunPhase.COMPLETED.value
    assert cluster.active_upgrade_id is None


@pytest.mark.asyncio
async def test_helper_2min_watchdog_recreates_helper_pod(db_session, monkeypatch):
    org, cluster, workers, now = await _seed_k8s_cluster(db_session)
    stale_seen_at = (now - timedelta(seconds=HELPER_STALE_SECONDS + 10)).isoformat()
    run = ClusterUpgradeRun(
        cluster_id=cluster.id,
        owner_principal_id=org.id,
        phase=ClusterUpgradeRunPhase.PREPULLING.value,
        target_image="gpustack/gpustack:v2.4.0",
        target_version="v2.4.0",
        started_at=now - timedelta(seconds=HELPER_STALE_SECONDS + 30),
        apply_params={"server_url": "http://server:30080"},
        k8s={
            "namespace": "gpustack-system",
            "helper_pod_name": "gpustack-upgrade-helper-old",
            "helper_seen_at": stale_seen_at,
        },
    )
    db_session.add(run)
    await db_session.flush()
    cluster.active_upgrade_id = run.id
    db_session.add(
        ClusterUpgradeAttempt(
            run_id=run.id,
            cluster_id=cluster.id,
            owner_principal_id=org.id,
            worker_id=workers[0].id,
            worker_name=workers[0].name,
            request_id="req-w",
            phase=ClusterUpgradeAttemptPhase.PREPULLING.value,
        )
    )
    await db_session.commit()

    recreate_mock = AsyncMock(return_value="gpustack-upgrade-helper-new")
    monkeypatch.setattr(
        "gpustack.server.cluster_upgrade.create_helper_pod", recreate_mock
    )
    active_pod_mock = AsyncMock(
        return_value=ActiveHelperPodInfo(
            name="gpustack-upgrade-helper-old",
            phase="Pending",
            waiting_reason="ContainerCreating",
            is_container_creating=True,
        )
    )
    monkeypatch.setattr(
        "gpustack.server.cluster_upgrade.get_active_helper_pod", active_pod_mock
    )

    ctrl = _make_controller()
    # Active helper Pod exists at 2 min silence -> do NOT recreate; record helper_silent_since.
    await ctrl.reconcile_cluster_run(db_session, cluster, run, now=now)
    recreate_mock.assert_not_awaited()
    assert run.k8s["helper_silent_since"] == now.isoformat()
    assert run.k8s["helper_seen_at"] == stale_seen_at

    # Subsequent tick before 30 min -> still do NOT recreate or overwrite helper_silent_since.
    await ctrl.reconcile_cluster_run(
        db_session, cluster, run, now=now + timedelta(minutes=5)
    )
    recreate_mock.assert_not_awaited()
    assert run.k8s["helper_silent_since"] == now.isoformat()

    # Once no active Pending/Running Pod exists -> recreate and clear helper_silent_since.
    active_pod_mock.return_value = None
    t_recreate = now + timedelta(minutes=6)
    await ctrl.reconcile_cluster_run(db_session, cluster, run, now=t_recreate)
    recreate_mock.assert_awaited_once()
    assert run.k8s["helper_pod_name"] == "gpustack-upgrade-helper-new"
    assert "helper_silent_since" not in run.k8s
    assert run.k8s["helper_seen_at"] == t_recreate.isoformat()


@pytest.mark.asyncio
async def test_helper_pending_silent_30min_fails_run_with_pull_reason(
    db_session, monkeypatch
):
    org, cluster, workers, now = await _seed_k8s_cluster(db_session)
    silent_since = now - timedelta(seconds=HELPER_SILENT_TIMEOUT_SECONDS + 5)
    run = ClusterUpgradeRun(
        cluster_id=cluster.id,
        owner_principal_id=org.id,
        phase=ClusterUpgradeRunPhase.PREPULLING.value,
        target_image="gpustack/gpustack:v2.4.0",
        target_version="v2.4.0",
        started_at=silent_since - timedelta(minutes=2),
        apply_params={"server_url": "http://server:30080"},
        k8s={
            "namespace": "gpustack-system",
            "helper_pod_name": "gpustack-upgrade-helper-pending",
            "helper_seen_at": (silent_since - timedelta(minutes=2)).isoformat(),
            "helper_silent_since": silent_since.isoformat(),
        },
    )
    db_session.add(run)
    await db_session.flush()
    cluster.active_upgrade_id = run.id
    db_session.add(
        ClusterUpgradeAttempt(
            run_id=run.id,
            cluster_id=cluster.id,
            owner_principal_id=org.id,
            worker_id=workers[0].id,
            worker_name=workers[0].name,
            request_id="req-pending-helper",
            phase=ClusterUpgradeAttemptPhase.PREPULLING.value,
        )
    )
    await db_session.commit()

    recreate_mock = AsyncMock(return_value="should-not-be-created")
    delete_mock = AsyncMock()
    monkeypatch.setattr(
        "gpustack.server.cluster_upgrade.create_helper_pod", recreate_mock
    )
    monkeypatch.setattr(
        "gpustack.server.cluster_upgrade.delete_helper_pod", delete_mock
    )
    monkeypatch.setattr(
        "gpustack.server.cluster_upgrade.get_active_helper_pod",
        AsyncMock(
            return_value=ActiveHelperPodInfo(
                name="gpustack-upgrade-helper-pending",
                phase="Pending",
                waiting_reason="ImagePullBackOff",
                waiting_message="Back-off pulling image gpustack/gpustack:v2.4.0",
                is_container_creating=False,
            )
        ),
    )
    monkeypatch.setattr(
        "gpustack.server.cluster_upgrade.read_pod_event_reason",
        AsyncMock(return_value="Failed: ErrImagePull manifest unknown"),
    )

    ctrl = _make_controller()
    await ctrl.reconcile_cluster_run(db_session, cluster, run, now=now)

    recreate_mock.assert_not_awaited()
    delete_mock.assert_not_awaited()
    assert run.phase == ClusterUpgradeRunPhase.FAILED.value
    assert run.k8s["reason"] == "helper_unavailable"
    assert "helper_unavailable" in (run.message or "")
    assert "ImagePullBackOff" in (run.message or "")
    assert "ErrImagePull manifest unknown" in (run.message or "")
    assert cluster.active_upgrade_id is None
    assert cluster.upgrade_phase == ClusterUpgradeRunPhase.FAILED.value


@pytest.mark.asyncio
async def test_helper_running_silent_30min_deletes_and_recreates_pod(
    db_session, monkeypatch
):
    org, cluster, workers, now = await _seed_k8s_cluster(db_session)
    silent_since = now - timedelta(seconds=HELPER_SILENT_TIMEOUT_SECONDS + 5)
    run = ClusterUpgradeRun(
        cluster_id=cluster.id,
        owner_principal_id=org.id,
        phase=ClusterUpgradeRunPhase.PREPULLING.value,
        target_image="gpustack/gpustack:v2.4.0",
        target_version="v2.4.0",
        started_at=silent_since - timedelta(minutes=2),
        apply_params={"server_url": "http://server:30080"},
        k8s={
            "namespace": "gpustack-system",
            "helper_pod_name": "gpustack-upgrade-helper-stuck",
            "helper_seen_at": (silent_since - timedelta(minutes=2)).isoformat(),
            "helper_silent_since": silent_since.isoformat(),
        },
    )
    db_session.add(run)
    await db_session.flush()
    cluster.active_upgrade_id = run.id
    db_session.add(
        ClusterUpgradeAttempt(
            run_id=run.id,
            cluster_id=cluster.id,
            owner_principal_id=org.id,
            worker_id=workers[0].id,
            worker_name=workers[0].name,
            request_id="req-running-helper",
            phase=ClusterUpgradeAttemptPhase.PREPULLING.value,
        )
    )
    await db_session.commit()

    delete_mock = AsyncMock()
    recreate_mock = AsyncMock(return_value="gpustack-upgrade-helper-reborn")
    monkeypatch.setattr(
        "gpustack.server.cluster_upgrade.delete_helper_pod", delete_mock
    )
    monkeypatch.setattr(
        "gpustack.server.cluster_upgrade.create_helper_pod", recreate_mock
    )
    monkeypatch.setattr(
        "gpustack.server.cluster_upgrade.get_active_helper_pod",
        AsyncMock(
            return_value=ActiveHelperPodInfo(
                name="gpustack-upgrade-helper-stuck",
                phase="Running",
                waiting_reason=None,
                waiting_message=None,
                is_container_creating=False,
            )
        ),
    )

    ctrl = _make_controller()
    await ctrl.reconcile_cluster_run(db_session, cluster, run, now=now)

    delete_mock.assert_awaited_once()
    assert delete_mock.await_args.args[1:] == (
        "gpustack-system",
        "gpustack-upgrade-helper-stuck",
    )
    recreate_mock.assert_awaited_once()
    assert run.phase == ClusterUpgradeRunPhase.PREPULLING.value
    assert cluster.active_upgrade_id == run.id
    assert run.k8s["helper_pod_name"] == "gpustack-upgrade-helper-reborn"
    assert "helper_silent_since" not in run.k8s
    assert run.k8s["helper_seen_at"] == now.isoformat()


@pytest.mark.asyncio
async def test_auto_rules_self_heal_worker_removed_and_paused_retry_prepull(db_session):
    org, cluster, workers, now = await _seed_k8s_cluster(
        db_session, worker_versions=("v2.4.0", "v2.3.1")
    )
    run = ClusterUpgradeRun(
        cluster_id=cluster.id,
        owner_principal_id=org.id,
        phase=ClusterUpgradeRunPhase.PAUSED.value,
        target_image="gpustack/gpustack:v2.4.0",
        target_version="v2.4.0",
        k8s={
            "namespace": "gpustack-system",
            "helper_seen_at": now.isoformat(),
        },
    )
    db_session.add(run)
    await db_session.flush()
    cluster.active_upgrade_id = run.id

    # Attempt 1: failed, but worker 0 is already READY on v2.4.0 -> self-heals to completed(recovered)
    a1 = ClusterUpgradeAttempt(
        run_id=run.id,
        cluster_id=cluster.id,
        owner_principal_id=org.id,
        worker_id=workers[0].id,
        worker_name=workers[0].name,
        request_id="req-heal",
        phase=ClusterUpgradeAttemptPhase.FAILED.value,
        reason="not_ready",
    )
    # Attempt 2: worker_id is None (deleted worker) -> skipped(worker_removed)
    a2 = ClusterUpgradeAttempt(
        run_id=run.id,
        cluster_id=cluster.id,
        owner_principal_id=org.id,
        worker_id=None,
        worker_name="gone-node",
        request_id="req-gone",
        phase=ClusterUpgradeAttemptPhase.FAILED.value,
        reason="not_ready",
    )
    # Attempt 3: retried pull_failed attempt now prepulled under paused -> auto-advances to requested
    a3 = ClusterUpgradeAttempt(
        run_id=run.id,
        cluster_id=cluster.id,
        owner_principal_id=org.id,
        worker_id=workers[1].id,
        worker_name=workers[1].name,
        request_id="req-retry-pull",
        phase=ClusterUpgradeAttemptPhase.PREPULLED.value,
    )
    db_session.add_all([a1, a2, a3])
    await db_session.flush()
    run.k8s = {**run.k8s, "retried_prepull_ids": [a3.id]}
    db_session.add(run)
    await db_session.commit()

    ctrl = _make_controller()
    await ctrl.reconcile_cluster_run(db_session, cluster, run, now=now)
    assert a1.phase == ClusterUpgradeAttemptPhase.COMPLETED.value
    assert a1.message == "recovered"
    assert a2.phase == ClusterUpgradeAttemptPhase.SKIPPED.value
    assert a2.reason == "worker_removed"
    assert a3.phase == ClusterUpgradeAttemptPhase.REQUESTED.value


@pytest.mark.asyncio
async def test_failure_threshold_all_skipped_and_timeout(db_session):
    org, cluster, workers, now = await _seed_k8s_cluster(db_session)
    run = ClusterUpgradeRun(
        cluster_id=cluster.id,
        owner_principal_id=org.id,
        phase=ClusterUpgradeRunPhase.RUNNING.value,
        target_image="gpustack/gpustack:v2.4.0",
        target_version="v2.4.0",
        options={"batch_size": 1, "max_failures": 1},
        k8s={"namespace": "gpustack-system", "helper_seen_at": now.isoformat()},
    )
    db_session.add(run)
    await db_session.flush()
    cluster.active_upgrade_id = run.id
    a1 = ClusterUpgradeAttempt(
        run_id=run.id,
        cluster_id=cluster.id,
        owner_principal_id=org.id,
        worker_id=workers[0].id,
        worker_name=workers[0].name,
        request_id="req-timeout",
        phase=ClusterUpgradeAttemptPhase.SWITCHING.value,
        started_at=now - timedelta(seconds=ATTEMPT_TIMEOUT_SECONDS + 5),
    )
    a2 = ClusterUpgradeAttempt(
        run_id=run.id,
        cluster_id=cluster.id,
        owner_principal_id=org.id,
        worker_id=workers[1].id,
        worker_name=workers[1].name,
        request_id="req-queued",
        phase=ClusterUpgradeAttemptPhase.PREPULLED.value,
    )
    db_session.add_all([a1, a2])
    await db_session.commit()

    ctrl = _make_controller(readyz_ok=False)
    await ctrl.reconcile_cluster_run(db_session, cluster, run, now=now)
    assert a1.phase == ClusterUpgradeAttemptPhase.FAILED.value
    assert a1.reason == "not_ready"
    assert run.phase == ClusterUpgradeRunPhase.PAUSED.value
    assert a2.phase == ClusterUpgradeAttemptPhase.PREPULLED.value
    assert cluster.active_upgrade_id == run.id

    # All skipped -> failed(nothing_upgraded)
    a1.phase = ClusterUpgradeAttemptPhase.SKIPPED.value
    a1.reason = "user"
    a2.phase = ClusterUpgradeAttemptPhase.SKIPPED.value
    a2.reason = "user"
    run.phase = ClusterUpgradeRunPhase.RUNNING.value
    db_session.add_all([a1, a2, run])
    await db_session.commit()

    await ctrl.reconcile_cluster_run(db_session, cluster, run, now=now)
    assert run.phase == ClusterUpgradeRunPhase.FAILED.value
    assert run.message == "nothing_upgraded"
    assert cluster.active_upgrade_id is None


@pytest.mark.asyncio
async def test_convergence_gate_rules(db_session):
    org, cluster, workers, now = await _seed_k8s_cluster(
        db_session, worker_versions=("v2.3.1", "v2.4.0")
    )
    # No runs -> gate off
    assert await should_enable_upgrade_gate(db_session, cluster, "v2.4.0") is False

    # Completed run with a skipped attempt and outdated worker -> gate stays ON
    run = ClusterUpgradeRun(
        cluster_id=cluster.id,
        owner_principal_id=org.id,
        phase=ClusterUpgradeRunPhase.COMPLETED.value,
        target_image="gpustack/gpustack:v2.4.0",
        target_version="v2.4.0",
    )
    db_session.add(run)
    await db_session.flush()
    a1 = ClusterUpgradeAttempt(
        run_id=run.id,
        cluster_id=cluster.id,
        owner_principal_id=org.id,
        worker_id=workers[0].id,
        worker_name=workers[0].name,
        request_id="req-g1",
        phase=ClusterUpgradeAttemptPhase.SKIPPED.value,
        reason="pull_failed",
    )
    a2 = ClusterUpgradeAttempt(
        run_id=run.id,
        cluster_id=cluster.id,
        owner_principal_id=org.id,
        worker_id=workers[1].id,
        worker_name=workers[1].name,
        request_id="req-g2",
        phase=ClusterUpgradeAttemptPhase.COMPLETED.value,
    )
    db_session.add_all([a1, a2])
    await db_session.commit()
    assert await should_enable_upgrade_gate(db_session, cluster, "v2.4.0") is True

    # Once all READY workers reach v2.4.0 -> converged, gate turns OFF
    workers[0].worker_version = "v2.4.0"
    db_session.add(workers[0])
    await db_session.commit()
    assert await should_enable_upgrade_gate(db_session, cluster, "v2.4.0") is False

    # Active upgrade claim -> gate always ON
    cluster.active_upgrade_id = run.id
    assert await should_enable_upgrade_gate(db_session, cluster, "v2.4.0") is True
