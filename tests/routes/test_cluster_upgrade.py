"""Route, auth, tenant isolation, manifest persistence, and worker /readyz tests."""

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

from fastapi import FastAPI
from fastapi.testclient import TestClient
import httpx
import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.orm import sessionmaker
from sqlmodel import SQLModel
from sqlmodel.ext.asyncio.session import AsyncSession

from gpustack.api.auth import get_current_user
from gpustack.api.exceptions import register_handlers
from gpustack.api.tenant import TenantContext, get_tenant_context
from gpustack.k8s.chart import chart_available
from gpustack.k8s.upgrade import K8sProbeResult
from gpustack.routes import clusters as clusters_route
from gpustack.routes import probes as probes_route
from gpustack.routes.routes import management_router
from gpustack.schemas.cluster_upgrades import (
    ClusterUpgradeAttempt,
    ClusterUpgradeAttemptPhase,
    ClusterUpgradeRun,
    ClusterUpgradeRunPhase,
    WorkerUpgradeCapability,
)
from gpustack.schemas.clusters import Cluster, ClusterProvider, K8sOptions
from gpustack.schemas.models import Model, ModelInstance
from gpustack.schemas.principals import OrgRole, Principal, PrincipalType
from gpustack.schemas.workers import Worker, WorkerStateEnum
from gpustack.server.cluster_load import populate_clusters_summary_and_load
from gpustack.server.db import get_session


@pytest_asyncio.fixture
async def db_env(monkeypatch):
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
        org_a = Principal(name="org-a", kind=PrincipalType.ORG)
        org_b = Principal(name="org-b", kind=PrincipalType.ORG)
        session.add_all([org_a, org_b])
        await session.flush()

        now = datetime(2026, 12, 31, 12, 0, tzinfo=timezone.utc)
        k8s_cluster = Cluster(
            name="k8s-a",
            provider=ClusterProvider.Kubernetes,
            owner_principal_id=org_a.id,
            server_url="http://server:30080",
            registration_token="reg-tok-a",
            k8s_options=K8sOptions(gpu_vendors=["nvidia"], cpu_worker_enabled=True),
        )
        docker_cluster = Cluster(
            name="docker-a",
            provider=ClusterProvider.Docker,
            owner_principal_id=org_a.id,
            server_url="http://server:30080",
            registration_token="reg-tok-d",
        )
        session.add_all([k8s_cluster, docker_cluster])
        await session.flush()

        w1 = Worker(
            name="k8s-node-1",
            hostname="k8s-node-1",
            ip="10.0.0.1",
            ifname="eth0",
            port=10150,
            worker_uuid="u-k1",
            cluster_id=k8s_cluster.id,
            owner_principal_id=org_a.id,
            state=WorkerStateEnum.READY,
            worker_version="v2.3.1",
            heartbeat_time=now,
        )
        w2 = Worker(
            name="k8s-node-2",
            hostname="k8s-node-2",
            ip="10.0.0.2",
            ifname="eth0",
            port=10150,
            worker_uuid="u-k2",
            cluster_id=k8s_cluster.id,
            owner_principal_id=org_a.id,
            state=WorkerStateEnum.READY,
            worker_version="v2.4.0",
            heartbeat_time=now,
        )
        wd_self = Worker(
            name="docker-w1",
            hostname="docker-w1",
            ip="10.0.1.1",
            ifname="eth0",
            port=10150,
            worker_uuid="u-d1",
            cluster_id=docker_cluster.id,
            owner_principal_id=org_a.id,
            state=WorkerStateEnum.READY,
            worker_version="v2.3.1",
            upgrade_capability=WorkerUpgradeCapability.SELF.value,
            heartbeat_time=now,
        )
        wd_old = Worker(
            name="docker-old",
            hostname="docker-old",
            ip="10.0.1.2",
            ifname="eth0",
            port=10150,
            worker_uuid="u-d2",
            cluster_id=docker_cluster.id,
            owner_principal_id=org_a.id,
            state=WorkerStateEnum.READY,
            worker_version="v2.3.0",
            upgrade_capability=None,
            heartbeat_time=now,
        )
        session.add_all([w1, w2, wd_self, wd_old])
        await session.commit()

    monkeypatch.setattr(
        "gpustack.routes.cluster_upgrade.resolve_version_info",
        lambda: ("v2.4.0", "deadbeef"),
    )
    monkeypatch.setattr(
        "gpustack.server.cluster_upgrade_utils.resolve_version_info",
        lambda: ("v2.4.0", "deadbeef"),
    )
    monkeypatch.setattr(
        "gpustack.server.cluster_upgrade_utils.get_cluster_image_name",
        lambda wc, reg, resolver: "gpustack/gpustack:v2.4.0",
    )
    monkeypatch.setattr(
        "gpustack.routes.cluster_upgrade.probe_k8s_cluster_upgrade_info",
        AsyncMock(
            return_value=K8sProbeResult(
                previous_revision="prev-rev",
                update_strategy="unknown",
            )
        ),
    )

    yield SimpleNamespace(
        engine=engine,
        factory=factory,
        org_a=org_a,
        org_b=org_b,
        k8s_cluster=k8s_cluster,
        docker_cluster=docker_cluster,
        w1=w1,
        w2=w2,
        wd_self=wd_self,
        wd_old=wd_old,
    )
    await engine.dispose()


def _build_app(db_env, ctx_holder):
    app = FastAPI()
    register_handlers(app)
    app.include_router(management_router)

    async def override_session():
        async with db_env.factory() as s:
            yield s

    async def override_user():
        return ctx_holder["ctx"].user

    async def override_ctx():
        return ctx_holder["ctx"]

    app.dependency_overrides[get_session] = override_session
    app.dependency_overrides[get_current_user] = override_user
    app.dependency_overrides[get_tenant_context] = override_ctx
    return app


def _user_ctx(org_id: int, role: OrgRole = OrgRole.OWNER, is_admin: bool = False):
    user = SimpleNamespace(
        id=900 + org_id,
        name=f"user-{org_id}",
        username=f"user-{org_id}",
        kind=PrincipalType.USER,
        is_admin=is_admin,
        cluster=None,
        worker=None,
    )
    return TenantContext(
        user=user,
        is_platform_admin=is_admin,
        current_principal_id=None if is_admin else org_id,
        org_role=None if is_admin else role,
    )


def _cluster_system_ctx(cluster_id: int, owner_id: int):
    user = SimpleNamespace(
        id=5000 + cluster_id,
        name=f"system/cluster-{cluster_id}",
        kind=PrincipalType.SYSTEM,
        is_admin=False,
        cluster=SimpleNamespace(id=cluster_id, owner_principal_id=owner_id),
        worker=None,
    )
    return TenantContext(
        user=user,
        is_platform_admin=False,
        current_principal_id=None,
        org_role=None,
        scoped_cluster_id=cluster_id,
        scoped_cluster_owner_id=owner_id,
    )


def _worker_system_ctx(cluster_id: int, owner_id: int):
    user = SimpleNamespace(
        id=6000 + cluster_id,
        name=f"system/worker-{cluster_id}",
        kind=PrincipalType.SYSTEM,
        is_admin=False,
        cluster=None,
        worker=SimpleNamespace(
            id=1, cluster_id=cluster_id, owner_principal_id=owner_id
        ),
    )
    return TenantContext(
        user=user,
        is_platform_admin=False,
        current_principal_id=None,
        org_role=None,
        scoped_cluster_id=cluster_id,
        scoped_cluster_owner_id=owner_id,
    )


@pytest.mark.asyncio
async def test_preview_and_apply_params_three_tier_and_422(db_env, monkeypatch):
    ctx_holder = {"ctx": _user_ctx(db_env.org_a.id, OrgRole.OWNER)}
    app = _build_app(db_env, ctx_holder)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        # 1. Preview Docker cluster: shows manual worker_too_old command
        r_doc = await client.get(
            f"/v2/clusters/{db_env.docker_cluster.id}/upgrade/preview"
        )
        assert r_doc.status_code == 200, r_doc.text
        data_doc = r_doc.json()
        assert data_doc["workers"]["eligible"] == 1
        assert data_doc["workers"]["manual"] == 1
        assert data_doc["manual_workers"][0]["reason"] == "worker_too_old"
        assert (
            "gpustack upgrade --worker docker-old"
            in data_doc["manual_workers"][0]["command"]
        )

        # 2. Preview K8s cluster with persisted k8s_options -> no apply_params_needed
        r_k8s = await client.get(
            f"/v2/clusters/{db_env.k8s_cluster.id}/upgrade/preview"
        )
        assert r_k8s.status_code == 200, r_k8s.text
        data_k8s = r_k8s.json()
        assert data_k8s["apply_params_needed"] is None
        assert data_k8s["k8s"]["update_strategy"] == "unknown"
        assert data_k8s["k8s"]["previous_revision"] == "prev-rev"

        # 3. Clear persisted k8s_options + no ConfigMap readback -> apply_params_needed + POST 422
        async with db_env.factory() as s:
            c = await Cluster.one_by_id(s, db_env.k8s_cluster.id)
            c.k8s_options = None
            s.add(c)
            await s.commit()

        r_need = await client.get(
            f"/v2/clusters/{db_env.k8s_cluster.id}/upgrade/preview"
        )
        assert r_need.status_code == 200
        assert r_need.json()["apply_params_needed"]["gpu_vendors"] is True
        assert r_need.json()["apply_params_needed"]["cpu_worker_enabled"] is True

        monkeypatch.setattr(
            "gpustack.routes.cluster_upgrade.chart_available", lambda: True
        )
        r_missing = await client.post(
            f"/v2/clusters/{db_env.k8s_cluster.id}/upgrade", json={}
        )
        assert r_missing.status_code == 422

        # 4. ConfigMap readback fills params without needing request body apply_params
        monkeypatch.setattr(
            "gpustack.routes.cluster_upgrade.probe_k8s_cluster_upgrade_info",
            AsyncMock(
                return_value=K8sProbeResult(
                    previous_revision="prev-rev",
                    gpu_vendors=["nvidia"],
                    cpu_worker_enabled=True,
                    server_url="http://server:30080",
                    bootstrap_readable=True,
                )
            ),
        )
        r_readback = await client.get(
            f"/v2/clusters/{db_env.k8s_cluster.id}/upgrade/preview"
        )
        assert r_readback.status_code == 200
        assert r_readback.json()["apply_params_needed"] is None


@pytest.mark.asyncio
async def test_upgrade_crud_pause_resume_retry_skip_cancel_dismiss_and_helper_auth(
    db_env, monkeypatch
):
    ctx_holder = {"ctx": _user_ctx(db_env.org_a.id, OrgRole.OWNER)}
    app = _build_app(db_env, ctx_holder)

    monkeypatch.setattr("gpustack.routes.cluster_upgrade.chart_available", lambda: True)
    monkeypatch.setattr(
        "gpustack.routes.cluster_upgrade.chart_digest", lambda: "dig123"
    )
    monkeypatch.setattr(
        "gpustack.routes.cluster_upgrade.render_bootstrap",
        lambda tpl: "kind: ConfigMap",
    )

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        # POST creates run (202) and claims cluster
        r_create = await client.post(
            f"/v2/clusters/{db_env.k8s_cluster.id}/upgrade",
            json={"batch_size": 1, "max_failures": 1},
        )
        assert r_create.status_code == 202, r_create.text
        created = r_create.json()
        run_id = created["run"]["id"]
        assert created["run"]["phase"] == "pending"

        # Second concurrent POST -> 409 Conflict
        r_dup = await client.post(
            f"/v2/clusters/{db_env.k8s_cluster.id}/upgrade",
            json={"batch_size": 1, "max_failures": 1},
        )
        assert r_dup.status_code == 409

        # Cross-Org owner (Org B) -> 403/404 on every endpoint
        ctx_holder["ctx"] = _user_ctx(db_env.org_b.id, OrgRole.OWNER)
        for method, path in (
            ("GET", f"/v2/clusters/{db_env.k8s_cluster.id}/upgrade/preview"),
            ("GET", f"/v2/clusters/{db_env.k8s_cluster.id}/upgrade"),
            ("POST", f"/v2/clusters/{db_env.k8s_cluster.id}/upgrade/cancel"),
            ("DELETE", f"/v2/clusters/{db_env.k8s_cluster.id}/upgrade"),
        ):
            resp = await client.request(method, path)
            assert resp.status_code in (403, 404)

        # Non-owner Org A member -> 403
        ctx_holder["ctx"] = _user_ctx(db_env.org_a.id, OrgRole.MEMBER)
        resp_member = await client.get(f"/v2/clusters/{db_env.k8s_cluster.id}/upgrade")
        assert resp_member.status_code == 403

        # Helper auth: worker token -> 403, other cluster token -> 404, regular user -> 403
        ctx_holder["ctx"] = _worker_system_ctx(db_env.k8s_cluster.id, db_env.org_a.id)
        assert (
            await client.get(
                f"/v2/clusters/{db_env.k8s_cluster.id}/upgrade/helper/plan"
            )
        ).status_code == 403

        ctx_holder["ctx"] = _cluster_system_ctx(
            db_env.docker_cluster.id, db_env.org_a.id
        )
        assert (
            await client.get(
                f"/v2/clusters/{db_env.k8s_cluster.id}/upgrade/helper/plan"
            )
        ).status_code == 404

        ctx_holder["ctx"] = _user_ctx(db_env.org_a.id, OrgRole.OWNER)
        assert (
            await client.get(
                f"/v2/clusters/{db_env.k8s_cluster.id}/upgrade/helper/plan"
            )
        ).status_code == 403

        # Matching cluster registration token -> helper plan & report succeed
        ctx_holder["ctx"] = _cluster_system_ctx(db_env.k8s_cluster.id, db_env.org_a.id)
        r_plan = await client.get(
            f"/v2/clusters/{db_env.k8s_cluster.id}/upgrade/helper/plan"
        )
        assert r_plan.status_code == 200
        plan = r_plan.json()
        assert plan["run_id"] == run_id
        pending_att = next(a for a in plan["attempts"] if a["phase"] == "pending")

        # Report cannot write completed
        r_comp = await client.post(
            f"/v2/clusters/{db_env.k8s_cluster.id}/upgrade/helper/report",
            json={
                "run_id": run_id,
                "kind": "attempt",
                "request_id": pending_att["request_id"],
                "phase": "completed",
            },
        )
        assert r_comp.status_code == 200
        assert r_comp.json()["accepted"] is False
        assert r_comp.json()["reason"] == "completed_not_allowed"

        # Stale run_id discarded
        r_stale = await client.post(
            f"/v2/clusters/{db_env.k8s_cluster.id}/upgrade/helper/report",
            json={"run_id": run_id + 999, "kind": "heartbeat", "phase": "alive"},
        )
        assert r_stale.status_code == 200
        assert r_stale.json()["accepted"] is False

        # Report prepulled succeeds and updates update_strategy
        r_pre = await client.post(
            f"/v2/clusters/{db_env.k8s_cluster.id}/upgrade/helper/report",
            json={
                "run_id": run_id,
                "kind": "prepull",
                "request_id": pending_att["request_id"],
                "node": pending_att["node"],
                "phase": "prepulled",
                "update_strategy": "OnDelete",
            },
        )
        assert r_pre.status_code == 200
        assert r_pre.json()["accepted"] is True

        # Switch back to Org A owner to test paused / resume / retry / skip / cancel / dismiss
        ctx_holder["ctx"] = _user_ctx(db_env.org_a.id, OrgRole.OWNER)
        async with db_env.factory() as s:
            r_row = await ClusterUpgradeRun.one_by_id(s, run_id)
            r_row.phase = ClusterUpgradeRunPhase.PAUSED.value
            a_row = await ClusterUpgradeAttempt.one_by_id(s, pending_att["id"])
            a_row.phase = ClusterUpgradeAttemptPhase.FAILED.value
            a_row.reason = "crashloop"
            s.add_all([r_row, a_row])
            await s.commit()

        # Resume with failed attempt -> 409 listing failed_attempts
        r_res_fail = await client.post(
            f"/v2/clusters/{db_env.k8s_cluster.id}/upgrade/resume"
        )
        assert r_res_fail.status_code == 409
        assert len(r_res_fail.json()["details"]["failed_attempts"]) == 1

        # Retry creates a new attempt row and keeps the original failed row
        r_retry = await client.post(
            f"/v2/clusters/{db_env.k8s_cluster.id}/upgrade/attempts/{pending_att['id']}/retry"
        )
        assert r_retry.status_code == 200
        retried_attempts = r_retry.json()["attempts"]
        assert len(retried_attempts) == len(created["attempts"]) + 1
        newest = retried_attempts[-1]
        assert newest["phase"] == "requested"
        assert newest["request_id"] != pending_att["request_id"]

        # Resume now succeeds because the latest attempt for that worker is no longer failed
        r_res_ok = await client.post(
            f"/v2/clusters/{db_env.k8s_cluster.id}/upgrade/resume"
        )
        assert r_res_ok.status_code == 200
        assert r_res_ok.json()["run"]["phase"] == "running"

        # Cancel releases active_upgrade_id
        r_cancel = await client.post(
            f"/v2/clusters/{db_env.k8s_cluster.id}/upgrade/cancel"
        )
        assert r_cancel.status_code == 200
        assert r_cancel.json()["run"]["phase"] == "cancelled"

        # DELETE /upgrade clears clusters.upgrade_phase only, preserving run history
        r_del = await client.delete(f"/v2/clusters/{db_env.k8s_cluster.id}/upgrade")
        assert r_del.status_code == 204
        async with db_env.factory() as s:
            c = await Cluster.one_by_id(s, db_env.k8s_cluster.id)
            assert c.upgrade_phase is None
            assert await ClusterUpgradeRun.one_by_id(s, run_id) is not None


@pytest.mark.asyncio
async def test_cluster_outdated_workers_count(db_env, monkeypatch):
    async with db_env.factory() as s:
        c = await Cluster.one_by_id(s, db_env.k8s_cluster.id)
        monkeypatch.setattr(
            "gpustack.extension.resolve_version_info", lambda: ("v2.4.0", "abc")
        )
        await populate_clusters_summary_and_load(s, [c])
        assert c.outdated_workers == 1

        # Server version 0.0.0 -> always 0
        monkeypatch.setattr(
            "gpustack.extension.resolve_version_info", lambda: ("0.0.0", "HEAD")
        )
        await populate_clusters_summary_and_load(s, [c])
        assert c.outdated_workers == 0


@pytest.mark.skipif(not chart_available(), reason="packaged chart unavailable")
@pytest.mark.asyncio
async def test_manifests_query_param_precedence_and_persistence(db_env, monkeypatch):
    monkeypatch.setattr(
        clusters_route,
        "get_global_config",
        lambda: SimpleNamespace(
            namespace="gpustack-system",
            operator_image=None,
            system_default_container_registry=None,
            server_external_url="http://server:30080",
            image_name_override=None,
            image_repo="gpustack/gpustack",
            container_namespace=None,
            ssl_ca_certfile=None,
            ssl_certfile=None,
            disable_tracing=True,
            effective_trace_otlp_endpoint=None,
            get_trace_ingest_url=lambda: None,
        ),
    )
    monkeypatch.setattr(
        clusters_route,
        "get_cluster_image_name",
        lambda wc, reg, resolver: "docker.io/gpustack/gpustack:v2.4.0",
    )

    ctx = _user_ctx(db_env.org_a.id, OrgRole.OWNER)
    req = SimpleNamespace(url=SimpleNamespace(scheme="http", netloc="server:30080"))

    async with db_env.factory() as s:
        # 1. Start with empty k8s_options -> omitted params use defaults and do NOT write to DB
        c = await Cluster.one_by_id(s, db_env.k8s_cluster.id)
        c.k8s_options = None
        s.add(c)
        await s.commit()

        resp1 = await clusters_route.get_cluster_manifests(
            request=req,
            session=s,
            ctx=ctx,
            id=c.id,
            runtime=None,
            disable_cpu_worker=None,
        )
        assert "cpuEnabled: true" in resp1.body.decode("utf-8")
        await s.refresh(c)
        assert c.k8s_options is None

        # 2. Explicit query params override and persist into k8s_options
        from gpustack_runtime.detector import ManufacturerEnum

        resp2 = await clusters_route.get_cluster_manifests(
            request=req,
            session=s,
            ctx=ctx,
            id=c.id,
            runtime=[ManufacturerEnum.NVIDIA],
            disable_cpu_worker=True,
        )
        body2 = resp2.body.decode("utf-8")
        assert "cpuEnabled: false" in body2
        assert "- nvidia" in body2
        await s.refresh(c)
        assert c.k8s_options.gpu_vendors == ["nvidia"]
        assert c.k8s_options.cpu_worker_enabled is False

        # 3. Subsequent omitted call falls back to persisted k8s_options
        resp3 = await clusters_route.get_cluster_manifests(
            request=req,
            session=s,
            ctx=ctx,
            id=c.id,
            runtime=None,
            disable_cpu_worker=None,
        )
        body3 = resp3.body.decode("utf-8")
        assert "cpuEnabled: false" in body3
        assert "- nvidia" in body3


def test_worker_readyz_returns_503_before_first_sync_and_200_after():
    app = FastAPI()
    app.include_router(probes_route.router)
    synced = {"done": False}
    app.state.readiness_check = lambda: synced["done"]

    with TestClient(app) as client:
        assert client.get("/readyz").status_code == 503
        synced["done"] = True
        assert client.get("/readyz").status_code == 200
        assert client.get("/healthz").status_code == 200
