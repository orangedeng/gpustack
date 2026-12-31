"""Unit tests for cluster upgrade eligibility, target image resolution, schemas, and DDL."""

from types import SimpleNamespace

from fastapi import FastAPI
from pydantic import ValidationError
import pytest
import sqlalchemy as sa
from sqlalchemy.dialects import mysql, postgresql
from sqlalchemy.schema import CreateTable
from sqlmodel import SQLModel, Session

from gpustack.routes.routes import api_router
from gpustack.schemas.cluster_upgrades import (
    ClusterUpgradeAttempt,
    ClusterUpgradeAttemptPhase,
    ClusterUpgradeRun,
    ClusterUpgradeRunPhase,
)
from gpustack.schemas.clusters import (
    CloudCredential,
    Cluster,
    ClusterProvider,
    K8sOptions,
    WorkerPool,
)
from gpustack.schemas.config import PredefinedConfigNoDefaults
from gpustack.schemas.principals import Principal, PrincipalType
from gpustack.schemas.workers import Worker
from gpustack.server.cluster_upgrade_utils import (
    classify_worker_eligibility,
    resolve_upgrade_target_image,
)


class TestWorkerEligibility:
    @pytest.mark.parametrize(
        "worker_version,server_version,expected",
        [
            ("v2.4.0", "v2.4.0", ("up_to_date", None)),
            ("0.0.0", "0.0.0", ("up_to_date", None)),
            ("v2.3.1", "v2.4.0", ("upgradable", None)),
            ("2.2.3", "v2.4.0", ("upgradable", None)),
            ("v2.4.0-rc1", "v2.4.0", ("upgradable", None)),
            ("v2.3.0+cu124.abc123", "v2.4.0", ("upgradable", None)),
            ("v2.5.0", "v2.4.0", ("upgradable", None)),
            ("v2.2.2", "v2.4.0", ("manual", "unsupported")),
            ("2.1.0", "v2.4.0", ("manual", "unsupported")),
            (None, "v2.4.0", ("manual", "unparseable")),
            ("", "v2.4.0", ("manual", "unparseable")),
            ("unknown", "v2.4.0", ("manual", "unparseable")),
            ("not-a-version", "v2.4.0", ("manual", "unparseable")),
        ],
    )
    def test_classify_worker_eligibility(
        self, worker_version, server_version, expected
    ):
        assert classify_worker_eligibility(worker_version, server_version) == expected


class TestResolveUpgradeTargetImage:
    def test_five_target_image_inputs(self, monkeypatch):
        monkeypatch.setattr(
            "gpustack.server.cluster_upgrade_utils.get_cluster_image_name",
            lambda wc, reg, resolver: "gpustack/gpustack:v2.4.0",
        )
        monkeypatch.setattr(
            "gpustack.server.cluster_upgrade_utils.resolve_version_info",
            lambda: ("v2.4.0", "abc123"),
        )

        # 1. No override: computed from get_cluster_image_name
        c1 = SimpleNamespace(worker_config=None, system_default_container_registry=None)
        r1 = resolve_upgrade_target_image(c1, "v2.4.0")
        assert r1.target_image == "gpustack/gpustack:v2.4.0"
        assert r1.needs_rewrite is False
        assert r1.pinned_digest is False

        # 2. Override already at target tag: no rewrite
        c2 = SimpleNamespace(
            worker_config=PredefinedConfigNoDefaults(
                image_name_override="myreg.io/team/gpustack:v2.4.0"
            ),
            system_default_container_registry=None,
        )
        r2 = resolve_upgrade_target_image(c2, "v2.4.0")
        assert r2.target_image == "myreg.io/team/gpustack:v2.4.0"
        assert r2.needs_rewrite is False

        # 3. Override repo:old_tag -> replaces tag only
        c3 = SimpleNamespace(
            worker_config=PredefinedConfigNoDefaults(
                image_name_override="gpustack/gpustack:v2.3.1"
            ),
            system_default_container_registry=None,
        )
        r3 = resolve_upgrade_target_image(c3, "v2.4.0")
        assert r3.target_image == "gpustack/gpustack:v2.4.0"
        assert r3.needs_rewrite is True
        assert r3.current_override == "gpustack/gpustack:v2.3.1"
        assert r3.target_override == "gpustack/gpustack:v2.4.0"

        # 4. Override with custom registry and port -> preserves registry/repo
        c4 = SimpleNamespace(
            worker_config=PredefinedConfigNoDefaults(
                image_name_override="registry.local:5000/ai/gpustack:v2.3.0"
            ),
            system_default_container_registry=None,
        )
        r4 = resolve_upgrade_target_image(c4, "v2.4.0")
        assert r4.target_image == "registry.local:5000/ai/gpustack:v2.4.0"
        assert r4.needs_rewrite is True

        # 5. Digest-pinned override -> manual(image_pinned)
        digest_ref = "registry.local/gpustack/gpustack@sha256:" + "a" * 64
        c5 = SimpleNamespace(
            worker_config=PredefinedConfigNoDefaults(image_name_override=digest_ref),
            system_default_container_registry=None,
        )
        r5 = resolve_upgrade_target_image(c5, "v2.4.0")
        assert r5.pinned_digest is True
        assert r5.needs_rewrite is False


def test_k8s_options_refuses_worker_upgrade_enabled_in_helm_values():
    with pytest.raises(ValidationError, match="worker.upgrade.enabled"):
        K8sOptions(helm_values={"worker": {"upgrade": {"enabled": True}}})


def test_openapi_exposes_public_upgrade_models_and_hides_helper_routes():
    app = FastAPI()
    app.include_router(api_router)
    schema = app.openapi()
    components = schema["components"]["schemas"]
    assert "ClusterUpgradeRunPublic" in components
    assert "ClusterUpgradeAttemptPublic" in components
    assert "/v2/clusters/{id}/upgrade/helper/plan" not in schema["paths"]
    assert "/v2/clusters/{id}/upgrade/helper/report" not in schema["paths"]


def test_cluster_delete_cascade_and_worker_set_null_in_sqlite():
    engine = sa.create_engine("sqlite:///:memory:")

    @sa.event.listens_for(engine, "connect")
    def _enable_fk(dbapi_connection, _connection_record):
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()

    tables = [
        Principal.__table__,
        CloudCredential.__table__,
        Cluster.__table__,
        WorkerPool.__table__,
        Worker.__table__,
        ClusterUpgradeRun.__table__,
        ClusterUpgradeAttempt.__table__,
    ]
    SQLModel.metadata.create_all(engine, tables=tables)

    with Session(engine) as session:
        org = Principal(name="org-a", kind=PrincipalType.ORG)
        session.add(org)
        session.flush()

        cluster = Cluster(
            name="c1",
            provider=ClusterProvider.Kubernetes,
            owner_principal_id=org.id,
        )
        session.add(cluster)
        session.flush()

        worker = Worker(
            name="w1",
            hostname="w1",
            ip="10.0.0.1",
            ifname="eth0",
            port=10150,
            worker_uuid="uuid-1",
            cluster_id=cluster.id,
            owner_principal_id=org.id,
        )
        session.add(worker)
        session.flush()

        run = ClusterUpgradeRun(
            cluster_id=cluster.id,
            owner_principal_id=org.id,
            phase=ClusterUpgradeRunPhase.RUNNING.value,
            target_image="gpustack/gpustack:v2.4.0",
            target_version="v2.4.0",
        )
        session.add(run)
        session.flush()

        cluster.active_upgrade_id = run.id
        session.add(cluster)

        attempt = ClusterUpgradeAttempt(
            run_id=run.id,
            cluster_id=cluster.id,
            owner_principal_id=org.id,
            worker_id=worker.id,
            worker_name=worker.name,
            request_id="req-1",
            phase=ClusterUpgradeAttemptPhase.REQUESTED.value,
        )
        session.add(attempt)
        session.commit()

        # Deleting the worker sets attempt.worker_id = NULL without deleting attempt.
        session.execute(
            sa.text("DELETE FROM workers WHERE id = :wid"), {"wid": worker.id}
        )
        session.commit()
        session.expire_all()
        refreshed_attempt = session.get(ClusterUpgradeAttempt, attempt.id)
        assert refreshed_attempt is not None
        assert refreshed_attempt.worker_id is None

        # Deleting the run sets clusters.active_upgrade_id = NULL and cascades attempts.
        run2 = ClusterUpgradeRun(
            cluster_id=cluster.id,
            owner_principal_id=org.id,
            phase=ClusterUpgradeRunPhase.PENDING.value,
            target_image="gpustack/gpustack:v2.4.0",
            target_version="v2.4.0",
        )
        session.add(run2)
        session.flush()
        cluster.active_upgrade_id = run2.id
        session.add(cluster)
        session.commit()

        session.execute(
            sa.text("DELETE FROM cluster_upgrade_runs WHERE id = :rid"),
            {"rid": run2.id},
        )
        session.commit()
        session.expire_all()
        refreshed_cluster = session.get(Cluster, cluster.id)
        assert refreshed_cluster.active_upgrade_id is None

        # Deleting the cluster cascades runs and attempts cleanly.
        session.execute(
            sa.text("DELETE FROM clusters WHERE id = :cid"), {"cid": cluster.id}
        )
        session.commit()
        assert (
            session.execute(
                sa.text("SELECT COUNT(*) FROM cluster_upgrade_runs")
            ).scalar()
            == 0
        )
        assert (
            session.execute(
                sa.text("SELECT COUNT(*) FROM cluster_upgrade_attempts")
            ).scalar()
            == 0
        )


@pytest.mark.parametrize(
    "dialect",
    [postgresql.dialect(), mysql.dialect()],
    ids=["postgresql-opengauss", "mysql-oceanbase"],
)
def test_upgrade_tables_ddl_compiles_for_all_dialects(dialect):
    runs_ddl = str(CreateTable(ClusterUpgradeRun.__table__).compile(dialect=dialect))
    attempts_ddl = str(
        CreateTable(ClusterUpgradeAttempt.__table__).compile(dialect=dialect)
    )
    assert "ON DELETE CASCADE" in runs_ddl
    assert "ON DELETE CASCADE" in attempts_ddl
    assert "ON DELETE SET NULL" in attempts_ddl
    assert "uq_cluster_upgrade_attempts_request_id" in attempts_ddl
