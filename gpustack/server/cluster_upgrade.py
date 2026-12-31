"""Server-side controller for managed cluster upgrades."""

import asyncio
from datetime import datetime, timezone
import logging
from typing import Any, Dict, List, Optional, Sequence

import httpx
from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from gpustack import envs
from gpustack.config.config import Config, get_global_config
from gpustack.gpu_instances.cluster_apis_util import (
    DEFAULT_SYSTEM_NAMESPACE,
    get_k8s_client,
    principal_namespace_identifier,
)
from gpustack.k8s.manifest_template import TemplateConfig
from gpustack.k8s.upgrade import (
    ActiveHelperPodInfo,
    apply_manifest_via_bootstrap_pod,
    check_bootstrap_status,
    create_helper_pod,
    delete_helper_pod,
    get_active_helper_pod,
    has_active_helper_pod,
    read_pod_event_reason,
    truncate_log_tail,
    verify_prepull_pods_ready,
)
from gpustack.schemas.cluster_upgrades import (
    ClusterUpgradeAttempt,
    ClusterUpgradeAttemptPhase,
    ClusterUpgradeRun,
    ClusterUpgradeRunPhase,
)
from gpustack.schemas.clusters import (
    Cluster,
    ClusterProvider,
    ClusterRegistrationTokenPublic,
    K8sOptions,
    SensitiveRegistrationConfig,
)
from gpustack.schemas.config import (
    PredefinedConfigNoDefaults,
    parse_base_model_to_env_vars,
)
from gpustack.schemas.models import ModelInstance
from gpustack.schemas.principals import Principal
from gpustack.schemas.workers import Maintenance, Worker, WorkerStateEnum
from gpustack.server.cluster_upgrade_utils import (
    latest_attempts_by_worker,
    resolve_upgrade_target_image,
)
from gpustack.server.db import async_session
from gpustack.server.settings.container_registry import effective_registry
from gpustack.utils.network import format_url_host, is_heartbeat_offline
from gpustack_runtime.detector import ManufacturerEnum

logger = logging.getLogger(__name__)

PENDING_TIMEOUT_SECONDS = 600
HELPER_STALE_SECONDS = 120
HELPER_SILENT_TIMEOUT_SECONDS = 1800
PREPULL_TIMEOUT_SECONDS = 1800
ATTEMPT_TIMEOUT_SECONDS = 1200
READY_HOLD_SECONDS = 60
DOCKER_PREPULL_CONCURRENCY = 3
POLL_INTERVAL_SECONDS = 5


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _as_utc(ts: Optional[datetime]) -> Optional[datetime]:
    if ts is None:
        return None
    if ts.tzinfo is None:
        return ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


def _parse_iso(value: Any) -> Optional[datetime]:
    if isinstance(value, datetime):
        return _as_utc(value)
    if isinstance(value, str) and value:
        try:
            return _as_utc(datetime.fromisoformat(value.replace("Z", "+00:00")))
        except ValueError:
            return None
    return None


def recompute_run_counts(
    run: ClusterUpgradeRun, attempts: Sequence[ClusterUpgradeAttempt]
) -> Dict[str, int]:
    """Recompute summary counts on ``run`` from the latest attempt per worker."""
    base = dict(run.counts or {})
    latest = list(latest_attempts_by_worker(list(attempts)).values())
    done = sum(
        1 for a in latest if a.phase == ClusterUpgradeAttemptPhase.COMPLETED.value
    )
    failed = sum(
        1 for a in latest if a.phase == ClusterUpgradeAttemptPhase.FAILED.value
    )
    skipped = sum(
        1 for a in latest if a.phase == ClusterUpgradeAttemptPhase.SKIPPED.value
    )
    base.update(
        {
            "done": done,
            "failed": failed,
            "skipped": skipped,
        }
    )
    run.counts = base
    return base


async def snapshot_worker_instance_restarts(
    session: AsyncSession, worker_id: Optional[int]
) -> Dict[str, int]:
    """Record ``{instance_id: restart_count}`` for active ModelInstances on a worker."""
    if worker_id is None:
        return {}
    res = await session.exec(
        select(ModelInstance.id, ModelInstance.restart_count).where(
            ModelInstance.worker_id == worker_id,
            ModelInstance.deleted_at.is_(None),
        )
    )
    out: Dict[str, int] = {}
    for mi_id, restart_count in res.all() if res is not None else []:
        if mi_id is not None:
            out[str(mi_id)] = int(restart_count or 0)
    return out


def count_restarted_instances(before: Dict[str, int], after: Dict[str, int]) -> int:
    """Count how many previously running instances increased their restart_count."""
    restarted = 0
    for key, prev_count in (before or {}).items():
        if after.get(key, prev_count) > prev_count:
            restarted += 1
    return restarted


def apply_worker_maintenance_for_attempt(
    worker: Worker, attempt: ClusterUpgradeAttempt, target_version: str
) -> None:
    """Mark a worker under upgrade-owned maintenance while preserving prior state."""
    attempt.maintenance_before = (
        worker.maintenance.model_dump() if worker.maintenance is not None else None
    )
    worker.maintenance = Maintenance(
        enabled=True,
        message=f"upgrading to {target_version}",
        upgrade_task_id=attempt.id,
    )
    worker.compute_state()
    worker.upgrade_phase = attempt.phase


def restore_worker_maintenance_if_owned(
    worker: Optional[Worker], attempt: ClusterUpgradeAttempt
) -> None:
    """Restore ``maintenance_before`` only if this attempt still owns maintenance."""
    if worker is None or worker.deleted_at is not None:
        return
    current = worker.maintenance
    if current is None or current.upgrade_task_id != attempt.id:
        return
    if attempt.maintenance_before is None:
        worker.maintenance = None
    else:
        worker.maintenance = Maintenance.model_validate(attempt.maintenance_before)
    worker.compute_state()


def maybe_rewrite_image_override(cluster: Cluster, run: ClusterUpgradeRun) -> bool:
    """Rewrite ``cluster.worker_config.image_name_override`` once prepull succeeds."""
    if run.image_override_after is not None:
        return False
    resolution = resolve_upgrade_target_image(cluster, run.target_version)
    if not resolution.needs_rewrite or resolution.pinned_digest:
        return False
    worker_config = (
        cluster.worker_config.model_copy(deep=True)
        if cluster.worker_config is not None
        else PredefinedConfigNoDefaults()
    )
    worker_config.image_name_override = resolution.target_override
    cluster.worker_config = worker_config
    run.image_override_before = resolution.current_override
    run.image_override_after = resolution.target_override
    return True


async def build_upgrade_template_config(
    session: AsyncSession,
    cluster: Cluster,
    run: ClusterUpgradeRun,
    *,
    worker_upgrade_enabled: bool = True,
) -> TemplateConfig:
    """Construct a ``TemplateConfig`` for applying the upgrade manifest via bootstrap."""
    cfg = get_global_config()
    principal = await Principal.one_by_id(session, cluster.owner_principal_id)
    owner_identifier = (
        principal_namespace_identifier(principal) if principal is not None else None
    )

    apply_params = run.apply_params or {}
    server_url = (
        apply_params.get("server_url")
        or cluster.server_url
        or (cfg.server_external_url if cfg else None)
        or ""
    ).rstrip("/")

    worker_cfg_dict = (
        cluster.worker_config.model_dump() if cluster.worker_config else {}
    )
    sensitive_reg = SensitiveRegistrationConfig(
        token=cluster.registration_token or "", **worker_cfg_dict
    )
    env = parse_base_model_to_env_vars(sensitive_reg)
    registration = ClusterRegistrationTokenPublic(
        token=cluster.registration_token or "",
        server_url=server_url,
        image=run.target_image,
        env=env,
        args=[],
    )

    k8s_options = (cluster.k8s_options or K8sOptions()).model_copy(deep=True)
    if not k8s_options.namespace:
        k8s_options.namespace = (
            (run.k8s or {}).get("namespace")
            or (cfg.namespace if cfg else None)
            or DEFAULT_SYSTEM_NAMESPACE
        )
    if not k8s_options.operator_image and cfg and cfg.operator_image:
        k8s_options.operator_image = cfg.operator_image

    raw_vendors = apply_params.get("gpu_vendors")
    runtimes: Optional[List[ManufacturerEnum]] = None
    if raw_vendors is not None:
        runtimes = []
        for vendor in raw_vendors:
            try:
                runtimes.append(ManufacturerEnum(vendor))
            except ValueError:
                continue

    cpu_enabled = (
        bool(apply_params["cpu_worker_enabled"])
        if "cpu_worker_enabled" in apply_params
        and apply_params["cpu_worker_enabled"] is not None
        else True
    )

    config_kwargs: Dict[str, Any] = {
        "registration": registration,
        "cluster_owner_principal_identifier": owner_identifier,
        "runtimes": runtimes,
        "cpu_worker_enabled": cpu_enabled,
        "k8s_options": k8s_options,
        "system_default_container_registry": cluster.system_default_container_registry
        or (effective_registry(cfg) if cfg else None),
        "worker_upgrade_enabled": worker_upgrade_enabled,
    }
    if cluster.worker_config:
        if cluster.worker_config.worker_port is not None:
            config_kwargs["worker_port"] = cluster.worker_config.worker_port
        if cluster.worker_config.worker_metrics_port is not None:
            config_kwargs["worker_metrics_port"] = (
                cluster.worker_config.worker_metrics_port
            )

    return TemplateConfig(**config_kwargs)


def _image_pull_secret_names(cluster: Cluster) -> List[str]:
    creds = (
        cluster.k8s_options.image_credentials
        if cluster.k8s_options and cluster.k8s_options.image_credentials
        else []
    )
    return [f"gpustack-image-pull-secret-{i}" for i in range(len(creds))]


def _cluster_namespace(cluster: Cluster, run: ClusterUpgradeRun) -> str:
    k8s_meta = run.k8s or {}
    if k8s_meta.get("namespace"):
        return str(k8s_meta["namespace"])
    if cluster.k8s_options and cluster.k8s_options.namespace:
        return cluster.k8s_options.namespace
    cfg = get_global_config()
    if cfg and cfg.namespace:
        return cfg.namespace
    return DEFAULT_SYSTEM_NAMESPACE


class ClusterUpgradeController:
    """Reconciles active cluster upgrade runs claimed by ``clusters.active_upgrade_id``."""

    def __init__(self, cfg: Config, poll_interval: float = POLL_INTERVAL_SECONDS):
        self._cfg = cfg
        self._poll_interval = poll_interval

    def _server_api_port(self) -> int:
        if hasattr(self._cfg, "get_api_port"):
            return self._cfg.get_api_port()
        return getattr(self._cfg, "api_port", 30080) or 30080

    async def start(self) -> None:
        while True:
            try:
                await self.reconcile_once()
            except Exception as exc:
                logger.error("ClusterUpgradeController tick failed: %s", exc)
            await asyncio.sleep(self._poll_interval)

    async def reconcile_once(self, now: Optional[datetime] = None) -> None:
        """Advance every currently claimed cluster upgrade run."""
        tick_now = _as_utc(now) or _utc_now()
        async with async_session() as session:
            res = await session.exec(
                select(Cluster).where(
                    Cluster.active_upgrade_id.is_not(None),
                    Cluster.deleted_at.is_(None),
                )
            )
            clusters = list(res.all()) if res is not None else []
            for cluster in clusters:
                if cluster.active_upgrade_id is None:
                    continue
                run = await ClusterUpgradeRun.one_by_id(
                    session, cluster.active_upgrade_id
                )
                if run is None or run.deleted_at is not None:
                    cluster.active_upgrade_id = None
                    session.add(cluster)
                    await session.commit()
                    continue
                try:
                    await self.reconcile_cluster_run(
                        session, cluster, run, now=tick_now
                    )
                except Exception as exc:
                    logger.error(
                        "Failed to reconcile upgrade run %s for cluster %s: %s",
                        run.id,
                        cluster.id,
                        exc,
                    )
                    await session.rollback()

    async def _check_worker_readyz(self, worker: Worker) -> bool:
        """Probe the worker's ``/readyz`` endpoint."""
        dial_address = worker.get_dial_address()
        if not dial_address or not worker.port:
            return False
        url = f"http://{format_url_host(dial_address)}:{worker.port}/readyz"
        try:
            async with httpx.AsyncClient(timeout=3.0) as client:
                resp = await client.get(url)
                return resp.status_code == 200
        except Exception:
            return False

    def _open_k8s_client(self, cluster: Cluster):
        return get_k8s_client(
            server_api_port=self._server_api_port(),
            cluster_id=cluster.id,
            cluster_registration_token=cluster.registration_token or "",
        )

    def _fail_run(
        self,
        cluster: Cluster,
        run: ClusterUpgradeRun,
        message: str,
        now: datetime,
        *,
        reason: Optional[str] = None,
    ) -> None:
        run.phase = ClusterUpgradeRunPhase.FAILED.value
        if reason:
            k8s_meta = dict(run.k8s or {})
            k8s_meta["reason"] = reason
            run.k8s = k8s_meta
            full_message = f"{reason}: {message}" if message else reason
        else:
            full_message = message
        run.message = truncate_log_tail(full_message)
        run.finished_at = now
        cluster.active_upgrade_id = None
        cluster.upgrade_phase = ClusterUpgradeRunPhase.FAILED.value

    def _complete_run(
        self, cluster: Cluster, run: ClusterUpgradeRun, now: datetime
    ) -> None:
        run.phase = ClusterUpgradeRunPhase.COMPLETED.value
        run.finished_at = now
        cluster.active_upgrade_id = None
        cluster.upgrade_phase = ClusterUpgradeRunPhase.COMPLETED.value

    def _pause_run(
        self,
        cluster: Cluster,
        run: ClusterUpgradeRun,
        message: str,
    ) -> None:
        run.phase = ClusterUpgradeRunPhase.PAUSED.value
        run.message = truncate_log_tail(message)
        options = dict(run.options or {})
        options["pause_requested"] = False
        run.options = options
        cluster.upgrade_phase = ClusterUpgradeRunPhase.PAUSED.value

    def _apply_auto_rules(
        self,
        attempts: List[ClusterUpgradeAttempt],
        workers_by_id: Dict[int, Worker],
        run: ClusterUpgradeRun,
        now: datetime,
    ) -> None:
        """Apply worker_removed and self-healing recovery rules across latest attempts."""
        for attempt in latest_attempts_by_worker(attempts).values():
            worker = (
                workers_by_id.get(attempt.worker_id)
                if attempt.worker_id is not None
                else None
            )
            worker_missing = worker is None or worker.deleted_at is not None
            if worker_missing and attempt.phase in (
                ClusterUpgradeAttemptPhase.PENDING.value,
                ClusterUpgradeAttemptPhase.PREPULLING.value,
                ClusterUpgradeAttemptPhase.PREPULLED.value,
                ClusterUpgradeAttemptPhase.REQUESTED.value,
                ClusterUpgradeAttemptPhase.SWITCHING.value,
                ClusterUpgradeAttemptPhase.FAILED.value,
            ):
                attempt.phase = ClusterUpgradeAttemptPhase.SKIPPED.value
                attempt.reason = "worker_removed"
                attempt.finished_at = now
                continue

            if (
                attempt.phase == ClusterUpgradeAttemptPhase.FAILED.value
                and worker is not None
                and worker.deleted_at is None
                and worker.worker_version == run.target_version
                and worker.state in (WorkerStateEnum.READY, WorkerStateEnum.MAINTENANCE)
                and not worker.unreachable
                and not is_heartbeat_offline(
                    worker, envs.WORKER_HEARTBEAT_GRACE_PERIOD, now
                )[0]
            ):
                attempt.phase = ClusterUpgradeAttemptPhase.COMPLETED.value
                attempt.reason = None
                attempt.message = "recovered"
                attempt.finished_at = now
                restore_worker_maintenance_if_owned(worker, attempt)
                worker.upgrade_phase = ClusterUpgradeAttemptPhase.COMPLETED.value

    def _pick_helper_node(
        self, latest_attempts: Sequence[ClusterUpgradeAttempt]
    ) -> Optional[str]:
        return next(
            (
                a.worker_name
                for a in latest_attempts
                if a.phase
                not in (
                    ClusterUpgradeAttemptPhase.COMPLETED.value,
                    ClusterUpgradeAttemptPhase.SKIPPED.value,
                )
            ),
            latest_attempts[0].worker_name if latest_attempts else None,
        )

    @staticmethod
    def _format_helper_unavailable_message(
        active_pod: ActiveHelperPodInfo, event_reason: str
    ) -> str:
        parts: List[str] = []
        if active_pod.waiting_reason:
            waiting = (
                f"{active_pod.waiting_reason}: {active_pod.waiting_message}"
                if active_pod.waiting_message
                else active_pod.waiting_reason
            )
            parts.append(waiting)
        if event_reason:
            parts.append(event_reason)
        if not parts:
            parts.append(f"helper pod {active_pod.name} stuck in {active_pod.phase}")
        return "; ".join(parts)

    async def _recreate_helper_pod(
        self,
        api_client,
        *,
        cluster: Cluster,
        run: ClusterUpgradeRun,
        k8s_meta: Dict[str, Any],
        namespace: str,
        latest_attempts: Sequence[ClusterUpgradeAttempt],
        now: datetime,
    ) -> None:
        server_url = (run.apply_params or {}).get("server_url") or (
            cluster.server_url or ""
        )
        pod_name = await create_helper_pod(
            api_client,
            namespace=namespace,
            cluster_id=cluster.id,
            run_id=run.id,
            target_image=run.target_image,
            server_url=server_url,
            node_name=self._pick_helper_node(latest_attempts),
            image_pull_secrets=_image_pull_secret_names(cluster),
        )
        k8s_meta["helper_pod_name"] = pod_name
        k8s_meta["helper_seen_at"] = now.isoformat()
        k8s_meta.pop("helper_silent_since", None)
        run.k8s = k8s_meta
        logger.info(
            "Recreated upgrade helper pod %s for cluster %s run %s",
            pod_name,
            cluster.id,
            run.id,
        )

    async def _ensure_helper_alive_if_stale(
        self,
        cluster: Cluster,
        run: ClusterUpgradeRun,
        latest_attempts: Sequence[ClusterUpgradeAttempt],
        now: datetime,
    ) -> bool:
        """Ensure the K8s helper Pod is healthy when no report has arrived for 2 minutes.

        Returns True if the run was transitioned to ``failed`` and reconciliation
        for the current phase should stop immediately.
        """
        if cluster.provider != ClusterProvider.Kubernetes:
            return False
        k8s_meta = dict(run.k8s or {})
        last_seen = _parse_iso(k8s_meta.get("helper_seen_at")) or _as_utc(
            run.started_at
        )
        if last_seen is None:
            return False
        if (now - last_seen).total_seconds() < HELPER_STALE_SECONDS:
            if "helper_silent_since" in k8s_meta:
                k8s_meta.pop("helper_silent_since", None)
                run.k8s = k8s_meta
            return False

        namespace = _cluster_namespace(cluster, run)
        try:
            async with self._open_k8s_client(cluster) as api_client:
                active_pod = await get_active_helper_pod(api_client, namespace, run.id)
                if active_pod is None:
                    await self._recreate_helper_pod(
                        api_client,
                        cluster=cluster,
                        run=run,
                        k8s_meta=k8s_meta,
                        namespace=namespace,
                        latest_attempts=latest_attempts,
                        now=now,
                    )
                    return False

                silent_since = _parse_iso(k8s_meta.get("helper_silent_since"))
                if silent_since is None:
                    silent_since = now
                    k8s_meta["helper_silent_since"] = now.isoformat()
                    run.k8s = k8s_meta

                if (now - silent_since).total_seconds() < HELPER_SILENT_TIMEOUT_SECONDS:
                    return False

                if active_pod.phase == "Pending" or active_pod.is_container_creating:
                    event_reason = await read_pod_event_reason(
                        api_client, namespace, active_pod.name
                    )
                    detail = self._format_helper_unavailable_message(
                        active_pod, event_reason
                    )
                    self._fail_run(
                        cluster,
                        run,
                        detail,
                        now,
                        reason="helper_unavailable",
                    )
                    return True

                await delete_helper_pod(api_client, namespace, active_pod.name)
                await self._recreate_helper_pod(
                    api_client,
                    cluster=cluster,
                    run=run,
                    k8s_meta=k8s_meta,
                    namespace=namespace,
                    latest_attempts=latest_attempts,
                    now=now,
                )
                return False
        except Exception as exc:
            logger.warning(
                "Failed to check or recreate upgrade helper pod for cluster %s run %s: %s",
                cluster.id,
                run.id,
                exc,
            )
            return False

    async def _reconcile_pending(
        self,
        cluster: Cluster,
        run: ClusterUpgradeRun,
        latest_attempts: List[ClusterUpgradeAttempt],
        workers_by_id: Dict[int, Worker],
        now: datetime,
    ) -> None:
        pending = sorted(
            [
                a
                for a in latest_attempts
                if a.phase == ClusterUpgradeAttemptPhase.PENDING.value
            ],
            key=lambda a: a.id or 0,
        )
        if not pending:
            self._fail_run(cluster, run, "nothing_upgraded", now)
            return

        if cluster.provider == ClusterProvider.Kubernetes:
            namespace = _cluster_namespace(cluster, run)
            server_url = (run.apply_params or {}).get("server_url") or (
                cluster.server_url or ""
            )
            helper_exists = False
            created_pod = None
            try:
                async with self._open_k8s_client(cluster) as api_client:
                    helper_exists = await has_active_helper_pod(
                        api_client, namespace, run.id
                    )
                    if not helper_exists:
                        created_pod = await create_helper_pod(
                            api_client,
                            namespace=namespace,
                            cluster_id=cluster.id,
                            run_id=run.id,
                            target_image=run.target_image,
                            server_url=server_url,
                            node_name=pending[0].worker_name,
                            image_pull_secrets=_image_pull_secret_names(cluster),
                        )
                        helper_exists = True
            except Exception as exc:
                logger.warning(
                    "Pending upgrade run %s failed to create helper pod: %s",
                    run.id,
                    exc,
                )

            if not helper_exists:
                created_at = _as_utc(run.created_at) or now
                if (now - created_at).total_seconds() >= PENDING_TIMEOUT_SECONDS:
                    self._fail_run(
                        cluster,
                        run,
                        "upgrade remained pending for 10 minutes without helper pod",
                        now,
                    )
                return

            k8s_meta = dict(run.k8s or {})
            k8s_meta["namespace"] = namespace
            k8s_meta["mode"] = "pod"
            if created_pod:
                k8s_meta["helper_pod_name"] = created_pod
            k8s_meta.setdefault("helper_seen_at", now.isoformat())
            run.k8s = k8s_meta
            run.phase = ClusterUpgradeRunPhase.PREPULLING.value
            run.started_at = run.started_at or now
            cluster.upgrade_phase = ClusterUpgradeRunPhase.PREPULLING.value
            for attempt in pending:
                attempt.phase = ClusterUpgradeAttemptPhase.PREPULLING.value
                attempt.started_at = now
                worker = (
                    workers_by_id.get(attempt.worker_id)
                    if attempt.worker_id is not None
                    else None
                )
                if worker is not None:
                    worker.upgrade_phase = ClusterUpgradeAttemptPhase.PREPULLING.value
            return

        # Docker / Cloud provider skeleton: start prepulling up to 3 workers.
        run.phase = ClusterUpgradeRunPhase.PREPULLING.value
        run.started_at = run.started_at or now
        cluster.upgrade_phase = ClusterUpgradeRunPhase.PREPULLING.value
        for attempt in pending[:DOCKER_PREPULL_CONCURRENCY]:
            attempt.phase = ClusterUpgradeAttemptPhase.PREPULLING.value
            attempt.started_at = now
            worker = (
                workers_by_id.get(attempt.worker_id)
                if attempt.worker_id is not None
                else None
            )
            if worker is not None:
                worker.upgrade_phase = ClusterUpgradeAttemptPhase.PREPULLING.value

    def _reconcile_docker_prepulling(
        self,
        cluster: Cluster,
        run: ClusterUpgradeRun,
        latest_attempts: List[ClusterUpgradeAttempt],
        prepulled: List[ClusterUpgradeAttempt],
        workers_by_id: Dict[int, Worker],
        now: datetime,
    ) -> None:
        in_prepull = []
        for a in latest_attempts:
            if a.phase != ClusterUpgradeAttemptPhase.PREPULLING.value:
                continue
            started_at = _as_utc(a.started_at) or now
            if (now - started_at).total_seconds() >= PREPULL_TIMEOUT_SECONDS:
                a.phase = ClusterUpgradeAttemptPhase.SKIPPED.value
                a.reason = "pull_failed"
                a.message = a.message or "prepull timed out after 30 minutes"
                a.finished_at = now
                worker = (
                    workers_by_id.get(a.worker_id) if a.worker_id is not None else None
                )
                if worker is not None:
                    worker.upgrade_phase = ClusterUpgradeAttemptPhase.SKIPPED.value
                continue
            in_prepull.append(a)
        pending = sorted(
            [
                a
                for a in latest_attempts
                if a.phase == ClusterUpgradeAttemptPhase.PENDING.value
            ],
            key=lambda a: a.id or 0,
        )
        slots = max(0, DOCKER_PREPULL_CONCURRENCY - len(in_prepull))
        for attempt in pending[:slots]:
            attempt.phase = ClusterUpgradeAttemptPhase.PREPULLING.value
            attempt.started_at = now
            worker = (
                workers_by_id.get(attempt.worker_id)
                if attempt.worker_id is not None
                else None
            )
            if worker is not None:
                worker.upgrade_phase = ClusterUpgradeAttemptPhase.PREPULLING.value
        if not pending and not in_prepull:
            if not prepulled:
                self._fail_run(cluster, run, "nothing_upgraded", now)
            else:
                run.phase = ClusterUpgradeRunPhase.RUNNING.value
                cluster.upgrade_phase = ClusterUpgradeRunPhase.RUNNING.value

    async def _reconcile_k8s_helm_bootstrap(
        self,
        session: AsyncSession,
        cluster: Cluster,
        run: ClusterUpgradeRun,
        prepulled: List[ClusterUpgradeAttempt],
        now: datetime,
    ) -> None:
        k8s_meta = dict(run.k8s or {})
        if k8s_meta.get("helm_succeeded"):
            run.phase = ClusterUpgradeRunPhase.RUNNING.value
            cluster.upgrade_phase = ClusterUpgradeRunPhase.RUNNING.value
            return

        namespace = _cluster_namespace(cluster, run)
        bootstrap_pod = k8s_meta.get("bootstrap_pod_name")

        if not bootstrap_pod:
            expected_nodes = [a.worker_name for a in prepulled]
            try:
                async with self._open_k8s_client(cluster) as api_client:
                    verified, ready_cnt, desired_cnt = await verify_prepull_pods_ready(
                        api_client, namespace, run.id, expected_nodes
                    )
                    if not verified:
                        logger.debug(
                            "Prepull verification pending for run %s (%d/%d ready)",
                            run.id,
                            ready_cnt,
                            desired_cnt,
                        )
                        return
                    template_config = await build_upgrade_template_config(
                        session, cluster, run, worker_upgrade_enabled=True
                    )
                    apply_result = await apply_manifest_via_bootstrap_pod(
                        api_client, template_config
                    )
            except Exception as exc:
                logger.warning(
                    "Prepull verification or helm trigger deferred for run %s: %s",
                    run.id,
                    exc,
                )
                return

            k8s_meta["bootstrap_pod_name"] = apply_result.pod_name
            k8s_meta["desired_revision"] = apply_result.desired_revision
            k8s_meta["chart_digest"] = apply_result.chart_digest
            k8s_meta["operator_image"] = apply_result.operator_image
            k8s_meta["namespace"] = apply_result.namespace
            run.k8s = k8s_meta
            return

        try:
            async with self._open_k8s_client(cluster) as api_client:
                status, log_tail = await check_bootstrap_status(
                    api_client,
                    namespace,
                    bootstrap_pod,
                    str(k8s_meta.get("desired_revision") or ""),
                )
        except Exception as exc:
            logger.debug(
                "Could not check bootstrap pod %s for run %s: %s",
                bootstrap_pod,
                run.id,
                exc,
            )
            return

        if status == "succeeded":
            k8s_meta["helm_succeeded"] = True
            run.k8s = k8s_meta
            run.phase = ClusterUpgradeRunPhase.RUNNING.value
            cluster.upgrade_phase = ClusterUpgradeRunPhase.RUNNING.value
        elif status == "failed":
            k8s_meta["log_tail"] = truncate_log_tail(log_tail or "")
            run.k8s = k8s_meta
            self._fail_run(
                cluster,
                run,
                log_tail or f"bootstrap pod {bootstrap_pod} failed",
                now,
            )

    async def _reconcile_prepulling(
        self,
        session: AsyncSession,
        cluster: Cluster,
        run: ClusterUpgradeRun,
        latest_attempts: List[ClusterUpgradeAttempt],
        workers_by_id: Dict[int, Worker],
        now: datetime,
    ) -> None:
        prepulled = [
            a
            for a in latest_attempts
            if a.phase == ClusterUpgradeAttemptPhase.PREPULLED.value
        ]
        if prepulled:
            maybe_rewrite_image_override(cluster, run)

        if cluster.provider != ClusterProvider.Kubernetes:
            self._reconcile_docker_prepulling(
                cluster, run, latest_attempts, prepulled, workers_by_id, now
            )
            return

        if await self._ensure_helper_alive_if_stale(cluster, run, latest_attempts, now):
            return

        still_prepulling = any(
            a.phase
            in (
                ClusterUpgradeAttemptPhase.PENDING.value,
                ClusterUpgradeAttemptPhase.PREPULLING.value,
            )
            for a in latest_attempts
        )
        if still_prepulling:
            return

        if not prepulled:
            self._fail_run(cluster, run, "nothing_upgraded", now)
            return

        await self._reconcile_k8s_helm_bootstrap(session, cluster, run, prepulled, now)

    async def _reconcile_in_flight_attempt(
        self,
        session: AsyncSession,
        cluster: Cluster,
        run: ClusterUpgradeRun,
        attempt: ClusterUpgradeAttempt,
        worker: Optional[Worker],
        now: datetime,
    ) -> None:
        k8s_meta = dict(run.k8s or {})
        attempt_meta_map = dict(k8s_meta.get("attempt_meta") or {})
        att_key = str(attempt.id)
        att_meta = dict(attempt_meta_map.get(att_key) or {})

        worker_ready = False
        if (
            worker is not None
            and worker.deleted_at is None
            and worker.worker_version == run.target_version
            and not worker.unreachable
            and not is_heartbeat_offline(
                worker, envs.WORKER_HEARTBEAT_GRACE_PERIOD, now
            )[0]
        ):
            worker_ready = await self._check_worker_readyz(worker)

        if worker_ready and worker is not None:
            ready_since = _parse_iso(att_meta.get("ready_since"))
            if ready_since is None:
                att_meta["ready_since"] = now.isoformat()
                attempt_meta_map[att_key] = att_meta
                k8s_meta["attempt_meta"] = attempt_meta_map
                run.k8s = k8s_meta
                return
            if (now - ready_since).total_seconds() >= READY_HOLD_SECONDS:
                before_restarts = att_meta.get("restart_counts") or {}
                after_restarts = await snapshot_worker_instance_restarts(
                    session, worker.id
                )
                restarted = count_restarted_instances(before_restarts, after_restarts)
                if restarted > 0:
                    restart_note = f"{restarted} instance(s) restarted during upgrade"
                    attempt.message = (
                        f"{attempt.message}; {restart_note}"
                        if attempt.message
                        else restart_note
                    )
                attempt.phase = ClusterUpgradeAttemptPhase.COMPLETED.value
                attempt.reason = None
                attempt.finished_at = now
                restore_worker_maintenance_if_owned(worker, attempt)
                worker.upgrade_phase = ClusterUpgradeAttemptPhase.COMPLETED.value
                return
            return

        if "ready_since" in att_meta:
            att_meta.pop("ready_since", None)
            attempt_meta_map[att_key] = att_meta
            k8s_meta["attempt_meta"] = attempt_meta_map
            run.k8s = k8s_meta

        started_at = _as_utc(attempt.started_at) or now
        if (now - started_at).total_seconds() >= ATTEMPT_TIMEOUT_SECONDS:
            attempt.phase = ClusterUpgradeAttemptPhase.FAILED.value
            attempt.reason = (
                "not_ready"
                if cluster.provider == ClusterProvider.Kubernetes
                else "timeout"
            )
            attempt.message = attempt.message or "worker upgrade attempt timed out"
            attempt.finished_at = now
            restore_worker_maintenance_if_owned(worker, attempt)
            if worker is not None:
                worker.upgrade_phase = ClusterUpgradeAttemptPhase.FAILED.value

    async def _dispatch_attempt_for_switch(
        self,
        session: AsyncSession,
        run: ClusterUpgradeRun,
        attempt: ClusterUpgradeAttempt,
        worker: Optional[Worker],
        now: datetime,
    ) -> None:
        restart_counts = (
            await snapshot_worker_instance_restarts(session, worker.id)
            if worker is not None
            else {}
        )
        k8s_meta = dict(run.k8s or {})
        attempt_meta_map = dict(k8s_meta.get("attempt_meta") or {})
        attempt_meta_map[str(attempt.id)] = {"restart_counts": restart_counts}
        k8s_meta["attempt_meta"] = attempt_meta_map
        run.k8s = k8s_meta

        attempt.phase = ClusterUpgradeAttemptPhase.REQUESTED.value
        attempt.started_at = now
        if worker is not None:
            apply_worker_maintenance_for_attempt(worker, attempt, run.target_version)

    async def _reconcile_running(
        self,
        session: AsyncSession,
        cluster: Cluster,
        run: ClusterUpgradeRun,
        latest_attempts: List[ClusterUpgradeAttempt],
        workers_by_id: Dict[int, Worker],
        now: datetime,
    ) -> None:
        if await self._ensure_helper_alive_if_stale(cluster, run, latest_attempts, now):
            return

        for attempt in latest_attempts:
            if attempt.phase in (
                ClusterUpgradeAttemptPhase.REQUESTED.value,
                ClusterUpgradeAttemptPhase.SWITCHING.value,
            ):
                worker = (
                    workers_by_id.get(attempt.worker_id)
                    if attempt.worker_id is not None
                    else None
                )
                await self._reconcile_in_flight_attempt(
                    session, cluster, run, attempt, worker, now
                )

        in_flight = [
            a
            for a in latest_attempts
            if a.phase
            in (
                ClusterUpgradeAttemptPhase.REQUESTED.value,
                ClusterUpgradeAttemptPhase.SWITCHING.value,
            )
        ]
        prepulled = sorted(
            [
                a
                for a in latest_attempts
                if a.phase == ClusterUpgradeAttemptPhase.PREPULLED.value
            ],
            key=lambda a: a.id or 0,
        )
        failed = [
            a
            for a in latest_attempts
            if a.phase == ClusterUpgradeAttemptPhase.FAILED.value
        ]
        completed = [
            a
            for a in latest_attempts
            if a.phase == ClusterUpgradeAttemptPhase.COMPLETED.value
        ]

        options = run.options or {}
        batch_size = max(1, int(options.get("batch_size", 1)))
        max_failures = int(options.get("max_failures", 1))
        pause_requested = bool(options.get("pause_requested", False))
        hit_failure_limit = max_failures > 0 and len(failed) >= max_failures

        if pause_requested or hit_failure_limit:
            if not in_flight:
                if hit_failure_limit:
                    details = ", ".join(
                        f"{a.worker_name}({a.reason or 'failed'})" for a in failed
                    )
                    msg = (
                        f"paused: {len(failed)} failed worker(s) reached "
                        f"max_failures={max_failures}; completed={len(completed)}; "
                        f"failed: {details}"
                    )
                else:
                    msg = "paused by user"
                self._pause_run(cluster, run, msg)
            return

        if not prepulled and not in_flight:
            if failed:
                details = ", ".join(
                    f"{a.worker_name}({a.reason or 'failed'})" for a in failed
                )
                self._pause_run(
                    cluster,
                    run,
                    f"paused with {len(failed)} failed worker(s): {details}",
                )
            elif not completed:
                self._fail_run(cluster, run, "nothing_upgraded", now)
            else:
                self._complete_run(cluster, run, now)
            return

        slots = max(0, batch_size - len(in_flight))
        for attempt in prepulled[:slots]:
            worker = (
                workers_by_id.get(attempt.worker_id)
                if attempt.worker_id is not None
                else None
            )
            await self._dispatch_attempt_for_switch(session, run, attempt, worker, now)

    async def _reconcile_paused(
        self,
        session: AsyncSession,
        cluster: Cluster,
        run: ClusterUpgradeRun,
        latest_attempts: List[ClusterUpgradeAttempt],
        workers_by_id: Dict[int, Worker],
        now: datetime,
    ) -> None:
        if await self._ensure_helper_alive_if_stale(cluster, run, latest_attempts, now):
            return

        k8s_meta = dict(run.k8s or {})
        retried_prepull_ids = set(k8s_meta.get("retried_prepull_ids") or [])
        for attempt in latest_attempts:
            worker = (
                workers_by_id.get(attempt.worker_id)
                if attempt.worker_id is not None
                else None
            )
            if (
                attempt.phase == ClusterUpgradeAttemptPhase.PREPULLED.value
                and attempt.id in retried_prepull_ids
            ):
                maybe_rewrite_image_override(cluster, run)
                retried_prepull_ids.discard(attempt.id)
                k8s_meta["retried_prepull_ids"] = sorted(retried_prepull_ids)
                run.k8s = k8s_meta
                await self._dispatch_attempt_for_switch(
                    session, run, attempt, worker, now
                )
                continue

            if (
                cluster.provider != ClusterProvider.Kubernetes
                and attempt.phase == ClusterUpgradeAttemptPhase.PREPULLING.value
            ):
                started_at = _as_utc(attempt.started_at) or now
                if (now - started_at).total_seconds() >= PREPULL_TIMEOUT_SECONDS:
                    attempt.phase = ClusterUpgradeAttemptPhase.SKIPPED.value
                    attempt.reason = "pull_failed"
                    attempt.message = (
                        attempt.message or "prepull timed out after 30 minutes"
                    )
                    attempt.finished_at = now
                    if worker is not None:
                        worker.upgrade_phase = ClusterUpgradeAttemptPhase.SKIPPED.value
                continue

            if attempt.phase in (
                ClusterUpgradeAttemptPhase.REQUESTED.value,
                ClusterUpgradeAttemptPhase.SWITCHING.value,
            ):
                await self._reconcile_in_flight_attempt(
                    session, cluster, run, attempt, worker, now
                )

    async def reconcile_cluster_run(
        self,
        session: AsyncSession,
        cluster: Cluster,
        run: ClusterUpgradeRun,
        *,
        now: Optional[datetime] = None,
    ) -> None:
        """Reconcile a single claimed run. Unclaimed runs are ignored."""
        if cluster.active_upgrade_id != run.id:
            return
        tick_now = _as_utc(now) or _utc_now()

        if ClusterUpgradeRunPhase(run.phase).is_terminal:
            cluster.active_upgrade_id = None
            cluster.upgrade_phase = run.phase
            session.add(cluster)
            await session.commit()
            return

        att_res = await session.exec(
            select(ClusterUpgradeAttempt)
            .where(
                ClusterUpgradeAttempt.run_id == run.id,
                ClusterUpgradeAttempt.deleted_at.is_(None),
            )
            .order_by(ClusterUpgradeAttempt.id)
        )
        attempts = list(att_res.all()) if att_res is not None else []
        worker_ids = sorted({a.worker_id for a in attempts if a.worker_id is not None})
        workers_by_id: Dict[int, Worker] = {}
        if worker_ids:
            w_res = await session.exec(select(Worker).where(Worker.id.in_(worker_ids)))
            for w in w_res.all() if w_res is not None else []:
                if w.id is not None:
                    workers_by_id[w.id] = w

        self._apply_auto_rules(attempts, workers_by_id, run, tick_now)
        latest_attempts = list(latest_attempts_by_worker(attempts).values())

        if run.phase == ClusterUpgradeRunPhase.PENDING.value:
            await self._reconcile_pending(
                cluster, run, latest_attempts, workers_by_id, tick_now
            )
        elif run.phase == ClusterUpgradeRunPhase.PREPULLING.value:
            await self._reconcile_prepulling(
                session, cluster, run, latest_attempts, workers_by_id, tick_now
            )
        elif run.phase == ClusterUpgradeRunPhase.RUNNING.value:
            await self._reconcile_running(
                session, cluster, run, latest_attempts, workers_by_id, tick_now
            )
        elif run.phase == ClusterUpgradeRunPhase.PAUSED.value:
            await self._reconcile_paused(
                session, cluster, run, latest_attempts, workers_by_id, tick_now
            )

        recompute_run_counts(run, attempts)
        session.add(cluster)
        session.add(run)
        for attempt in attempts:
            session.add(attempt)
        for worker in workers_by_id.values():
            session.add(worker)
        await session.commit()
