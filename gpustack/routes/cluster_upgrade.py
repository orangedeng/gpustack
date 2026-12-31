"""Cluster one-click upgrade management and in-cluster helper API routes."""

from datetime import datetime, timezone
import logging
from typing import Any, Dict, List, Optional, Tuple
import uuid

from fastapi import APIRouter, Response, status
from pydantic import BaseModel
from sqlalchemy import update
from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from gpustack.api.exceptions import (
    ConflictException,
    ForbiddenException,
    InvalidException,
    NotFoundException,
)
from gpustack.api.tenant import (
    TenantContext,
    assert_cluster_visible,
    assert_cluster_writable,
    cluster_scoped_system,
    tenant_list_conditions,
)
from gpustack.config.config import get_global_config
from gpustack.extension import resolve_version_info
from gpustack.gpu_instances.cluster_apis_util import DEFAULT_SYSTEM_NAMESPACE
from gpustack.k8s.bootstrap import RELEASE_NAME, render_bootstrap
from gpustack.k8s.chart import chart_available, chart_digest
from gpustack.k8s.upgrade import (
    K8sProbeResult,
    probe_k8s_cluster_upgrade_info,
    truncate_log_tail,
)
from gpustack.k8s.values import applied_revision, build_chart_values
from gpustack.schemas.cluster_upgrades import (
    ClusterUpgradeApplyParams,
    ClusterUpgradeApplyParamsNeeded,
    ClusterUpgradeAttempt,
    ClusterUpgradeAttemptPhase,
    ClusterUpgradeAttemptPublic,
    ClusterUpgradeCreate,
    ClusterUpgradeEligibleWorker,
    ClusterUpgradeImageOverridePreview,
    ClusterUpgradeManualWorker,
    ClusterUpgradePreviewDefaults,
    ClusterUpgradePreviewK8s,
    ClusterUpgradePreviewPublic,
    ClusterUpgradePreviewWorkers,
    ClusterUpgradeRun,
    ClusterUpgradeRunPhase,
    ClusterUpgradeRunPublic,
    ClusterUpgradeStatePublic,
    WorkerUpgradeCapability,
)
from gpustack.schemas.clusters import Cluster, ClusterProvider, K8sOptions
from gpustack.schemas.workers import Worker, WorkerStateEnum
from gpustack.server.cluster_upgrade import (
    apply_worker_maintenance_for_attempt,
    build_upgrade_template_config,
    maybe_rewrite_image_override,
    recompute_run_counts,
    restore_worker_maintenance_if_owned,
    snapshot_worker_instance_restarts,
)
from gpustack.server.cluster_upgrade_utils import (
    TargetImageResolution,
    build_manual_upgrade_command,
    classify_worker_eligibility,
    latest_attempts_by_worker,
    resolve_upgrade_target_image,
)
from gpustack.server.deps import SessionDep, TenantContextDep

logger = logging.getLogger(__name__)

router = APIRouter()

_SUPPORTED_PROVIDERS = frozenset(
    {
        ClusterProvider.Kubernetes,
        ClusterProvider.Docker,
        ClusterProvider.DigitalOcean,
        ClusterProvider.Shuihua,
    }
)


class HelperReportPayload(BaseModel):
    """Payload posted by the in-cluster ``gpustack upgrade-helper`` Pod."""

    run_id: int
    kind: str
    node: Optional[str] = None
    request_id: Optional[str] = None
    phase: str
    reason: Optional[str] = None
    message: Optional[str] = None
    image_id: Optional[str] = None
    template_digest: Optional[str] = None
    update_strategy: Optional[str] = None


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _server_api_port() -> int:
    cfg = get_global_config()
    if cfg is not None and hasattr(cfg, "get_api_port"):
        return cfg.get_api_port()
    return getattr(cfg, "api_port", 30080) or 30080


def _cluster_namespace(cluster: Cluster) -> str:
    if cluster.k8s_options and cluster.k8s_options.namespace:
        return cluster.k8s_options.namespace
    cfg = get_global_config()
    if cfg and cfg.namespace:
        return cfg.namespace
    return DEFAULT_SYSTEM_NAMESPACE


async def _load_writable_cluster(
    session: AsyncSession, ctx: TenantContext, cluster_id: int
) -> Cluster:
    cluster = await Cluster.one_by_id(session, cluster_id)
    if not cluster or cluster.deleted_at is not None:
        raise NotFoundException(message=f"cluster {cluster_id} not found")
    assert_cluster_writable(ctx, cluster)
    return cluster


async def _load_helper_cluster(
    session: AsyncSession, ctx: TenantContext, cluster_id: int
) -> Cluster:
    """Authenticate a cluster registration token for helper endpoints.

    Uses the exact same cluster-scoped SYSTEM identity check as the apiserver
    proxy route, rejecting non-system callers, worker tokens, and tokens from
    other clusters.
    """
    if not cluster_scoped_system(ctx):
        raise ForbiddenException(
            message="Cluster registration token is required for helper endpoints"
        )
    cluster = await Cluster.one_by_id(session, cluster_id)
    if not cluster or cluster.deleted_at is not None:
        raise NotFoundException(message=f"cluster {cluster_id} not found")
    assert_cluster_visible(
        ctx, cluster, not_found_message=f"cluster {cluster_id} not found"
    )
    if ctx.scoped_cluster_id != cluster.id:
        raise NotFoundException(message=f"cluster {cluster_id} not found")
    return cluster


async def _load_cluster_workers(session: AsyncSession, cluster_id: int) -> List[Worker]:
    res = await session.exec(
        select(Worker)
        .where(Worker.cluster_id == cluster_id, Worker.deleted_at.is_(None))
        .order_by(Worker.id)
    )
    return list(res.all()) if res is not None else []


async def _load_run_and_attempts(
    session: AsyncSession,
    ctx: TenantContext,
    cluster: Cluster,
    *,
    require_active: bool = False,
) -> Tuple[ClusterUpgradeRun, List[ClusterUpgradeAttempt]]:
    run: Optional[ClusterUpgradeRun] = None
    if cluster.active_upgrade_id is not None:
        run = await ClusterUpgradeRun.one_by_id(session, cluster.active_upgrade_id)
        if run is not None and run.cluster_id != cluster.id:
            run = None
    elif not require_active:
        res = await session.exec(
            select(ClusterUpgradeRun)
            .where(
                ClusterUpgradeRun.cluster_id == cluster.id,
                ClusterUpgradeRun.deleted_at.is_(None),
                *tenant_list_conditions(ctx, ClusterUpgradeRun),
            )
            .order_by(ClusterUpgradeRun.id.desc())
            .limit(1)
        )
        run = res.first() if res is not None else None

    if run is None or run.deleted_at is not None:
        if require_active:
            raise ConflictException(
                message=f"Cluster {cluster.id} has no active upgrade run"
            )
        raise NotFoundException(message=f"Cluster {cluster.id} has no upgrade runs")

    att_res = await session.exec(
        select(ClusterUpgradeAttempt)
        .where(
            ClusterUpgradeAttempt.run_id == run.id,
            ClusterUpgradeAttempt.deleted_at.is_(None),
            *tenant_list_conditions(ctx, ClusterUpgradeAttempt),
        )
        .order_by(ClusterUpgradeAttempt.id)
    )
    attempts = list(att_res.all()) if att_res is not None else []
    return run, attempts


def _to_state_public(
    run: ClusterUpgradeRun, attempts: List[ClusterUpgradeAttempt]
) -> ClusterUpgradeStatePublic:
    return ClusterUpgradeStatePublic(
        run=ClusterUpgradeRunPublic.model_validate(run),
        attempts=[ClusterUpgradeAttemptPublic.model_validate(a) for a in attempts],
    )


def _classify_cluster_workers(
    cluster: Cluster,
    workers: List[Worker],
    server_version: str,
    image_resolution: TargetImageResolution,
) -> Dict[str, Any]:
    """Partition cluster workers into up_to_date / eligible / manual / offline."""
    eligible: List[Tuple[Worker, str]] = []
    manual: List[Tuple[Worker, str, Optional[str]]] = []
    up_to_date: List[Worker] = []
    offline: List[Worker] = []
    ready_count = 0

    for worker in workers:
        if worker.state not in (WorkerStateEnum.READY, WorkerStateEnum.MAINTENANCE):
            offline.append(worker)
            continue
        ready_count += 1
        status_kind, reason = classify_worker_eligibility(
            worker.worker_version, server_version
        )
        if status_kind == "up_to_date":
            up_to_date.append(worker)
            continue
        if status_kind == "manual":
            manual.append((worker, reason or "unsupported", None))
            continue

        if image_resolution.pinned_digest:
            manual.append((worker, "image_pinned", None))
            continue

        if cluster.provider == ClusterProvider.Kubernetes:
            eligible.append((worker, "k8s"))
            continue

        cap = worker.upgrade_capability
        if cap is None:
            cmd = build_manual_upgrade_command(
                image_resolution.target_image, worker.name
            )
            manual.append((worker, "worker_too_old", cmd))
        elif cap == WorkerUpgradeCapability.SELF.value:
            eligible.append((worker, cap))
        else:
            manual.append((worker, cap, None))

    return {
        "total": len(workers),
        "ready": ready_count,
        "up_to_date": up_to_date,
        "eligible": eligible,
        "manual": manual,
        "offline": offline,
    }


def _resolve_k8s_apply_params(
    cluster: Cluster,
    probe: K8sProbeResult,
    submitted: Optional[ClusterUpgradeApplyParams] = None,
) -> Tuple[
    Optional[List[str]],
    Optional[bool],
    Optional[str],
    Optional[ClusterUpgradeApplyParamsNeeded],
]:
    """Resolve K8s apply parameters in priority order:
    1. Persisted ``clusters.k8s_options``
    2. In-cluster ``gpustack-bootstrap`` ConfigMap readback
    3. Explicitly submitted ``apply_params`` (from preview confirmation)
    """
    stored = cluster.k8s_options
    cfg = get_global_config()

    gpu_vendors: Optional[List[str]] = None
    if stored is not None and stored.gpu_vendors is not None:
        gpu_vendors = list(stored.gpu_vendors)
    elif probe.gpu_vendors is not None:
        gpu_vendors = list(probe.gpu_vendors)
    elif submitted is not None and submitted.gpu_vendors is not None:
        gpu_vendors = list(submitted.gpu_vendors)

    cpu_worker_enabled: Optional[bool] = None
    if stored is not None and stored.cpu_worker_enabled is not None:
        cpu_worker_enabled = stored.cpu_worker_enabled
    elif probe.cpu_worker_enabled is not None:
        cpu_worker_enabled = probe.cpu_worker_enabled
    elif submitted is not None and submitted.cpu_worker_enabled is not None:
        cpu_worker_enabled = submitted.cpu_worker_enabled

    server_url: Optional[str] = None
    if cluster.server_url:
        server_url = cluster.server_url.rstrip("/")
    elif cfg is not None and cfg.server_external_url:
        server_url = cfg.server_external_url.rstrip("/")
    elif probe.server_url:
        server_url = probe.server_url.rstrip("/")
    elif submitted is not None and submitted.server_url:
        server_url = submitted.server_url.strip().rstrip("/") or None

    missing_vendors = gpu_vendors is None
    missing_cpu = cpu_worker_enabled is None
    missing_url = not server_url
    needed = (
        ClusterUpgradeApplyParamsNeeded(
            gpu_vendors=True if missing_vendors else None,
            cpu_worker_enabled=True if missing_cpu else None,
            server_url=True if missing_url else None,
        )
        if (missing_vendors or missing_cpu or missing_url)
        else None
    )
    return gpu_vendors, cpu_worker_enabled, server_url, needed


@router.get(
    "/{id}/upgrade/preview",
    response_model=ClusterUpgradePreviewPublic,
)
async def preview_cluster_upgrade(
    session: SessionDep,
    ctx: TenantContextDep,
    id: int,
):
    """Compute a live, side-effect-free upgrade preview for a cluster."""
    cluster = await _load_writable_cluster(session, ctx, id)
    server_version = resolve_version_info()[0]
    image_resolution = resolve_upgrade_target_image(cluster, server_version)
    workers = await _load_cluster_workers(session, cluster.id)
    classified = _classify_cluster_workers(
        cluster, workers, server_version, image_resolution
    )

    warnings: List[str] = []
    if cluster.provider not in _SUPPORTED_PROVIDERS:
        warnings.append(
            f"Cluster provider '{cluster.provider.value}' does not support managed upgrades."
        )
    if image_resolution.pinned_digest:
        warnings.append(
            "worker_config.image_name_override pins an image digest; update it to a "
            "tag reference before upgrading."
        )

    image_override_preview = None
    if image_resolution.current_override is not None:
        image_override_preview = ClusterUpgradeImageOverridePreview(
            current=image_resolution.current_override,
            target=image_resolution.target_override or image_resolution.target_image,
            rewrite=image_resolution.needs_rewrite,
        )

    apply_params_needed = None
    k8s_preview = None
    if cluster.provider == ClusterProvider.Kubernetes:
        namespace = _cluster_namespace(cluster)
        probe = await probe_k8s_cluster_upgrade_info(
            server_api_port=_server_api_port(),
            cluster_id=cluster.id,
            registration_token=cluster.registration_token or "",
            namespace=namespace,
            timeout=5.0,
        )
        gpu_vendors, cpu_enabled, server_url, apply_params_needed = (
            _resolve_k8s_apply_params(cluster, probe)
        )
        digest = chart_digest() if chart_available() else None
        if not digest:
            warnings.append("Packaged Helm chart is unavailable on this server.")
        desired_rev = None
        operator_image = (
            cluster.k8s_options.operator_image
            if cluster.k8s_options and cluster.k8s_options.operator_image
            else None
        ) or (getattr(get_global_config(), "operator_image", None) or "")
        if apply_params_needed is None and digest:
            synthetic_run = ClusterUpgradeRun(
                cluster_id=cluster.id,
                owner_principal_id=cluster.owner_principal_id,
                target_image=image_resolution.target_image,
                target_version=server_version,
                apply_params={
                    "gpu_vendors": gpu_vendors,
                    "cpu_worker_enabled": cpu_enabled,
                    "server_url": server_url,
                },
                k8s={"namespace": namespace},
            )
            try:
                tpl = await build_upgrade_template_config(
                    session, cluster, synthetic_run, worker_upgrade_enabled=True
                )
                operator_image = tpl.operator_image
                vals = build_chart_values(tpl)
                from gpustack.k8s.bootstrap import _read_asset

                desired_rev = applied_revision(
                    vals, _read_asset("bootstrap.sh"), digest
                )
            except ValueError as exc:
                warnings.append(str(exc))

        k8s_preview = ClusterUpgradePreviewK8s(
            namespace=namespace,
            operator_image=operator_image,
            chart_digest=digest,
            previous_revision=probe.previous_revision,
            desired_revision=desired_rev,
            update_strategy="unknown",
        )

    return ClusterUpgradePreviewPublic(
        provider=cluster.provider.value,
        in_progress=cluster.active_upgrade_id is not None,
        target=image_resolution.target_image,
        server_version=server_version,
        workers=ClusterUpgradePreviewWorkers(
            total=classified["total"],
            ready=classified["ready"],
            up_to_date=len(classified["up_to_date"]),
            eligible=len(classified["eligible"]),
            manual=len(classified["manual"]),
            offline=len(classified["offline"]),
        ),
        eligible_workers=[
            ClusterUpgradeEligibleWorker(
                id=w.id,
                name=w.name,
                from_version=w.worker_version,
                capability=w.upgrade_capability,
            )
            for w, _ in classified["eligible"]
        ],
        manual_workers=[
            ClusterUpgradeManualWorker(id=w.id, name=w.name, reason=reason, command=cmd)
            for w, reason, cmd in classified["manual"]
        ],
        image_override=image_override_preview,
        apply_params_needed=apply_params_needed,
        k8s=k8s_preview,
        defaults=ClusterUpgradePreviewDefaults(batch_size=1, max_failures=1),
        warnings=warnings,
    )


def _select_eligible_workers(
    eligible_pairs: List[Tuple[Worker, str]],
    requested_ids: Optional[List[int]],
) -> Tuple[List[Tuple[Worker, str]], List[Worker]]:
    if requested_ids is None:
        return eligible_pairs, []
    if not requested_ids:
        raise InvalidException(message="worker_ids cannot be empty")
    eligible_by_id = {w.id: (w, cap) for w, cap in eligible_pairs}
    invalid_ids = [wid for wid in requested_ids if wid not in eligible_by_id]
    if invalid_ids:
        raise InvalidException(
            message=f"Selected worker(s) are not eligible for upgrade: {invalid_ids}"
        )
    selected_set = set(requested_ids)
    selected = [(w, cap) for w, cap in eligible_pairs if w.id in selected_set]
    unselected = [w for w, _ in eligible_pairs if w.id not in selected_set]
    return selected, unselected


async def _validate_k8s_create_inputs(
    session: AsyncSession,
    cluster: Cluster,
    body: ClusterUpgradeCreate,
    target_image: str,
    server_version: str,
) -> Tuple[Dict[str, Any], Dict[str, Any], Optional[List[str]], Optional[bool]]:
    if not chart_available():
        raise InvalidException(
            message="Packaged Helm chart is not available on this server."
        )
    namespace = _cluster_namespace(cluster)
    probe = await probe_k8s_cluster_upgrade_info(
        server_api_port=_server_api_port(),
        cluster_id=cluster.id,
        registration_token=cluster.registration_token or "",
        namespace=namespace,
        timeout=5.0,
    )
    gpu_vendors, cpu_enabled, server_url, needed = _resolve_k8s_apply_params(
        cluster, probe, body.apply_params
    )
    if needed is not None:
        missing = [k for k, v in needed.model_dump(exclude_none=True).items() if v]
        raise InvalidException(
            message=f"Missing required Kubernetes apply parameters: {', '.join(missing)}"
        )

    apply_params = {
        "gpu_vendors": gpu_vendors,
        "cpu_worker_enabled": cpu_enabled,
        "server_url": server_url,
    }
    synthetic_run = ClusterUpgradeRun(
        cluster_id=cluster.id,
        owner_principal_id=cluster.owner_principal_id,
        target_image=target_image,
        target_version=server_version,
        apply_params=apply_params,
        k8s={"namespace": namespace},
    )
    try:
        tpl = await build_upgrade_template_config(
            session, cluster, synthetic_run, worker_upgrade_enabled=True
        )
        render_bootstrap(tpl)
    except ValueError as exc:
        raise InvalidException(message=f"Failed to render cluster manifest: {exc}")

    k8s_init: Dict[str, Any] = {
        "namespace": namespace,
        "mode": "pod",
        "operator_image": tpl.operator_image,
        "chart_digest": chart_digest(),
        "previous_revision": probe.previous_revision,
        "update_strategy": "unknown",
    }
    return apply_params, k8s_init, gpu_vendors, cpu_enabled


def _build_initial_attempts(
    *,
    run: ClusterUpgradeRun,
    cluster: Cluster,
    selected_eligible: List[Tuple[Worker, str]],
    unselected_eligible: List[Worker],
    classified: Dict[str, Any],
    now: datetime,
) -> List[ClusterUpgradeAttempt]:
    attempts: List[ClusterUpgradeAttempt] = []
    for worker, cap in selected_eligible:
        attempts.append(
            ClusterUpgradeAttempt(
                run_id=run.id,
                cluster_id=cluster.id,
                owner_principal_id=cluster.owner_principal_id,
                worker_id=worker.id,
                worker_name=worker.name,
                request_id=uuid.uuid4().hex,
                phase=ClusterUpgradeAttemptPhase.PENDING.value,
                from_version=worker.worker_version,
                capability=(
                    cap
                    if cluster.provider != ClusterProvider.Kubernetes
                    else worker.upgrade_capability
                ),
            )
        )
    skipped_groups = [
        (unselected_eligible, "not_selected"),
        (classified["up_to_date"], "up_to_date"),
        (classified["offline"], "offline"),
    ]
    for group_workers, reason in skipped_groups:
        for worker in group_workers:
            attempts.append(
                ClusterUpgradeAttempt(
                    run_id=run.id,
                    cluster_id=cluster.id,
                    owner_principal_id=cluster.owner_principal_id,
                    worker_id=worker.id,
                    worker_name=worker.name,
                    request_id=uuid.uuid4().hex,
                    phase=ClusterUpgradeAttemptPhase.SKIPPED.value,
                    reason=reason,
                    finished_at=now,
                    from_version=worker.worker_version,
                    capability=worker.upgrade_capability,
                )
            )
    for worker, reason, _ in classified["manual"]:
        attempts.append(
            ClusterUpgradeAttempt(
                run_id=run.id,
                cluster_id=cluster.id,
                owner_principal_id=cluster.owner_principal_id,
                worker_id=worker.id,
                worker_name=worker.name,
                request_id=uuid.uuid4().hex,
                phase=ClusterUpgradeAttemptPhase.SKIPPED.value,
                reason=reason,
                finished_at=now,
                from_version=worker.worker_version,
                capability=worker.upgrade_capability,
            )
        )
    return attempts


def _apply_persisted_k8s_params(
    cluster: Cluster,
    run_id: int,
    persist_vendors: Optional[List[str]],
    persist_cpu: Optional[bool],
) -> bool:
    if cluster.provider != ClusterProvider.Kubernetes or (
        persist_vendors is None and persist_cpu is None
    ):
        return False
    updated_k8s = (cluster.k8s_options or K8sOptions()).model_copy(deep=True)
    changed = False
    if persist_vendors is not None and updated_k8s.gpu_vendors != persist_vendors:
        updated_k8s.gpu_vendors = persist_vendors
        changed = True
    if persist_cpu is not None and updated_k8s.cpu_worker_enabled != persist_cpu:
        updated_k8s.cpu_worker_enabled = persist_cpu
        changed = True
    if changed:
        cluster.k8s_options = updated_k8s
        cluster.active_upgrade_id = run_id
        cluster.upgrade_phase = ClusterUpgradeRunPhase.PENDING.value
    return changed


@router.post(
    "/{id}/upgrade",
    response_model=ClusterUpgradeStatePublic,
    status_code=status.HTTP_202_ACCEPTED,
)
async def create_cluster_upgrade(
    session: SessionDep,
    ctx: TenantContextDep,
    id: int,
    body: Optional[ClusterUpgradeCreate] = None,
):
    """Create and atomically claim a new cluster upgrade run."""
    body = body or ClusterUpgradeCreate()
    cluster = await _load_writable_cluster(session, ctx, id)

    if cluster.provider not in _SUPPORTED_PROVIDERS:
        raise InvalidException(
            message=f"Provider '{cluster.provider.value}' is not supported for upgrade."
        )
    if cluster.active_upgrade_id is not None:
        raise ConflictException(
            message=f"Cluster {cluster.id} already has an active upgrade run."
        )

    server_version = resolve_version_info()[0]
    image_resolution = resolve_upgrade_target_image(cluster, server_version)
    if image_resolution.pinned_digest:
        raise InvalidException(
            message=(
                "worker_config.image_name_override is pinned by digest; "
                "update it to a tagged reference before upgrading."
            )
        )

    workers = await _load_cluster_workers(session, cluster.id)
    classified = _classify_cluster_workers(
        cluster, workers, server_version, image_resolution
    )
    selected_eligible, unselected_eligible = _select_eligible_workers(
        classified["eligible"], body.worker_ids
    )
    if not selected_eligible:
        raise InvalidException(
            message="No eligible workers available to upgrade in this cluster."
        )

    apply_params: Optional[Dict[str, Any]] = None
    k8s_init: Optional[Dict[str, Any]] = None
    persist_vendors: Optional[List[str]] = None
    persist_cpu: Optional[bool] = None
    if cluster.provider == ClusterProvider.Kubernetes:
        apply_params, k8s_init, persist_vendors, persist_cpu = (
            await _validate_k8s_create_inputs(
                session,
                cluster,
                body,
                image_resolution.target_image,
                server_version,
            )
        )

    now = _utc_now()
    run = ClusterUpgradeRun(
        cluster_id=cluster.id,
        owner_principal_id=cluster.owner_principal_id,
        phase=ClusterUpgradeRunPhase.PENDING.value,
        target_image=image_resolution.target_image,
        target_version=server_version,
        options={
            "batch_size": body.batch_size,
            "max_failures": body.max_failures,
            "pause_requested": False,
        },
        apply_params=apply_params,
        k8s=k8s_init,
        counts={
            "total": classified["total"],
            "ready": classified["ready"],
            "up_to_date": len(classified["up_to_date"]),
            "eligible": len(selected_eligible),
            "manual": len(classified["manual"]),
            "offline": len(classified["offline"]),
            "done": 0,
            "failed": 0,
            "skipped": 0,
        },
        triggered_by={
            "principal_id": getattr(ctx.user, "id", None),
            "name": getattr(ctx.user, "name", None)
            or getattr(ctx.user, "username", None),
        },
    )
    session.add(run)
    await session.flush()

    attempts = _build_initial_attempts(
        run=run,
        cluster=cluster,
        selected_eligible=selected_eligible,
        unselected_eligible=unselected_eligible,
        classified=classified,
        now=now,
    )
    for attempt in attempts:
        session.add(attempt)
    recompute_run_counts(run, attempts)
    await session.flush()

    claim_stmt = (
        update(Cluster)
        .where(Cluster.id == cluster.id, Cluster.active_upgrade_id.is_(None))
        .values(
            active_upgrade_id=run.id,
            upgrade_phase=ClusterUpgradeRunPhase.PENDING.value,
        )
    )
    claim_result = await session.exec(claim_stmt)
    if (claim_result.rowcount or 0) == 0:
        await session.rollback()
        raise ConflictException(
            message=f"Cluster {cluster.id} already has an active upgrade run."
        )

    if _apply_persisted_k8s_params(cluster, run.id, persist_vendors, persist_cpu):
        session.add(cluster)

    await session.commit()
    await session.refresh(run)
    for attempt in attempts:
        await session.refresh(attempt)
    return _to_state_public(run, attempts)


@router.get("/{id}/upgrade", response_model=ClusterUpgradeStatePublic)
async def get_cluster_upgrade(
    session: SessionDep,
    ctx: TenantContextDep,
    id: int,
):
    """Return the active or most recent upgrade run and its attempts."""
    cluster = await _load_writable_cluster(session, ctx, id)
    run, attempts = await _load_run_and_attempts(session, ctx, cluster)
    return _to_state_public(run, attempts)


@router.post("/{id}/upgrade/pause", response_model=ClusterUpgradeStatePublic)
async def pause_cluster_upgrade(
    session: SessionDep,
    ctx: TenantContextDep,
    id: int,
):
    """Request pausing an active running upgrade after the in-flight batch settles."""
    cluster = await _load_writable_cluster(session, ctx, id)
    run, attempts = await _load_run_and_attempts(
        session, ctx, cluster, require_active=True
    )
    if run.phase != ClusterUpgradeRunPhase.RUNNING.value:
        raise ConflictException(message=f"Cannot pause upgrade in phase '{run.phase}'")

    latest = list(latest_attempts_by_worker(attempts).values())
    in_flight = any(
        a.phase
        in (
            ClusterUpgradeAttemptPhase.REQUESTED.value,
            ClusterUpgradeAttemptPhase.SWITCHING.value,
        )
        for a in latest
    )
    options = dict(run.options or {})
    if in_flight:
        options["pause_requested"] = True
        run.options = options
    else:
        options["pause_requested"] = False
        run.options = options
        run.phase = ClusterUpgradeRunPhase.PAUSED.value
        run.message = "paused by user"
        cluster.upgrade_phase = ClusterUpgradeRunPhase.PAUSED.value
        session.add(cluster)

    session.add(run)
    await session.commit()
    return _to_state_public(run, attempts)


@router.post("/{id}/upgrade/resume", response_model=ClusterUpgradeStatePublic)
async def resume_cluster_upgrade(
    session: SessionDep,
    ctx: TenantContextDep,
    id: int,
):
    """Resume a paused upgrade run once no failed attempts remain unresolved."""
    cluster = await _load_writable_cluster(session, ctx, id)
    run, attempts = await _load_run_and_attempts(
        session, ctx, cluster, require_active=True
    )
    if run.phase != ClusterUpgradeRunPhase.PAUSED.value:
        raise ConflictException(message=f"Cannot resume upgrade in phase '{run.phase}'")

    latest = list(latest_attempts_by_worker(attempts).values())
    failed = [a for a in latest if a.phase == ClusterUpgradeAttemptPhase.FAILED.value]
    if failed:
        raise ConflictException(
            message=(
                f"Cannot resume upgrade while {len(failed)} failed attempt(s) "
                "remain unresolved; retry or skip them first."
            ),
            details={
                "failed_attempts": [
                    {
                        "id": a.id,
                        "worker_id": a.worker_id,
                        "worker_name": a.worker_name,
                        "reason": a.reason,
                    }
                    for a in failed
                ]
            },
        )

    options = dict(run.options or {})
    options["pause_requested"] = False
    run.options = options
    run.phase = ClusterUpgradeRunPhase.RUNNING.value
    cluster.upgrade_phase = ClusterUpgradeRunPhase.RUNNING.value
    session.add(run)
    session.add(cluster)
    await session.commit()
    return _to_state_public(run, attempts)


@router.post("/{id}/upgrade/cancel", response_model=ClusterUpgradeStatePublic)
async def cancel_cluster_upgrade(
    session: SessionDep,
    ctx: TenantContextDep,
    id: int,
):
    """Cancel any non-terminal upgrade run and release cluster claim."""
    cluster = await _load_writable_cluster(session, ctx, id)
    run, attempts = await _load_run_and_attempts(
        session, ctx, cluster, require_active=True
    )
    if ClusterUpgradeRunPhase(run.phase).is_terminal:
        raise ConflictException(
            message=f"Upgrade run {run.id} is already in terminal phase '{run.phase}'"
        )

    now = _utc_now()
    run.phase = ClusterUpgradeRunPhase.CANCELLED.value
    run.finished_at = now
    cluster.active_upgrade_id = None
    cluster.upgrade_phase = ClusterUpgradeRunPhase.CANCELLED.value

    session.add(run)
    session.add(cluster)
    await session.commit()
    return _to_state_public(run, attempts)


async def _retry_single_attempt(
    session: AsyncSession,
    cluster: Cluster,
    run: ClusterUpgradeRun,
    original: ClusterUpgradeAttempt,
    now: datetime,
) -> ClusterUpgradeAttempt:
    if original.worker_id is None:
        raise ConflictException(
            message=f"Worker '{original.worker_name}' is no longer in this cluster"
        )
    worker = await Worker.one_by_id(session, original.worker_id)
    if (
        worker is None
        or worker.deleted_at is not None
        or worker.cluster_id != cluster.id
    ):
        raise ConflictException(
            message=f"Worker '{original.worker_name}' is no longer in this cluster"
        )

    is_pull_retry = original.reason == "pull_failed"
    new_phase = (
        ClusterUpgradeAttemptPhase.PREPULLING.value
        if is_pull_retry
        else ClusterUpgradeAttemptPhase.REQUESTED.value
    )
    new_attempt = ClusterUpgradeAttempt(
        run_id=run.id,
        cluster_id=cluster.id,
        owner_principal_id=cluster.owner_principal_id,
        worker_id=worker.id,
        worker_name=worker.name,
        request_id=uuid.uuid4().hex,
        phase=new_phase,
        started_at=now,
        from_version=worker.worker_version or original.from_version,
        capability=worker.upgrade_capability or original.capability,
    )
    session.add(new_attempt)
    await session.flush()

    k8s_meta = dict(run.k8s or {})
    if is_pull_retry:
        retried_ids = list(k8s_meta.get("retried_prepull_ids") or [])
        retried_ids.append(new_attempt.id)
        k8s_meta["retried_prepull_ids"] = retried_ids
        run.k8s = k8s_meta
        worker.upgrade_phase = ClusterUpgradeAttemptPhase.PREPULLING.value
    else:
        restart_counts = await snapshot_worker_instance_restarts(session, worker.id)
        attempt_meta_map = dict(k8s_meta.get("attempt_meta") or {})
        attempt_meta_map[str(new_attempt.id)] = {"restart_counts": restart_counts}
        k8s_meta["attempt_meta"] = attempt_meta_map
        run.k8s = k8s_meta
        apply_worker_maintenance_for_attempt(worker, new_attempt, run.target_version)

    session.add(worker)
    session.add(run)
    return new_attempt


@router.post(
    "/{id}/upgrade/attempts/{aid}/retry",
    response_model=ClusterUpgradeStatePublic,
)
async def retry_cluster_upgrade_attempt(
    session: SessionDep,
    ctx: TenantContextDep,
    id: int,
    aid: int,
):
    """Create a fresh retry attempt for a failed or skipped worker while paused."""
    cluster = await _load_writable_cluster(session, ctx, id)
    run, attempts = await _load_run_and_attempts(
        session, ctx, cluster, require_active=True
    )
    if run.phase != ClusterUpgradeRunPhase.PAUSED.value:
        raise ConflictException(
            message="Retry is only allowed while the upgrade run is paused"
        )

    target = next((a for a in attempts if a.id == aid), None)
    if target is None:
        raise NotFoundException(message=f"Upgrade attempt {aid} not found")
    latest = latest_attempts_by_worker(attempts)
    if target.id not in {a.id for a in latest.values()}:
        raise ConflictException(
            message=f"Upgrade attempt {aid} has already been superseded"
        )
    if target.phase not in (
        ClusterUpgradeAttemptPhase.FAILED.value,
        ClusterUpgradeAttemptPhase.SKIPPED.value,
    ):
        raise ConflictException(
            message=f"Cannot retry attempt {aid} in phase '{target.phase}'"
        )

    now = _utc_now()
    new_attempt = await _retry_single_attempt(session, cluster, run, target, now)
    attempts.append(new_attempt)
    recompute_run_counts(run, attempts)
    session.add(run)
    await session.commit()
    await session.refresh(new_attempt)
    return _to_state_public(run, attempts)


@router.post(
    "/{id}/upgrade/attempts/{aid}/skip",
    response_model=ClusterUpgradeStatePublic,
)
async def skip_cluster_upgrade_attempt(
    session: SessionDep,
    ctx: TenantContextDep,
    id: int,
    aid: int,
):
    """Mark a failed or skipped attempt as skipped(user) so the run can resume."""
    cluster = await _load_writable_cluster(session, ctx, id)
    run, attempts = await _load_run_and_attempts(
        session, ctx, cluster, require_active=True
    )
    if run.phase != ClusterUpgradeRunPhase.PAUSED.value:
        raise ConflictException(
            message="Skip is only allowed while the upgrade run is paused"
        )

    target = next((a for a in attempts if a.id == aid), None)
    if target is None:
        raise NotFoundException(message=f"Upgrade attempt {aid} not found")
    if target.phase not in (
        ClusterUpgradeAttemptPhase.FAILED.value,
        ClusterUpgradeAttemptPhase.SKIPPED.value,
    ):
        raise ConflictException(
            message=f"Cannot skip attempt {aid} in phase '{target.phase}'"
        )

    target.phase = ClusterUpgradeAttemptPhase.SKIPPED.value
    target.reason = "user"
    target.finished_at = _utc_now()
    if target.worker_id is not None:
        worker = await Worker.one_by_id(session, target.worker_id)
        if worker is not None:
            restore_worker_maintenance_if_owned(worker, target)
            worker.upgrade_phase = ClusterUpgradeAttemptPhase.SKIPPED.value
            session.add(worker)

    recompute_run_counts(run, attempts)
    session.add(target)
    session.add(run)
    await session.commit()
    return _to_state_public(run, attempts)


@router.post("/{id}/upgrade/retry-failed", response_model=ClusterUpgradeStatePublic)
async def retry_failed_cluster_upgrade_attempts(
    session: SessionDep,
    ctx: TenantContextDep,
    id: int,
):
    """Batch-retry every worker whose latest attempt in the paused run is failed."""
    cluster = await _load_writable_cluster(session, ctx, id)
    run, attempts = await _load_run_and_attempts(
        session, ctx, cluster, require_active=True
    )
    if run.phase != ClusterUpgradeRunPhase.PAUSED.value:
        raise ConflictException(
            message="Batch retry is only allowed while the upgrade run is paused"
        )

    failed = [
        a
        for a in latest_attempts_by_worker(attempts).values()
        if a.phase == ClusterUpgradeAttemptPhase.FAILED.value
    ]
    if not failed:
        raise ConflictException(message="No failed attempts to retry")

    now = _utc_now()
    created: List[ClusterUpgradeAttempt] = []
    for orig in failed:
        new_attempt = await _retry_single_attempt(session, cluster, run, orig, now)
        attempts.append(new_attempt)
        created.append(new_attempt)

    recompute_run_counts(run, attempts)
    session.add(run)
    await session.commit()
    for a in created:
        await session.refresh(a)
    return _to_state_public(run, attempts)


@router.post("/{id}/upgrade/skip-failed", response_model=ClusterUpgradeStatePublic)
async def skip_failed_cluster_upgrade_attempts(
    session: SessionDep,
    ctx: TenantContextDep,
    id: int,
):
    """Batch-skip every worker whose latest attempt in the paused run is failed."""
    cluster = await _load_writable_cluster(session, ctx, id)
    run, attempts = await _load_run_and_attempts(
        session, ctx, cluster, require_active=True
    )
    if run.phase != ClusterUpgradeRunPhase.PAUSED.value:
        raise ConflictException(
            message="Batch skip is only allowed while the upgrade run is paused"
        )

    failed = [
        a
        for a in latest_attempts_by_worker(attempts).values()
        if a.phase == ClusterUpgradeAttemptPhase.FAILED.value
    ]
    if not failed:
        raise ConflictException(message="No failed attempts to skip")

    now = _utc_now()
    for target in failed:
        target.phase = ClusterUpgradeAttemptPhase.SKIPPED.value
        target.reason = "user"
        target.finished_at = now
        session.add(target)
        if target.worker_id is not None:
            worker = await Worker.one_by_id(session, target.worker_id)
            if worker is not None:
                restore_worker_maintenance_if_owned(worker, target)
                worker.upgrade_phase = ClusterUpgradeAttemptPhase.SKIPPED.value
                session.add(worker)

    recompute_run_counts(run, attempts)
    session.add(run)
    await session.commit()
    return _to_state_public(run, attempts)


@router.delete("/{id}/upgrade", status_code=status.HTTP_204_NO_CONTENT)
async def dismiss_cluster_upgrade_phase(
    session: SessionDep,
    ctx: TenantContextDep,
    id: int,
):
    """Clear the cluster list's ``upgrade_phase`` display without touching claims or history."""
    cluster = await _load_writable_cluster(session, ctx, id)
    cluster.upgrade_phase = None
    session.add(cluster)
    await session.commit()
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.get("/{id}/upgrade/helper/plan", include_in_schema=False)
async def get_cluster_upgrade_helper_plan(
    session: SessionDep,
    ctx: TenantContextDep,
    id: int,
):
    """Return the active (or latest) upgrade plan for the in-cluster helper Pod."""
    cluster = await _load_helper_cluster(session, ctx, id)
    run: Optional[ClusterUpgradeRun] = None
    if cluster.active_upgrade_id is not None:
        run = await ClusterUpgradeRun.one_by_id(session, cluster.active_upgrade_id)
    if run is None:
        res = await session.exec(
            select(ClusterUpgradeRun)
            .where(
                ClusterUpgradeRun.cluster_id == cluster.id,
                ClusterUpgradeRun.deleted_at.is_(None),
            )
            .order_by(ClusterUpgradeRun.id.desc())
            .limit(1)
        )
        run = res.first() if res is not None else None
    if run is None:
        raise NotFoundException(message=f"No upgrade run found for cluster {id}")

    att_res = await session.exec(
        select(ClusterUpgradeAttempt)
        .where(
            ClusterUpgradeAttempt.run_id == run.id,
            ClusterUpgradeAttempt.deleted_at.is_(None),
        )
        .order_by(ClusterUpgradeAttempt.id)
    )
    attempts = list(att_res.all()) if att_res is not None else []
    latest = list(latest_attempts_by_worker(attempts).values())
    k8s_meta = run.k8s or {}
    return {
        "run_id": run.id,
        "phase": run.phase,
        "target_image": run.target_image,
        "target_version": run.target_version,
        "options": run.options or {},
        "worker_ds_prefix": f"{RELEASE_NAME}-worker",
        "desired_revision": k8s_meta.get("desired_revision"),
        "template_digest": k8s_meta.get("template_digest"),
        "update_strategy": k8s_meta.get("update_strategy"),
        "attempts": [
            {
                "id": a.id,
                "request_id": a.request_id,
                "worker_name": a.worker_name,
                "node": a.worker_name,
                "phase": a.phase,
                "reason": a.reason,
                "started_at": a.started_at.isoformat() if a.started_at else None,
                "prepulled": a.phase
                in (
                    ClusterUpgradeAttemptPhase.PREPULLED.value,
                    ClusterUpgradeAttemptPhase.REQUESTED.value,
                    ClusterUpgradeAttemptPhase.SWITCHING.value,
                    ClusterUpgradeAttemptPhase.COMPLETED.value,
                ),
            }
            for a in latest
        ],
    }


async def _apply_helper_prepull_report(
    session: AsyncSession,
    cluster: Cluster,
    run: ClusterUpgradeRun,
    attempts: List[ClusterUpgradeAttempt],
    payload: HelperReportPayload,
    now: datetime,
) -> Dict[str, Any]:
    target = next(
        (
            a
            for a in attempts
            if (payload.request_id and a.request_id == payload.request_id)
            or (
                not payload.request_id
                and payload.node
                and a.worker_name == payload.node
            )
        ),
        None,
    )
    if target is None or target.phase not in (
        ClusterUpgradeAttemptPhase.PENDING.value,
        ClusterUpgradeAttemptPhase.PREPULLING.value,
    ):
        return {"accepted": False, "reason": "stale_attempt"}

    worker = (
        await Worker.one_by_id(session, target.worker_id)
        if target.worker_id is not None
        else None
    )
    if payload.phase == ClusterUpgradeAttemptPhase.PREPULLED.value:
        target.phase = ClusterUpgradeAttemptPhase.PREPULLED.value
        if payload.image_id:
            target.message = truncate_log_tail(f"image_id={payload.image_id}")
        if worker is not None:
            worker.upgrade_phase = ClusterUpgradeAttemptPhase.PREPULLED.value
            session.add(worker)
        maybe_rewrite_image_override(cluster, run)
        session.add(cluster)
    elif payload.phase in ("failed", "skipped"):
        target.phase = ClusterUpgradeAttemptPhase.SKIPPED.value
        target.reason = "pull_failed"
        target.message = truncate_log_tail(payload.message) if payload.message else None
        target.finished_at = now
        if worker is not None:
            worker.upgrade_phase = ClusterUpgradeAttemptPhase.SKIPPED.value
            session.add(worker)
    else:
        return {"accepted": False, "reason": "invalid_phase"}

    session.add(target)
    return {"accepted": True}


async def _apply_helper_attempt_report(
    session: AsyncSession,
    attempts: List[ClusterUpgradeAttempt],
    payload: HelperReportPayload,
    now: datetime,
) -> Dict[str, Any]:
    if not payload.request_id:
        return {"accepted": False, "reason": "missing_request_id"}
    target = next((a for a in attempts if a.request_id == payload.request_id), None)
    if target is None or ClusterUpgradeAttemptPhase(target.phase).is_terminal:
        return {"accepted": False, "reason": "stale_attempt"}

    worker = (
        await Worker.one_by_id(session, target.worker_id)
        if target.worker_id is not None
        else None
    )
    if payload.phase == ClusterUpgradeAttemptPhase.SWITCHING.value:
        if target.phase != ClusterUpgradeAttemptPhase.REQUESTED.value:
            return {"accepted": False, "reason": "stale_phase"}
        target.phase = ClusterUpgradeAttemptPhase.SWITCHING.value
        if payload.message:
            target.message = truncate_log_tail(payload.message)
        if worker is not None:
            worker.upgrade_phase = ClusterUpgradeAttemptPhase.SWITCHING.value
            session.add(worker)
    elif payload.phase == ClusterUpgradeAttemptPhase.FAILED.value:
        if target.phase not in (
            ClusterUpgradeAttemptPhase.REQUESTED.value,
            ClusterUpgradeAttemptPhase.SWITCHING.value,
        ):
            return {"accepted": False, "reason": "stale_phase"}
        target.phase = ClusterUpgradeAttemptPhase.FAILED.value
        target.reason = payload.reason or "not_ready"
        target.message = truncate_log_tail(payload.message) if payload.message else None
        target.finished_at = now
        if worker is not None:
            restore_worker_maintenance_if_owned(worker, target)
            worker.upgrade_phase = ClusterUpgradeAttemptPhase.FAILED.value
            session.add(worker)
    else:
        return {"accepted": False, "reason": "invalid_phase"}

    session.add(target)
    return {"accepted": True}


@router.post("/{id}/upgrade/helper/report", include_in_schema=False)
async def report_cluster_upgrade_helper(
    session: SessionDep,
    ctx: TenantContextDep,
    id: int,
    payload: HelperReportPayload,
):
    """Ingest status reports from the in-cluster upgrade helper Pod.

    Reports can only advance attempts to ``prepulled``, ``skipped(pull_failed)``,
    ``switching``, or ``failed(reason)``. ``completed`` is exclusively written by
    the server after verifying the worker's re-registered version and readiness.
    """
    cluster = await _load_helper_cluster(session, ctx, id)
    if cluster.active_upgrade_id != payload.run_id:
        return {"accepted": False, "reason": "stale_run"}

    run = await ClusterUpgradeRun.one_by_id(session, payload.run_id)
    if (
        run is None
        or run.cluster_id != cluster.id
        or ClusterUpgradeRunPhase(run.phase).is_terminal
    ):
        return {"accepted": False, "reason": "stale_run"}

    now = _utc_now()
    k8s_meta = dict(run.k8s or {})
    k8s_meta["helper_seen_at"] = now.isoformat()
    k8s_meta.pop("helper_silent_since", None)
    if payload.update_strategy:
        k8s_meta["update_strategy"] = payload.update_strategy
    if payload.template_digest and payload.phase != "drift":
        k8s_meta.setdefault("template_digest", payload.template_digest)
    run.k8s = k8s_meta

    if payload.phase == ClusterUpgradeAttemptPhase.COMPLETED.value:
        session.add(run)
        await session.commit()
        return {"accepted": False, "reason": "completed_not_allowed"}

    att_res = await session.exec(
        select(ClusterUpgradeAttempt)
        .where(
            ClusterUpgradeAttempt.run_id == run.id,
            ClusterUpgradeAttempt.deleted_at.is_(None),
        )
        .order_by(ClusterUpgradeAttempt.id)
    )
    attempts = list(att_res.all()) if att_res is not None else []

    result: Dict[str, Any] = {"accepted": True}
    if payload.kind == "prepull":
        result = await _apply_helper_prepull_report(
            session, cluster, run, attempts, payload, now
        )
    elif payload.kind == "attempt":
        result = await _apply_helper_attempt_report(session, attempts, payload, now)
    elif payload.kind == "helm":
        if payload.phase == "succeeded":
            k8s_meta["helm_succeeded"] = True
            if payload.template_digest:
                k8s_meta["template_digest"] = payload.template_digest
            run.k8s = k8s_meta
        elif payload.phase == "drift":
            run.phase = ClusterUpgradeRunPhase.PAUSED.value
            run.message = truncate_log_tail(
                payload.message or "worker DaemonSet template drift detected"
            )
            cluster.upgrade_phase = ClusterUpgradeRunPhase.PAUSED.value
            session.add(cluster)
    elif payload.kind != "heartbeat":
        result = {"accepted": False, "reason": "unknown_kind"}

    recompute_run_counts(run, attempts)
    session.add(run)
    await session.commit()
    return result
