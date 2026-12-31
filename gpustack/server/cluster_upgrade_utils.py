"""Pure helpers for cluster upgrade eligibility, target image resolution, and gating."""

from dataclasses import dataclass
import re
from typing import Dict, List, Optional, Tuple

from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from gpustack.config.config import get_cluster_image_name
from gpustack.extension import resolve_version_info
from gpustack.k8s.values import split_image_reference
from gpustack.schemas.cluster_upgrades import (
    ClusterUpgradeAttempt,
    ClusterUpgradeAttemptPhase,
    ClusterUpgradeRun,
    ClusterUpgradeRunPhase,
)
from gpustack.schemas.clusters import Cluster
from gpustack.schemas.workers import Worker, WorkerStateEnum
from gpustack.server.settings.container_registry import effective_registry

MIN_COMPATIBLE_WORKER_VERSION = "2.2.3"

_SEMVER_CORE_RE = re.compile(r"^[vV]?(\d+)\.(\d+)\.(\d+)(?:$|[.\-+].*)")


def parse_semver_core(version_str: Optional[str]) -> Optional[Tuple[int, int, int]]:
    """Extract numeric (major, minor, patch) tolerating leading 'v', rc, and build suffixes."""
    if not version_str:
        return None
    cleaned = version_str.strip()
    if not cleaned or cleaned.lower() == "unknown":
        return None
    match = _SEMVER_CORE_RE.match(cleaned)
    if not match:
        return None
    return (int(match.group(1)), int(match.group(2)), int(match.group(3)))


def classify_worker_eligibility(
    worker_version: Optional[str],
    server_version: str,
    min_compatible: str = MIN_COMPATIBLE_WORKER_VERSION,
) -> Tuple[str, Optional[str]]:
    """Classify a worker's version against the server target version.

    Returns:
        A pair ``(status, reason)`` where ``status`` is one of
        ``"up_to_date"``, ``"upgradable"``, or ``"manual"``.
    """
    worker_core = parse_semver_core(worker_version)
    if worker_core is None:
        return ("manual", "unparseable")

    assert worker_version is not None
    w_clean = worker_version.strip()
    s_clean = (server_version or "").strip()

    if w_clean.lstrip("vV") == "0.0.0" and s_clean.lstrip("vV") == "0.0.0":
        return ("up_to_date", None)

    min_core = parse_semver_core(min_compatible) or (2, 2, 3)
    if worker_core < min_core:
        return ("manual", "unsupported")

    if w_clean == s_clean:
        return ("up_to_date", None)

    return ("upgradable", None)


@dataclass(frozen=True)
class TargetImageResolution:
    """Resolved target image and optional image_name_override rewrite plan."""

    target_image: str
    current_override: Optional[str] = None
    target_override: Optional[str] = None
    needs_rewrite: bool = False
    pinned_digest: bool = False


def _target_tag_for_version(target_version: str) -> str:
    cleaned = (target_version or "").strip()
    if not cleaned or cleaned.removeprefix("v") == "0.0.0":
        return "dev"
    return cleaned


def resolve_upgrade_target_image(
    cluster: Cluster, target_version: str
) -> TargetImageResolution:
    """Resolve the upgrade target image and whether image_name_override needs rewriting.

    Rules:
    - Without ``worker_config.image_name_override``, compute from
      ``get_cluster_image_name``.
    - With ``image_name_override`` pinned by digest (``@sha256:...``), flag
      ``pinned_digest=True`` so callers mark it ``manual(image_pinned)``.
    - With ``image_name_override`` as ``[registry/]repo[:tag]``, replace only
      the tag with the target version tag; preserve registry and repository.
    """
    worker_config = getattr(cluster, "worker_config", None)
    override = (
        worker_config.image_name_override.strip()
        if worker_config and worker_config.image_name_override
        else None
    )
    target_tag = _target_tag_for_version(target_version)

    if override:
        if "@" in override:
            return TargetImageResolution(
                target_image=override,
                current_override=override,
                target_override=override,
                needs_rewrite=False,
                pinned_digest=True,
            )
        registry, repository, _ = split_image_reference(override)
        prefix = f"{registry}/" if registry else ""
        rewritten = f"{prefix}{repository}:{target_tag}"
        return TargetImageResolution(
            target_image=rewritten,
            current_override=override,
            target_override=rewritten,
            needs_rewrite=rewritten != override,
            pinned_digest=False,
        )

    default_image = get_cluster_image_name(
        worker_config,
        getattr(cluster, "system_default_container_registry", None),
        effective_registry,
    )
    if "@" in default_image:
        return TargetImageResolution(
            target_image=default_image,
            pinned_digest=True,
        )
    server_version = resolve_version_info()[0]
    if target_version and target_version != server_version:
        registry, repository, _ = split_image_reference(default_image)
        prefix = f"{registry}/" if registry else ""
        default_image = f"{prefix}{repository}:{target_tag}"
    return TargetImageResolution(target_image=default_image)


def build_manual_upgrade_command(target_image: str, worker_name: str) -> str:
    """One-shot Docker host command for upgrading a legacy worker without capability."""
    return (
        f"docker run --rm -v /var/run/docker.sock:/var/run/docker.sock "
        f"{target_image} gpustack upgrade --worker {worker_name}"
    )


def latest_attempts_by_worker(
    attempts: List[ClusterUpgradeAttempt],
) -> Dict[str, ClusterUpgradeAttempt]:
    """Return the latest attempt per worker (keyed by worker_id if present else name)."""
    latest: Dict[str, ClusterUpgradeAttempt] = {}
    for attempt in sorted(attempts, key=lambda a: (a.id or 0)):
        key = (
            f"id:{attempt.worker_id}"
            if attempt.worker_id is not None
            else f"name:{attempt.worker_name}"
        )
        latest[key] = attempt
    return latest


async def should_enable_upgrade_gate(
    session: AsyncSession,
    cluster: Cluster,
    target_version: Optional[str] = None,
) -> bool:
    """Determine whether ``worker.upgrade.enabled`` (OnDelete gate) must stay on.

    The gate stays enabled whenever the cluster has an active upgrade claim, or
    when the most recent upgrade run has not converged:
    - latest run is ``completed`` with zero skipped attempts -> ``False``
    - all READY workers already run ``target_version`` (at least one READY) -> ``False``
    - otherwise -> ``True`` (keep OnDelete so un-upgraded pods are not rolled).
    """
    if getattr(cluster, "active_upgrade_id", None) is not None:
        return True

    cluster_id = getattr(cluster, "id", None)
    if cluster_id is None:
        return False

    run_res = await session.exec(
        select(ClusterUpgradeRun)
        .where(
            ClusterUpgradeRun.cluster_id == cluster_id,
            ClusterUpgradeRun.deleted_at.is_(None),
        )
        .order_by(ClusterUpgradeRun.id.desc())
        .limit(1)
    )
    latest_run = run_res.first() if run_res is not None else None
    if latest_run is None:
        return False

    if latest_run.phase == ClusterUpgradeRunPhase.COMPLETED.value:
        att_res = await session.exec(
            select(ClusterUpgradeAttempt).where(
                ClusterUpgradeAttempt.run_id == latest_run.id,
                ClusterUpgradeAttempt.deleted_at.is_(None),
            )
        )
        attempts = list(att_res.all()) if att_res is not None else []
        latest_by_worker = latest_attempts_by_worker(attempts)
        has_skipped = any(
            a.phase == ClusterUpgradeAttemptPhase.SKIPPED.value
            for a in latest_by_worker.values()
        )
        if not has_skipped:
            return False

    effective_target = target_version or latest_run.target_version
    workers_res = await session.exec(
        select(Worker.worker_version).where(
            Worker.cluster_id == cluster_id,
            Worker.deleted_at.is_(None),
            Worker.state.in_([WorkerStateEnum.READY, WorkerStateEnum.MAINTENANCE]),
        )
    )
    versions = list(workers_res.all()) if workers_res is not None else []
    if versions and all(v == effective_target for v in versions):
        return False

    return True
