from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional

import sqlalchemy as sa
from pydantic import BaseModel, ConfigDict, Field as PydanticField
from sqlmodel import Column, Field, ForeignKey, Integer, JSON, SQLModel, String, Text

from gpustack.mixins import BaseModelMixin
from gpustack.schemas.common import PublicFields, UTCDateTime


class ClusterUpgradeRunPhase(str, Enum):
    """Lifecycle phase of a cluster upgrade run."""

    PENDING = "pending"
    PREPULLING = "prepulling"
    RUNNING = "running"
    PAUSED = "paused"
    COMPLETED = "completed"
    CANCELLED = "cancelled"
    FAILED = "failed"

    @property
    def is_terminal(self) -> bool:
        return self in (
            ClusterUpgradeRunPhase.COMPLETED,
            ClusterUpgradeRunPhase.CANCELLED,
            ClusterUpgradeRunPhase.FAILED,
        )


class ClusterUpgradeAttemptPhase(str, Enum):
    """Lifecycle phase of a single worker upgrade attempt."""

    PENDING = "pending"
    PREPULLING = "prepulling"
    PREPULLED = "prepulled"
    REQUESTED = "requested"
    SWITCHING = "switching"
    COMPLETED = "completed"
    FAILED = "failed"
    SKIPPED = "skipped"

    @property
    def is_terminal(self) -> bool:
        return self in (
            ClusterUpgradeAttemptPhase.COMPLETED,
            ClusterUpgradeAttemptPhase.FAILED,
            ClusterUpgradeAttemptPhase.SKIPPED,
        )


class WorkerUpgradeCapability(str, Enum):
    """Self-reported capability of a worker to perform in-place Docker upgrade."""

    SELF = "self"
    MANUAL_NOT_IN_DOCKER = "manual_not_in_docker"
    MANUAL_NO_DOCKER_SOCKET = "manual_no_docker_socket"
    MANUAL_CONTAINER_NOT_FOUND = "manual_container_not_found"
    MANUAL_INSPECT_FAILED = "manual_inspect_failed"
    MANUAL_COMPOSE = "manual_compose"
    MANUAL_SWARM = "manual_swarm"
    MANUAL_AUTO_REMOVE = "manual_auto_remove"
    MANUAL_STATIC_IP = "manual_static_ip"
    MANUAL_BRIDGE_PUBLISHED_PORT = "manual_bridge_published_port"


class ClusterUpgradeOptions(BaseModel):
    """Rolling-upgrade tuning knobs persisted on a run."""

    model_config = ConfigDict(extra="ignore")

    batch_size: int = PydanticField(default=1, ge=1, le=50)
    max_failures: int = PydanticField(default=1, ge=0, le=100)
    pause_requested: bool = False


class ClusterUpgradeApplyParams(BaseModel):
    """Kubernetes manifest render parameters solidified when a run is created."""

    model_config = ConfigDict(extra="ignore")

    gpu_vendors: Optional[List[str]] = None
    cpu_worker_enabled: Optional[bool] = None
    server_url: Optional[str] = None


class ClusterUpgradeK8sState(BaseModel):
    """Kubernetes execution metadata stored on a run."""

    model_config = ConfigDict(extra="ignore")

    namespace: Optional[str] = None
    mode: Optional[str] = None
    operator_image: Optional[str] = None
    chart_digest: Optional[str] = None
    desired_revision: Optional[str] = None
    previous_revision: Optional[str] = None
    template_digest: Optional[str] = None
    helper_seen_at: Optional[datetime] = None
    helper_silent_since: Optional[datetime] = None
    helper_pod_name: Optional[str] = None
    bootstrap_pod_name: Optional[str] = None
    update_strategy: Optional[str] = None
    reason: Optional[str] = None
    log_tail: Optional[str] = None


class ClusterUpgradeCounts(BaseModel):
    """Worker and attempt counters summarized on a run."""

    model_config = ConfigDict(extra="ignore")

    total: int = 0
    ready: int = 0
    up_to_date: int = 0
    eligible: int = 0
    manual: int = 0
    offline: int = 0
    done: int = 0
    failed: int = 0
    skipped: int = 0


class ClusterUpgradeTriggeredBy(BaseModel):
    """Principal that initiated a cluster upgrade run."""

    model_config = ConfigDict(extra="ignore")

    principal_id: Optional[int] = None
    name: Optional[str] = None


class ClusterUpgradeRun(BaseModelMixin, SQLModel, table=True):
    """One row per cluster upgrade run."""

    __tablename__ = "cluster_upgrade_runs"
    __table_args__ = (
        sa.Index("ix_cluster_upgrade_runs_cluster_id_id", "cluster_id", "id"),
    )

    id: Optional[int] = Field(default=None, primary_key=True)
    cluster_id: int = Field(
        sa_column=Column(
            Integer,
            ForeignKey("clusters.id", ondelete="CASCADE"),
            nullable=False,
        )
    )
    owner_principal_id: Optional[int] = Field(
        default=None,
        sa_column=Column(Integer, ForeignKey("principals.id"), nullable=False),
    )
    phase: str = Field(
        default=ClusterUpgradeRunPhase.PENDING.value,
        sa_column=Column(String(32), nullable=False),
    )
    message: Optional[str] = Field(default=None, sa_column=Column(Text, nullable=True))
    started_at: Optional[datetime] = Field(
        default=None, sa_column=Column(UTCDateTime, nullable=True)
    )
    finished_at: Optional[datetime] = Field(
        default=None, sa_column=Column(UTCDateTime, nullable=True)
    )
    target_image: str = Field(sa_column=Column(String(512), nullable=False))
    target_version: str = Field(sa_column=Column(String(128), nullable=False))
    options: Optional[Dict[str, Any]] = Field(
        default=None, sa_column=Column(JSON, nullable=True)
    )
    apply_params: Optional[Dict[str, Any]] = Field(
        default=None, sa_column=Column(JSON, nullable=True)
    )
    image_override_before: Optional[str] = Field(
        default=None, sa_column=Column(String(512), nullable=True)
    )
    image_override_after: Optional[str] = Field(
        default=None, sa_column=Column(String(512), nullable=True)
    )
    k8s: Optional[Dict[str, Any]] = Field(
        default=None, sa_column=Column(JSON, nullable=True)
    )
    counts: Optional[Dict[str, Any]] = Field(
        default=None, sa_column=Column(JSON, nullable=True)
    )
    triggered_by: Optional[Dict[str, Any]] = Field(
        default=None, sa_column=Column(JSON, nullable=True)
    )


class ClusterUpgradeAttempt(BaseModelMixin, SQLModel, table=True):
    """One row per worker upgrade attempt within a run."""

    __tablename__ = "cluster_upgrade_attempts"
    __table_args__ = (
        sa.Index("ix_cluster_upgrade_attempts_run_id_phase", "run_id", "phase"),
        sa.Index("ix_cluster_upgrade_attempts_worker_id_phase", "worker_id", "phase"),
        sa.UniqueConstraint(
            "request_id", name="uq_cluster_upgrade_attempts_request_id"
        ),
    )

    id: Optional[int] = Field(default=None, primary_key=True)
    run_id: int = Field(
        sa_column=Column(
            Integer,
            ForeignKey("cluster_upgrade_runs.id", ondelete="CASCADE"),
            nullable=False,
        )
    )
    cluster_id: int = Field(
        sa_column=Column(
            Integer,
            ForeignKey("clusters.id", ondelete="CASCADE"),
            nullable=False,
        )
    )
    owner_principal_id: Optional[int] = Field(
        default=None,
        sa_column=Column(Integer, ForeignKey("principals.id"), nullable=False),
    )
    worker_id: Optional[int] = Field(
        default=None,
        sa_column=Column(
            Integer,
            ForeignKey("workers.id", ondelete="SET NULL"),
            nullable=True,
        ),
    )
    worker_name: str = Field(sa_column=Column(String(255), nullable=False))
    request_id: str = Field(sa_column=Column(String(64), nullable=False))
    phase: str = Field(
        default=ClusterUpgradeAttemptPhase.PENDING.value,
        sa_column=Column(String(32), nullable=False),
    )
    reason: Optional[str] = Field(
        default=None, sa_column=Column(String(64), nullable=True)
    )
    message: Optional[str] = Field(default=None, sa_column=Column(Text, nullable=True))
    started_at: Optional[datetime] = Field(
        default=None, sa_column=Column(UTCDateTime, nullable=True)
    )
    finished_at: Optional[datetime] = Field(
        default=None, sa_column=Column(UTCDateTime, nullable=True)
    )
    from_version: Optional[str] = Field(
        default=None, sa_column=Column(String(128), nullable=True)
    )
    capability: Optional[str] = Field(
        default=None, sa_column=Column(String(64), nullable=True)
    )
    maintenance_before: Optional[Dict[str, Any]] = Field(
        default=None, sa_column=Column(JSON, nullable=True)
    )


class ClusterUpgradeRunPublic(PublicFields, BaseModel):
    """Public representation of a cluster upgrade run."""

    model_config = ConfigDict(from_attributes=True)

    cluster_id: int
    owner_principal_id: Optional[int] = None
    phase: ClusterUpgradeRunPhase
    message: Optional[str] = None
    started_at: Optional[datetime] = None
    finished_at: Optional[datetime] = None
    target_image: str
    target_version: str
    options: Optional[ClusterUpgradeOptions] = None
    apply_params: Optional[ClusterUpgradeApplyParams] = None
    image_override_before: Optional[str] = None
    image_override_after: Optional[str] = None
    k8s: Optional[ClusterUpgradeK8sState] = None
    counts: Optional[ClusterUpgradeCounts] = None
    triggered_by: Optional[ClusterUpgradeTriggeredBy] = None


class ClusterUpgradeAttemptPublic(PublicFields, BaseModel):
    """Public representation of a single worker upgrade attempt."""

    model_config = ConfigDict(from_attributes=True)

    run_id: int
    cluster_id: int
    owner_principal_id: Optional[int] = None
    worker_id: Optional[int] = None
    worker_name: str
    request_id: str
    phase: ClusterUpgradeAttemptPhase
    reason: Optional[str] = None
    message: Optional[str] = None
    started_at: Optional[datetime] = None
    finished_at: Optional[datetime] = None
    from_version: Optional[str] = None
    capability: Optional[str] = None
    maintenance_before: Optional[Dict[str, Any]] = None


class WorkerUpgradeRequest(BaseModel):
    """Upgrade command piggybacked on ``POST /v2/worker-status?include_identity=true``."""

    model_config = ConfigDict(extra="ignore")

    request_id: str
    action: str  # "prepull" | "switch"
    image: str


class WorkerUpgradeReport(BaseModel):
    """Worker upgrade progress report piggybacked on ``POST /v2/worker-status``."""

    model_config = ConfigDict(extra="ignore")

    request_id: str
    phase: str  # "prepulled" | "switching" | "completed" | "failed" | "skipped"
    reason: Optional[str] = None
    message: Optional[str] = None
    source: Optional[str] = None
    prev_container_name: Optional[str] = None


class ClusterUpgradeStatePublic(BaseModel):
    """Combined run and attempts response for upgrade endpoints."""

    run: ClusterUpgradeRunPublic
    attempts: List[ClusterUpgradeAttemptPublic]


class ClusterUpgradeCreate(BaseModel):
    """Request body for POST /v2/clusters/{id}/upgrade."""

    batch_size: int = PydanticField(default=1, ge=1, le=50)
    max_failures: int = PydanticField(default=1, ge=0, le=100)
    worker_ids: Optional[List[int]] = None
    apply_params: Optional[ClusterUpgradeApplyParams] = None


class ClusterUpgradePreviewWorkers(BaseModel):
    total: int = 0
    ready: int = 0
    up_to_date: int = 0
    eligible: int = 0
    manual: int = 0
    offline: int = 0


class ClusterUpgradeManualWorker(BaseModel):
    id: int
    name: str
    reason: str
    command: Optional[str] = None


class ClusterUpgradeEligibleWorker(BaseModel):
    id: int
    name: str
    from_version: Optional[str] = None
    capability: Optional[str] = None


class ClusterUpgradeImageOverridePreview(BaseModel):
    current: str
    target: str
    rewrite: bool


class ClusterUpgradeApplyParamsNeeded(BaseModel):
    gpu_vendors: Optional[bool] = None
    cpu_worker_enabled: Optional[bool] = None
    server_url: Optional[bool] = None


class ClusterUpgradePreviewK8s(BaseModel):
    namespace: str
    operator_image: str
    chart_digest: Optional[str] = None
    previous_revision: Optional[str] = None
    desired_revision: Optional[str] = None
    update_strategy: str = "unknown"


class ClusterUpgradePreviewDefaults(BaseModel):
    batch_size: int = 1
    max_failures: int = 1


class ClusterUpgradePreviewPublic(BaseModel):
    """Stateless preview response for GET /v2/clusters/{id}/upgrade/preview."""

    provider: str
    in_progress: bool
    target: str
    server_version: str
    workers: ClusterUpgradePreviewWorkers
    eligible_workers: List[ClusterUpgradeEligibleWorker] = PydanticField(
        default_factory=list
    )
    manual_workers: List[ClusterUpgradeManualWorker] = PydanticField(
        default_factory=list
    )
    image_override: Optional[ClusterUpgradeImageOverridePreview] = None
    apply_params_needed: Optional[ClusterUpgradeApplyParamsNeeded] = None
    k8s: Optional[ClusterUpgradePreviewK8s] = None
    defaults: ClusterUpgradePreviewDefaults = PydanticField(
        default_factory=ClusterUpgradePreviewDefaults
    )
    warnings: List[str] = PydanticField(default_factory=list)
