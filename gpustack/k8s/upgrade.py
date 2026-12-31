"""Server-side Kubernetes execution helpers for cluster upgrades.

All API server calls go through the cluster proxy using
``gpustack.gpu_instances.cluster_apis_util.get_k8s_client`` so the server
reuses the existing worker-proxy channel without requiring cluster kubeconfigs.
"""

import asyncio
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime, timezone
import logging
from typing import Any, Dict, List, Optional, Sequence, Tuple

from kubernetes_asyncio import client as k8s_client
from kubernetes_asyncio.client.exceptions import ApiException
import yaml

from gpustack.gpu_instances.cluster_apis_util import (
    DEFAULT_SYSTEM_NAMESPACE,
    get_k8s_client,
)
from gpustack.k8s.bootstrap import BOOTSTRAP_NAME, RELEASE_NAME, render_bootstrap
from gpustack.k8s.manifest_template import TemplateConfig
from gpustack.k8s.values import REGISTRATION_TOKEN_SECRET_NAME

logger = logging.getLogger(__name__)

UPGRADE_HELPER_LABEL = "gpustack.ai/upgrade-helper"
UPGRADE_PREPULL_LABEL = "gpustack.ai/upgrade-prepull"
UPGRADE_RUN_ID_LABEL = "gpustack.ai/upgrade-run-id"
MAX_LOG_TAIL_BYTES = 8192


def truncate_log_tail(text: Optional[str], max_bytes: int = MAX_LOG_TAIL_BYTES) -> str:
    """Keep the trailing UTF-8 bytes of a log message within ``max_bytes``."""
    if not text:
        return ""
    encoded = text.encode("utf-8")
    if len(encoded) <= max_bytes:
        return text
    return encoded[-max_bytes:].decode("utf-8", errors="ignore")


def _extract_k8s_namespace(cluster) -> str:
    k8s_options = getattr(cluster, "k8s_options", None)
    if k8s_options and getattr(k8s_options, "namespace", None):
        return k8s_options.namespace
    return DEFAULT_SYSTEM_NAMESPACE


def _parse_bool(value: Any) -> Optional[bool]:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        lower = value.strip().lower()
        if lower == "true":
            return True
        if lower == "false":
            return False
    return None


@dataclass
class K8sProbeResult:
    """Best-effort metadata read from a live Kubernetes cluster for preview."""

    previous_revision: Optional[str] = None
    gpu_vendors: Optional[List[str]] = None
    cpu_worker_enabled: Optional[bool] = None
    server_url: Optional[str] = None
    bootstrap_readable: bool = False
    update_strategy: str = "unknown"


async def _read_applied_revision(
    core_api: k8s_client.CoreV1Api,
    namespace: str,
    release_name: str = RELEASE_NAME,
) -> Optional[str]:
    try:
        cm = await core_api.read_namespaced_config_map(
            name=f"{release_name}-applied-revision",
            namespace=namespace,
        )
        data = getattr(cm, "data", None) or {}
        val = data.get("appliedRevision")
        return str(val) if val else None
    except ApiException as exc:
        if exc.status != 404:
            logger.debug(
                "Could not read %s-applied-revision in %s: %s",
                release_name,
                namespace,
                exc.status,
            )
        return None


async def _read_bootstrap_values(
    core_api: k8s_client.CoreV1Api,
    namespace: str,
    bootstrap_name: str = BOOTSTRAP_NAME,
) -> Optional[Dict[str, Any]]:
    try:
        cm = await core_api.read_namespaced_config_map(
            name=bootstrap_name,
            namespace=namespace,
        )
    except ApiException as exc:
        if exc.status != 404:
            logger.debug(
                "Could not read %s ConfigMap in %s: %s",
                bootstrap_name,
                namespace,
                exc.status,
            )
        return None

    data = getattr(cm, "data", None) or {}
    raw_values = data.get("values.yaml")
    if not raw_values:
        return None
    try:
        parsed = yaml.safe_load(raw_values)
    except yaml.YAMLError:
        return None
    return parsed if isinstance(parsed, dict) else None


async def probe_k8s_cluster_upgrade_info(
    server_api_port: int,
    cluster_id: int,
    registration_token: str,
    namespace: str = DEFAULT_SYSTEM_NAMESPACE,
    timeout: float = 5.0,
) -> K8sProbeResult:
    """Read applied revision and bootstrap ConfigMap values via cluster proxy.

    Worker ServiceAccounts cannot read DaemonSets, so ``update_strategy`` is
    always ``"unknown"`` in preview and populated later by the upgrade helper.
    """
    result = K8sProbeResult(update_strategy="unknown")
    if not registration_token:
        return result

    async def _probe() -> K8sProbeResult:
        async with get_k8s_client(
            server_api_port=server_api_port,
            cluster_id=cluster_id,
            cluster_registration_token=registration_token,
        ) as api_client:
            core_api = k8s_client.CoreV1Api(api_client)
            result.previous_revision = await _read_applied_revision(core_api, namespace)
            values = await _read_bootstrap_values(core_api, namespace)
            if values is not None:
                result.bootstrap_readable = True
                worker_vals = values.get("worker")
                if isinstance(worker_vals, dict):
                    vendors = worker_vals.get("gpuVendors")
                    if isinstance(vendors, list):
                        result.gpu_vendors = [
                            str(v) for v in vendors if isinstance(v, str) and v
                        ]
                    if "cpuEnabled" in worker_vals:
                        result.cpu_worker_enabled = _parse_bool(
                            worker_vals.get("cpuEnabled")
                        )
                    server_url = worker_vals.get("serverURL")
                    if isinstance(server_url, str) and server_url.strip():
                        result.server_url = server_url.strip().rstrip("/")
        return result

    try:
        return await asyncio.wait_for(_probe(), timeout=timeout)
    except Exception as exc:
        logger.debug(
            "K8s upgrade probe timed out or failed for cluster %s: %s",
            cluster_id,
            exc,
        )
        return result


async def upsert_bootstrap_rbac(
    api_client: k8s_client.ApiClient,
    namespace: str,
    bootstrap_name: str = BOOTSTRAP_NAME,
) -> None:
    """Ensure the bootstrap ServiceAccount and ClusterRoleBinding exist.

    On clusters registered with v2.3+ worker RBAC, the worker SA cannot read or
    create ServiceAccounts/ClusterRoleBindings, but the bootstrap objects were
    already created at registration time; a 403 Forbidden on create is therefore
    treated as already existing alongside 409 Conflict.
    """
    core_api = k8s_client.CoreV1Api(api_client)
    sa_body = {
        "apiVersion": "v1",
        "kind": "ServiceAccount",
        "metadata": {"name": bootstrap_name, "namespace": namespace},
    }
    try:
        await core_api.create_namespaced_service_account(
            namespace=namespace, body=sa_body
        )
    except ApiException as exc:
        if exc.status not in (403, 409):
            raise

    rbac_api = k8s_client.RbacAuthorizationV1Api(api_client)
    crb_body = {
        "apiVersion": "rbac.authorization.k8s.io/v1",
        "kind": "ClusterRoleBinding",
        "metadata": {"name": bootstrap_name},
        "subjects": [
            {
                "kind": "ServiceAccount",
                "name": bootstrap_name,
                "namespace": namespace,
            }
        ],
        "roleRef": {
            "kind": "ClusterRole",
            "name": "cluster-admin",
            "apiGroup": "rbac.authorization.k8s.io",
        },
    }
    try:
        await rbac_api.create_cluster_role_binding(body=crb_body)
    except ApiException as exc:
        if exc.status not in (403, 409):
            raise


def build_helper_pod_manifest(
    *,
    namespace: str,
    cluster_id: int,
    run_id: int,
    target_image: str,
    server_url: str,
    node_name: Optional[str],
    image_pull_secrets: Optional[Sequence[str]] = None,
    pod_name: Optional[str] = None,
    bootstrap_name: str = BOOTSTRAP_NAME,
) -> Dict[str, Any]:
    """Build the one-shot helper Pod spec pinned to the first eligible node."""
    if not pod_name:
        stamp = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
        pod_name = f"gpustack-upgrade-helper-{run_id}-{stamp}"

    pod_spec: Dict[str, Any] = {
        "serviceAccountName": bootstrap_name,
        "restartPolicy": "Never",
        "containers": [
            {
                "name": "upgrade-helper",
                "image": target_image,
                "imagePullPolicy": "IfNotPresent",
                "command": ["gpustack", "upgrade-helper"],
                "env": [
                    {"name": "GPUSTACK_SERVER_URL", "value": server_url},
                    {"name": "GPUSTACK_CLUSTER_ID", "value": str(cluster_id)},
                    {"name": "GPUSTACK_UPGRADE_RUN_ID", "value": str(run_id)},
                ],
                "envFrom": [
                    {
                        "secretRef": {
                            "name": REGISTRATION_TOKEN_SECRET_NAME,
                            "optional": False,
                        }
                    }
                ],
            }
        ],
    }
    if node_name:
        pod_spec["nodeName"] = node_name
    if image_pull_secrets:
        pod_spec["imagePullSecrets"] = [{"name": name} for name in image_pull_secrets]

    return {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": pod_name,
            "namespace": namespace,
            "labels": {
                "app": "gpustack-upgrade-helper",
                UPGRADE_HELPER_LABEL: "true",
                UPGRADE_RUN_ID_LABEL: str(run_id),
            },
        },
        "spec": pod_spec,
    }


async def create_helper_pod(
    api_client: k8s_client.ApiClient,
    *,
    namespace: str,
    cluster_id: int,
    run_id: int,
    target_image: str,
    server_url: str,
    node_name: Optional[str],
    image_pull_secrets: Optional[Sequence[str]] = None,
) -> str:
    """Upsert bootstrap RBAC and create a helper Pod for this run."""
    await upsert_bootstrap_rbac(api_client, namespace)
    pod_body = build_helper_pod_manifest(
        namespace=namespace,
        cluster_id=cluster_id,
        run_id=run_id,
        target_image=target_image,
        server_url=server_url,
        node_name=node_name,
        image_pull_secrets=image_pull_secrets,
    )
    core_api = k8s_client.CoreV1Api(api_client)
    created = await core_api.create_namespaced_pod(namespace=namespace, body=pod_body)
    return (
        getattr(getattr(created, "metadata", None), "name", None)
        or pod_body["metadata"]["name"]
    )


@dataclass
class ActiveHelperPodInfo:
    """Status snapshot of an active (Pending or Running) upgrade helper Pod."""

    name: str
    phase: str
    waiting_reason: Optional[str] = None
    waiting_message: Optional[str] = None
    is_container_creating: bool = False


def _extract_pod_waiting_info(pod: Any) -> Tuple[Optional[str], Optional[str], bool]:
    status = getattr(pod, "status", None)
    statuses = list(getattr(status, "container_statuses", None) or []) + list(
        getattr(status, "init_container_statuses", None) or []
    )
    for cs in statuses:
        waiting = getattr(getattr(cs, "state", None), "waiting", None)
        reason = getattr(waiting, "reason", None)
        if reason:
            msg = getattr(waiting, "message", None)
            return (
                str(reason),
                (str(msg) if msg else None),
                reason == "ContainerCreating",
            )
    return None, None, False


async def get_active_helper_pod(
    api_client: k8s_client.ApiClient,
    namespace: str,
    run_id: int,
) -> Optional[ActiveHelperPodInfo]:
    """Return status info for an active Pending or Running helper Pod, if any."""
    core_api = k8s_client.CoreV1Api(api_client)
    selector = f"{UPGRADE_HELPER_LABEL}=true,{UPGRADE_RUN_ID_LABEL}={run_id}"
    pod_list = await core_api.list_namespaced_pod(
        namespace=namespace,
        label_selector=selector,
    )
    active: Optional[ActiveHelperPodInfo] = None
    for pod in getattr(pod_list, "items", None) or []:
        phase = getattr(getattr(pod, "status", None), "phase", None)
        if phase not in ("Pending", "Running"):
            continue
        name = getattr(getattr(pod, "metadata", None), "name", None) or ""
        waiting_reason, waiting_message, is_creating = _extract_pod_waiting_info(pod)
        info = ActiveHelperPodInfo(
            name=name,
            phase=str(phase),
            waiting_reason=waiting_reason,
            waiting_message=waiting_message,
            is_container_creating=is_creating,
        )
        if phase == "Running":
            return info
        active = info
    return active


async def has_active_helper_pod(
    api_client: k8s_client.ApiClient,
    namespace: str,
    run_id: int,
) -> bool:
    """Return True if a Pending or Running helper Pod exists for ``run_id``."""
    return (await get_active_helper_pod(api_client, namespace, run_id)) is not None


async def delete_helper_pod(
    api_client: k8s_client.ApiClient,
    namespace: str,
    pod_name: str,
) -> None:
    """Delete an upgrade helper Pod, ignoring 404 Not Found."""
    core_api = k8s_client.CoreV1Api(api_client)
    try:
        await core_api.delete_namespaced_pod(name=pod_name, namespace=namespace)
    except ApiException as exc:
        if exc.status != 404:
            raise


async def read_pod_event_reason(
    api_client: k8s_client.ApiClient,
    namespace: str,
    pod_name: str,
    max_bytes: int = MAX_LOG_TAIL_BYTES,
) -> str:
    """Read the latest Kubernetes Event reason/message for a Pod if permitted."""
    core_api = k8s_client.CoreV1Api(api_client)
    try:
        events = await core_api.list_namespaced_event(
            namespace=namespace,
            field_selector=f"involvedObject.name={pod_name}",
        )
        items = getattr(events, "items", None) or []
        if not items:
            return ""
        last = items[-1]
        reason = getattr(last, "reason", None) or ""
        message = getattr(last, "message", None) or ""
        combined = f"{reason}: {message}".strip(": ")
        return truncate_log_tail(combined, max_bytes=max_bytes)
    except Exception as exc:
        logger.debug(
            "Could not read events for pod %s/%s: %s", namespace, pod_name, exc
        )
        return ""


async def verify_prepull_pods_ready(
    api_client: k8s_client.ApiClient,
    namespace: str,
    run_id: int,
    expected_nodes: Sequence[str],
) -> Tuple[bool, int, int]:
    """Verify via cluster proxy that every expected node has a Running prepull Pod."""
    expected = set(expected_nodes)
    if not expected:
        return True, 0, 0

    core_api = k8s_client.CoreV1Api(api_client)
    selector = f"{UPGRADE_PREPULL_LABEL}=true,{UPGRADE_RUN_ID_LABEL}={run_id}"
    pod_list = await core_api.list_namespaced_pod(
        namespace=namespace,
        label_selector=selector,
    )
    ready_nodes = set()
    for pod in getattr(pod_list, "items", None) or []:
        node = getattr(getattr(pod, "spec", None), "node_name", None)
        status = getattr(pod, "status", None)
        phase = getattr(status, "phase", None)
        if node in expected and phase == "Running":
            container_statuses = getattr(status, "container_statuses", None) or []
            if not container_statuses or all(
                getattr(cs, "ready", False)
                or getattr(getattr(cs, "state", None), "running", None) is not None
                for cs in container_statuses
            ):
                ready_nodes.add(node)

    return len(ready_nodes) == len(expected), len(ready_nodes), len(expected)


def job_doc_to_bootstrap_pod(job_doc: Dict[str, Any]) -> Dict[str, Any]:
    """Convert a rendered bootstrap Job document into a standalone Pod manifest.

    Worker ServiceAccounts can create Pods in the release namespace but do not
    hold ``batch/v1`` Job permissions.
    """
    job_meta = job_doc.get("metadata") or {}
    job_spec = job_doc.get("spec") or {}
    pod_spec = deepcopy((job_spec.get("template") or {}).get("spec") or {})
    pod_spec.setdefault("restartPolicy", "Never")
    if "activeDeadlineSeconds" in job_spec and "activeDeadlineSeconds" not in pod_spec:
        pod_spec["activeDeadlineSeconds"] = job_spec["activeDeadlineSeconds"]

    return {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": job_meta["name"],
            "namespace": job_meta["namespace"],
            "labels": {
                "app": BOOTSTRAP_NAME,
            },
        },
        "spec": pod_spec,
    }


@dataclass
class BootstrapApplyResult:
    pod_name: str
    desired_revision: str
    chart_digest: str
    operator_image: str
    namespace: str


async def _upsert_namespace(
    core_api: k8s_client.CoreV1Api, doc: Dict[str, Any]
) -> None:
    try:
        await core_api.create_namespace(body=doc)
    except ApiException as exc:
        if exc.status not in (403, 409):
            raise


async def _upsert_secret(core_api: k8s_client.CoreV1Api, doc: Dict[str, Any]) -> None:
    meta = doc["metadata"]
    try:
        await core_api.create_namespaced_secret(namespace=meta["namespace"], body=doc)
    except ApiException as exc:
        if exc.status == 409:
            await core_api.replace_namespaced_secret(
                name=meta["name"], namespace=meta["namespace"], body=doc
            )
        else:
            raise


async def _upsert_config_map(
    core_api: k8s_client.CoreV1Api, doc: Dict[str, Any]
) -> None:
    meta = doc["metadata"]
    try:
        await core_api.create_namespaced_config_map(
            namespace=meta["namespace"], body=doc
        )
    except ApiException as exc:
        if exc.status == 409:
            await core_api.replace_namespaced_config_map(
                name=meta["name"], namespace=meta["namespace"], body=doc
            )
        else:
            raise


def _extract_bootstrap_env(pod_doc: Dict[str, Any]) -> Tuple[str, str]:
    desired_revision = ""
    chart_digest = ""
    containers = (pod_doc.get("spec") or {}).get("containers") or []
    if not containers:
        return desired_revision, chart_digest
    for env_item in containers[0].get("env") or []:
        name = env_item.get("name")
        if name == "DESIRED_REVISION":
            desired_revision = str(env_item.get("value") or "")
        elif name == "CHART_DIGEST":
            chart_digest = str(env_item.get("value") or "")
    return desired_revision, chart_digest


async def _upsert_rbac_doc(
    core_api: k8s_client.CoreV1Api,
    rbac_api: k8s_client.RbacAuthorizationV1Api,
    doc: Dict[str, Any],
) -> None:
    kind = doc.get("kind")
    try:
        if kind == "ServiceAccount":
            await core_api.create_namespaced_service_account(
                namespace=doc["metadata"]["namespace"], body=doc
            )
        elif kind == "ClusterRoleBinding":
            await rbac_api.create_cluster_role_binding(body=doc)
    except ApiException as exc:
        if exc.status not in (403, 409):
            raise


async def apply_manifest_via_bootstrap_pod(
    api_client: k8s_client.ApiClient,
    config: TemplateConfig,
) -> BootstrapApplyResult:
    """Upsert all registration manifest objects and start bootstrap as a Pod."""
    manifest_yaml = render_bootstrap(config)
    docs = [doc for doc in yaml.safe_load_all(manifest_yaml) if isinstance(doc, dict)]

    core_api = k8s_client.CoreV1Api(api_client)
    rbac_api = k8s_client.RbacAuthorizationV1Api(api_client)

    pod_name = ""
    desired_revision = ""
    chart_digest = ""

    for doc in docs:
        kind = doc.get("kind")
        if kind == "Namespace":
            await _upsert_namespace(core_api, doc)
        elif kind == "Secret":
            await _upsert_secret(core_api, doc)
        elif kind == "ConfigMap":
            await _upsert_config_map(core_api, doc)
        elif kind in ("ServiceAccount", "ClusterRoleBinding"):
            await _upsert_rbac_doc(core_api, rbac_api, doc)
        elif kind == "Job":
            pod_doc = job_doc_to_bootstrap_pod(doc)
            desired_revision, chart_digest = _extract_bootstrap_env(pod_doc)
            created = await core_api.create_namespaced_pod(
                namespace=pod_doc["metadata"]["namespace"],
                body=pod_doc,
            )
            pod_name = (
                getattr(getattr(created, "metadata", None), "name", None)
                or pod_doc["metadata"]["name"]
            )

    return BootstrapApplyResult(
        pod_name=pod_name,
        desired_revision=desired_revision,
        chart_digest=chart_digest,
        operator_image=config.operator_image,
        namespace=config.namespace,
    )


async def read_pod_log_tail(
    api_client: k8s_client.ApiClient,
    namespace: str,
    pod_name: str,
    max_bytes: int = MAX_LOG_TAIL_BYTES,
) -> str:
    """Read the trailing log lines of a Pod, truncated to ``max_bytes``."""
    core_api = k8s_client.CoreV1Api(api_client)
    try:
        logs = await core_api.read_namespaced_pod_log(
            name=pod_name,
            namespace=namespace,
            tail_lines=100,
        )
        return truncate_log_tail(str(logs or ""), max_bytes=max_bytes)
    except Exception as exc:
        logger.debug("Failed to read pod log %s/%s: %s", namespace, pod_name, exc)
        return ""


async def check_bootstrap_status(
    api_client: k8s_client.ApiClient,
    namespace: str,
    pod_name: str,
    desired_revision: str,
    release_name: str = RELEASE_NAME,
) -> Tuple[str, Optional[str]]:
    """Check whether the bootstrap Pod applied ``desired_revision``.

    Returns:
        ``("succeeded", None)``, ``("failed", log_tail)``, or ``("running", None)``.
    """
    core_api = k8s_client.CoreV1Api(api_client)
    recorded = await _read_applied_revision(core_api, namespace, release_name)
    if desired_revision and recorded == desired_revision:
        return ("succeeded", None)

    try:
        pod = await core_api.read_namespaced_pod(name=pod_name, namespace=namespace)
    except ApiException as exc:
        if exc.status == 404:
            return ("failed", f"bootstrap pod {pod_name} not found")
        raise

    phase = getattr(getattr(pod, "status", None), "phase", None)
    if phase == "Failed":
        tail = await read_pod_log_tail(api_client, namespace, pod_name)
        return ("failed", tail or f"bootstrap pod {pod_name} failed")
    if phase == "Succeeded":
        recorded = await _read_applied_revision(core_api, namespace, release_name)
        if not desired_revision or recorded == desired_revision:
            return ("succeeded", None)
        tail = await read_pod_log_tail(api_client, namespace, pod_name)
        return (
            "failed",
            tail
            or f"bootstrap pod {pod_name} exited without applying revision {desired_revision}",
        )
    return ("running", None)
