"""In-cluster Kubernetes upgrade helper executed by ``gpustack upgrade-helper``.

Runs inside a one-shot Pod on the target worker cluster using the existing
``gpustack-bootstrap`` ServiceAccount. Keeps no durable state in memory: every
poll reconciles live cluster objects against the server's plan.
"""

from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import json
import logging
import os
from pathlib import Path
import time
from typing import Any, Dict, List, Optional, Sequence, Tuple

import httpx
from kubernetes import client as k8s_client, config as k8s_config
from kubernetes.client.exceptions import ApiException

from gpustack.k8s.bootstrap import RELEASE_NAME
from gpustack.k8s.upgrade import (
    MAX_LOG_TAIL_BYTES,
    UPGRADE_HELPER_LABEL,
    UPGRADE_PREPULL_LABEL,
    UPGRADE_RUN_ID_LABEL,
    truncate_log_tail,
)
from gpustack.ssl_context import make_ssl_context

logger = logging.getLogger(__name__)

DEFAULT_POLL_INTERVAL_SECONDS = 10.0
DEFAULT_PREPULL_TIMEOUT_SECONDS = 1800.0
DEFAULT_HEARTBEAT_INTERVAL_SECONDS = 30.0
PREPULL_RETRIED_ANNOTATION = "gpustack.ai/prepull-retried-nodes"
_PULL_ERROR_REASONS = frozenset(
    {
        "ErrImagePull",
        "ImagePullBackOff",
        "InvalidImageName",
        "ImageInspectError",
    }
)
_SERVICEACCOUNT_NAMESPACE_PATH = Path(
    "/var/run/secrets/kubernetes.io/serviceaccount/namespace"
)


def is_worker_daemonset_name(name: str, release_name: str = RELEASE_NAME) -> bool:
    """Match ``<release>-worker`` and ``<release>-worker-<vendor>`` DaemonSets."""
    base = f"{release_name}-worker"
    return name == base or name.startswith(f"{base}-")


def is_prepull_daemonset_name(name: str, release_name: str = RELEASE_NAME) -> bool:
    """Match ``<release>-prepull`` and ``<release>-prepull-<vendor>`` DaemonSets."""
    base = f"{release_name}-prepull"
    return name == base or name.startswith(f"{base}-")


def prepull_daemonset_name(
    worker_ds_name: str, release_name: str = RELEASE_NAME
) -> str:
    """Derive a prepull DaemonSet name that avoids ``<release>-worker*`` cleanup."""
    worker_base = f"{release_name}-worker"
    prepull_base = f"{release_name}-prepull"
    if worker_ds_name == worker_base:
        return prepull_base
    if worker_ds_name.startswith(f"{worker_base}-"):
        vendor = worker_ds_name[len(worker_base) + 1 :]
        return f"{prepull_base}-{vendor}"
    return f"{prepull_base}-{worker_ds_name}"


def _obj_to_dict(obj: Any) -> Any:
    if obj is None or isinstance(obj, (str, int, float, bool)):
        return obj
    if isinstance(obj, dict):
        return {k: _obj_to_dict(v) for k, v in obj.items() if v is not None}
    if isinstance(obj, (list, tuple)):
        return [_obj_to_dict(v) for v in obj]
    if hasattr(obj, "to_dict"):
        return _obj_to_dict(obj.to_dict())
    return obj


def _to_camel_key(key: str) -> str:
    parts = key.split("_")
    return parts[0] + "".join(p.capitalize() for p in parts[1:])


def _normalize_k8s_dict(obj: Any) -> Any:
    """Convert kubernetes Python client snake_case dicts to camelCase API dicts."""
    if obj is None or isinstance(obj, (str, int, float, bool)):
        return obj
    if isinstance(obj, list):
        return [_normalize_k8s_dict(item) for item in obj]
    if isinstance(obj, dict):
        out: Dict[str, Any] = {}
        for key, value in obj.items():
            if value is None:
                continue
            camel = _to_camel_key(key) if "_" in key else key
            if camel in (
                "matchLabels",
                "nodeSelector",
                "labels",
                "annotations",
            ) and isinstance(value, dict):
                out[camel] = dict(value)
            else:
                out[camel] = _normalize_k8s_dict(value)
        return out
    return _normalize_k8s_dict(_obj_to_dict(obj))


def _strip_worker_anti_affinity(
    affinity: Optional[Dict[str, Any]],
) -> Optional[Dict[str, Any]]:
    """Keep scheduling affinity rules while removing worker-component anti-affinity
    so prepull Pods can schedule onto nodes already running worker Pods.
    """
    if not affinity:
        return None
    cleaned = deepcopy(affinity)
    pod_anti = cleaned.get("podAntiAffinity")
    if isinstance(pod_anti, dict):
        required = pod_anti.get("requiredDuringSchedulingIgnoredDuringExecution")
        if isinstance(required, list):
            kept = []
            for term in required:
                labels = (
                    (term.get("labelSelector") or {}).get("matchLabels") or {}
                    if isinstance(term, dict)
                    else {}
                )
                if labels.get("app.kubernetes.io/component") == "worker":
                    continue
                kept.append(term)
            if kept:
                pod_anti["requiredDuringSchedulingIgnoredDuringExecution"] = kept
            else:
                pod_anti.pop("requiredDuringSchedulingIgnoredDuringExecution", None)
        if not pod_anti:
            cleaned.pop("podAntiAffinity", None)
    return cleaned or None


def build_prepull_daemonset(
    worker_ds: Any,
    *,
    target_image: str,
    run_id: int,
    release_name: str = RELEASE_NAME,
) -> Dict[str, Any]:
    """Generate a prepull DaemonSet mirroring scheduling constraints of a live worker DS."""
    ds_dict = _normalize_k8s_dict(_obj_to_dict(worker_ds))
    meta = ds_dict.get("metadata") or {}
    worker_ds_name = meta.get("name") or f"{release_name}-worker"
    namespace = meta.get("namespace") or "gpustack-system"
    prepull_name = prepull_daemonset_name(worker_ds_name, release_name)

    template_spec = (ds_dict.get("spec") or {}).get("template", {}).get("spec") or {}
    containers = template_spec.get("containers") or []
    pull_policy = (
        containers[0].get("imagePullPolicy")
        if containers and isinstance(containers[0], dict)
        else None
    ) or "IfNotPresent"

    pod_spec: Dict[str, Any] = {
        "hostNetwork": False,
        "hostIPC": False,
        "containers": [
            {
                "name": "prepull",
                "image": target_image,
                "imagePullPolicy": pull_policy,
                "command": ["tail", "-f", "/dev/null"],
                "resources": {},
            }
        ],
    }
    if template_spec.get("nodeSelector"):
        pod_spec["nodeSelector"] = deepcopy(template_spec["nodeSelector"])
    cleaned_affinity = _strip_worker_anti_affinity(template_spec.get("affinity"))
    if cleaned_affinity:
        pod_spec["affinity"] = cleaned_affinity
    if template_spec.get("tolerations"):
        pod_spec["tolerations"] = deepcopy(template_spec["tolerations"])
    if template_spec.get("imagePullSecrets"):
        pod_spec["imagePullSecrets"] = deepcopy(template_spec["imagePullSecrets"])

    labels = {
        "app": prepull_name,
        UPGRADE_PREPULL_LABEL: "true",
        UPGRADE_RUN_ID_LABEL: str(run_id),
    }

    return {
        "apiVersion": "apps/v1",
        "kind": "DaemonSet",
        "metadata": {
            "name": prepull_name,
            "namespace": namespace,
            "labels": dict(labels),
        },
        "spec": {
            "selector": {"matchLabels": {"app": prepull_name}},
            "template": {
                "metadata": {"labels": dict(labels)},
                "spec": pod_spec,
            },
        },
    }


def compute_worker_ds_template_digest(worker_daemonsets: Sequence[Any]) -> str:
    """Deterministic digest of all live worker DaemonSet pod templates."""
    if not worker_daemonsets:
        return ""
    entries: List[Tuple[str, Any]] = []
    for ds in worker_daemonsets:
        ds_dict = _normalize_k8s_dict(_obj_to_dict(ds))
        name = (ds_dict.get("metadata") or {}).get("name") or ""
        template = (ds_dict.get("spec") or {}).get("template") or {}
        entries.append((name, template))
    entries.sort(key=lambda item: item[0])
    encoded = json.dumps(entries, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()[:16]


def summarize_update_strategy(worker_daemonsets: Sequence[Any]) -> str:
    """Summarize live worker DaemonSets' updateStrategy types."""
    strategies = set()
    for ds in worker_daemonsets:
        ds_dict = _normalize_k8s_dict(_obj_to_dict(ds))
        strategy_type = (
            (ds_dict.get("spec") or {}).get("updateStrategy", {}).get("type")
        )
        if strategy_type:
            strategies.add(str(strategy_type))
    if not strategies:
        return "unknown"
    if len(strategies) == 1:
        return next(iter(strategies))
    return "mixed"


def is_worker_pod(pod: Any, release_name: str = RELEASE_NAME) -> bool:
    """Return True if ``pod`` is owned by a live worker DaemonSet (excluding prepull/helper)."""
    meta = getattr(pod, "metadata", None)
    labels = (getattr(meta, "labels", None) or {}) if meta is not None else {}
    if (
        labels.get(UPGRADE_PREPULL_LABEL) == "true"
        or labels.get(UPGRADE_HELPER_LABEL) == "true"
    ):
        return False

    owners = (getattr(meta, "owner_references", None) or []) if meta is not None else []
    for owner in owners:
        if getattr(owner, "kind", None) == "DaemonSet" and is_worker_daemonset_name(
            getattr(owner, "name", "") or "", release_name
        ):
            return True

    app_label = labels.get("app") or ""
    return is_worker_daemonset_name(app_label, release_name)


def _pod_pull_error_reason(pod: Any) -> Optional[str]:
    statuses = getattr(getattr(pod, "status", None), "container_statuses", None) or []
    for cs in statuses:
        waiting = getattr(getattr(cs, "state", None), "waiting", None)
        reason = getattr(waiting, "reason", None)
        if reason in _PULL_ERROR_REASONS:
            msg = getattr(waiting, "message", None)
            return f"{reason}: {msg}" if msg else str(reason)
    return None


def _pod_crashloop_detail(pod: Any) -> Optional[str]:
    statuses = getattr(getattr(pod, "status", None), "container_statuses", None) or []
    for cs in statuses:
        waiting = getattr(getattr(cs, "state", None), "waiting", None)
        reason = getattr(waiting, "reason", None)
        restarts = int(getattr(cs, "restart_count", 0) or 0)
        if reason == "CrashLoopBackOff" or restarts >= 3:
            return f"{reason or 'restarting'} (restarts={restarts})"
    return None


def _pod_image_and_ready(pod: Any) -> Tuple[Optional[str], Optional[str], bool]:
    spec_containers = getattr(getattr(pod, "spec", None), "containers", None) or []
    spec_image = getattr(spec_containers[0], "image", None) if spec_containers else None
    status = getattr(pod, "status", None)
    phase = getattr(status, "phase", None)
    statuses = getattr(status, "container_statuses", None) or []
    image_id = None
    if statuses:
        cs = statuses[0]
        image_id = getattr(cs, "image_id", None)
    is_ready = phase == "Running" and (
        bool(statuses) and all(bool(getattr(cs, "ready", False)) for cs in statuses)
    )
    return spec_image, image_id, (is_ready if statuses else phase == "Running")


def _pod_is_prepull_ready(pod: Any) -> Tuple[bool, Optional[str]]:
    status = getattr(pod, "status", None)
    if getattr(status, "phase", None) != "Running":
        return False, None
    statuses = getattr(status, "container_statuses", None) or []
    if not statuses:
        return True, None
    cs = statuses[0]
    running = getattr(getattr(cs, "state", None), "running", None) is not None
    ready = bool(getattr(cs, "ready", False))
    if running or ready:
        return True, getattr(cs, "image_id", None)
    return False, None


def _parse_iso_datetime(value: Optional[str]) -> Optional[datetime]:
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except ValueError:
        return None


def detect_incluster_namespace(default: str = "gpustack-system") -> str:
    env_ns = os.getenv("GPUSTACK_NAMESPACE")
    if env_ns:
        return env_ns.strip()
    if _SERVICEACCOUNT_NAMESPACE_PATH.is_file():
        text = _SERVICEACCOUNT_NAMESPACE_PATH.read_text(encoding="utf-8").strip()
        if text:
            return text
    return default


class UpgradeHelperRunner:
    """Stateless polling loop driving prepull DaemonSets and OnDelete Pod deletion."""

    def __init__(
        self,
        *,
        server_url: str,
        cluster_id: int,
        run_id: int,
        token: str,
        namespace: str,
        release_name: str = RELEASE_NAME,
        core_api: Optional[k8s_client.CoreV1Api] = None,
        apps_api: Optional[k8s_client.AppsV1Api] = None,
        http_client: Optional[httpx.Client] = None,
        poll_interval: float = DEFAULT_POLL_INTERVAL_SECONDS,
        prepull_timeout_seconds: float = DEFAULT_PREPULL_TIMEOUT_SECONDS,
        now_fn=None,
    ):
        self.server_url = server_url.rstrip("/")
        self.cluster_id = cluster_id
        self.run_id = run_id
        self.token = token
        self.namespace = namespace
        self.release_name = release_name
        self.poll_interval = poll_interval
        self.prepull_timeout_seconds = prepull_timeout_seconds
        self._now_fn = now_fn or (lambda: datetime.now(timezone.utc))
        self._last_report_monotonic = 0.0

        if core_api is None or apps_api is None:
            k8s_config.load_incluster_config()
            self.core_api = core_api or k8s_client.CoreV1Api()
            self.apps_api = apps_api or k8s_client.AppsV1Api()
        else:
            self.core_api = core_api
            self.apps_api = apps_api

        self._owns_http_client = http_client is None
        self.http_client = http_client or httpx.Client(
            timeout=30.0,
            verify=make_ssl_context(),
            headers={"Authorization": f"Bearer {self.token}"},
        )

    def close(self) -> None:
        if self._owns_http_client:
            self.http_client.close()

    def _plan_url(self) -> str:
        return f"{self.server_url}/v2/clusters/{self.cluster_id}/upgrade/helper/plan"

    def _report_url(self) -> str:
        return f"{self.server_url}/v2/clusters/{self.cluster_id}/upgrade/helper/report"

    def fetch_plan(self) -> Dict[str, Any]:
        resp = self.http_client.get(
            self._plan_url(),
            headers={"Authorization": f"Bearer {self.token}"},
        )
        resp.raise_for_status()
        return resp.json()

    def send_report(self, payload: Dict[str, Any]) -> None:
        body = {"run_id": self.run_id, **payload}
        resp = self.http_client.post(
            self._report_url(),
            json=body,
            headers={"Authorization": f"Bearer {self.token}"},
        )
        resp.raise_for_status()
        self._last_report_monotonic = time.monotonic()

    def list_worker_daemonsets(self) -> List[Any]:
        ds_list = self.apps_api.list_namespaced_daemon_set(namespace=self.namespace)
        return [
            ds
            for ds in (getattr(ds_list, "items", None) or [])
            if is_worker_daemonset_name(
                getattr(getattr(ds, "metadata", None), "name", "") or "",
                self.release_name,
            )
        ]

    def cleanup_prepull_daemonsets(self) -> int:
        """Delete all prepull DaemonSets in the namespace."""
        ds_list = self.apps_api.list_namespaced_daemon_set(namespace=self.namespace)
        deleted = 0
        for ds in getattr(ds_list, "items", None) or []:
            meta = getattr(ds, "metadata", None)
            name = getattr(meta, "name", "") or ""
            labels = getattr(meta, "labels", None) or {}
            if (
                is_prepull_daemonset_name(name, self.release_name)
                or labels.get(UPGRADE_PREPULL_LABEL) == "true"
            ):
                try:
                    self.apps_api.delete_namespaced_daemon_set(
                        name=name, namespace=self.namespace
                    )
                    deleted += 1
                except ApiException as exc:
                    if exc.status != 404:
                        logger.warning(
                            "Failed to delete prepull DaemonSet %s: %s", name, exc
                        )
        return deleted

    def ensure_prepull_daemonsets(
        self, worker_daemonsets: Sequence[Any], target_image: str
    ) -> Dict[str, Any]:
        """Ensure one prepull DaemonSet exists per live worker DaemonSet."""
        existing_list = self.apps_api.list_namespaced_daemon_set(
            namespace=self.namespace,
            label_selector=f"{UPGRADE_PREPULL_LABEL}=true,{UPGRADE_RUN_ID_LABEL}={self.run_id}",
        )
        existing_by_name = {
            getattr(getattr(ds, "metadata", None), "name", ""): ds
            for ds in (getattr(existing_list, "items", None) or [])
        }
        result: Dict[str, Any] = {}
        for worker_ds in worker_daemonsets:
            body = build_prepull_daemonset(
                worker_ds,
                target_image=target_image,
                run_id=self.run_id,
                release_name=self.release_name,
            )
            name = body["metadata"]["name"]
            if name in existing_by_name:
                result[name] = existing_by_name[name]
                continue
            try:
                created = self.apps_api.create_namespaced_daemon_set(
                    namespace=self.namespace, body=body
                )
                result[name] = created
            except ApiException as exc:
                if exc.status == 409:
                    result[name] = self.apps_api.read_namespaced_daemon_set(
                        name=name, namespace=self.namespace
                    )
                else:
                    raise
        return result

    def _read_pod_event_reason(self, pod_name: str) -> str:
        try:
            events = self.core_api.list_namespaced_event(
                namespace=self.namespace,
                field_selector=f"involvedObject.name={pod_name}",
            )
            items = getattr(events, "items", None) or []
            if not items:
                return ""
            last = items[-1]
            reason = getattr(last, "reason", "") or ""
            msg = getattr(last, "message", "") or ""
            return truncate_log_tail(f"{reason}: {msg}".strip(": "))
        except Exception:
            return ""

    def _read_pod_log_tail(self, pod_name: str) -> str:
        try:
            text = self.core_api.read_namespaced_pod_log(
                name=pod_name,
                namespace=self.namespace,
                tail_lines=100,
            )
            return truncate_log_tail(str(text or ""), max_bytes=MAX_LOG_TAIL_BYTES)
        except Exception as exc:
            logger.debug("Failed to read pod logs for %s: %s", pod_name, exc)
            return ""

    def _retried_nodes_on_ds(self, ds: Any) -> set[str]:
        annotations = getattr(getattr(ds, "metadata", None), "annotations", None) or {}
        raw = annotations.get(PREPULL_RETRIED_ANNOTATION) or ""
        return {n.strip() for n in raw.split(",") if n.strip()}

    def _mark_node_retried_on_ds(self, ds_name: str, nodes: set[str]) -> None:
        patch = {
            "metadata": {
                "annotations": {PREPULL_RETRIED_ANNOTATION: ",".join(sorted(nodes))}
            }
        }
        try:
            self.apps_api.patch_namespaced_daemon_set(
                name=ds_name, namespace=self.namespace, body=patch
            )
        except Exception as exc:
            logger.debug("Failed to record prepull retry on %s: %s", ds_name, exc)

    def _handle_prepull_pull_error(
        self,
        *,
        attempt: Dict[str, Any],
        node: str,
        pod: Any,
        pull_err: str,
        prepull_ds_map: Dict[str, Any],
        now: datetime,
    ) -> bool:
        started_at = _parse_iso_datetime(attempt.get("started_at")) or getattr(
            getattr(pod, "metadata", None), "creation_timestamp", None
        )
        if started_at is not None and started_at.tzinfo is None:
            started_at = started_at.replace(tzinfo=timezone.utc)
        if (
            started_at is None
            or (now - started_at).total_seconds() < self.prepull_timeout_seconds
        ):
            return False

        pod_meta = getattr(pod, "metadata", None)
        pod_name = getattr(pod_meta, "name", "")
        owner_ds_name = next(
            (
                getattr(owner, "name", None)
                for owner in (getattr(pod_meta, "owner_references", None) or [])
                if getattr(owner, "kind", None) == "DaemonSet"
            ),
            None,
        )
        owner_ds = prepull_ds_map.get(owner_ds_name or "")
        retried_nodes = (
            self._retried_nodes_on_ds(owner_ds) if owner_ds is not None else set()
        )
        if node not in retried_nodes:
            retried_nodes.add(node)
            if owner_ds_name:
                self._mark_node_retried_on_ds(owner_ds_name, retried_nodes)
            try:
                self.core_api.delete_namespaced_pod(
                    name=pod_name, namespace=self.namespace
                )
            except ApiException as exc:
                if exc.status != 404:
                    logger.warning(
                        "Failed to delete stuck prepull pod %s: %s", pod_name, exc
                    )
            return False

        event_reason = self._read_pod_event_reason(pod_name)
        detail = f"{pull_err}; {event_reason}" if event_reason else pull_err
        self.send_report(
            {
                "kind": "prepull",
                "node": node,
                "request_id": attempt.get("request_id"),
                "phase": "failed",
                "reason": "pull_failed",
                "message": truncate_log_tail(detail),
            }
        )
        return True

    def _reconcile_prepull_attempts(
        self,
        attempts: Sequence[Dict[str, Any]],
        worker_daemonsets: Sequence[Any],
        target_image: str,
    ) -> bool:
        """Ensure prepull DaemonSets exist and report prepulled / pull_failed per node."""
        active = [a for a in attempts if a.get("phase") in ("pending", "prepulling")]
        if not active:
            return False

        prepull_ds_map = self.ensure_prepull_daemonsets(worker_daemonsets, target_image)
        pod_list = self.core_api.list_namespaced_pod(
            namespace=self.namespace,
            label_selector=(
                f"{UPGRADE_PREPULL_LABEL}=true,{UPGRADE_RUN_ID_LABEL}={self.run_id}"
            ),
        )
        pods_by_node: Dict[str, Any] = {}
        for pod in getattr(pod_list, "items", None) or []:
            node = getattr(getattr(pod, "spec", None), "node_name", None)
            if node:
                pods_by_node[node] = pod

        reported = False
        now = self._now_fn()
        for attempt in active:
            node = attempt.get("node") or attempt.get("worker_name")
            pod = pods_by_node.get(node)
            if pod is None or not node:
                continue
            ready, image_id = _pod_is_prepull_ready(pod)
            if ready:
                self.send_report(
                    {
                        "kind": "prepull",
                        "node": node,
                        "request_id": attempt.get("request_id"),
                        "phase": "prepulled",
                        "image_id": image_id,
                    }
                )
                reported = True
                continue

            pull_err = _pod_pull_error_reason(pod)
            if pull_err and self._handle_prepull_pull_error(
                attempt=attempt,
                node=node,
                pod=pod,
                pull_err=pull_err,
                prepull_ds_map=prepull_ds_map,
                now=now,
            ):
                reported = True

        return reported

    def _find_worker_pods_by_node(self) -> Dict[str, Any]:
        pod_list = self.core_api.list_namespaced_pod(namespace=self.namespace)
        by_node: Dict[str, Any] = {}
        for pod in getattr(pod_list, "items", None) or []:
            if not is_worker_pod(pod, self.release_name):
                continue
            node = getattr(getattr(pod, "spec", None), "node_name", None)
            if node:
                by_node[node] = pod
        return by_node

    def _check_applied_revision(self, desired_revision: Optional[str]) -> bool:
        if not desired_revision:
            return False
        try:
            cm = self.core_api.read_namespaced_config_map(
                name=f"{self.release_name}-applied-revision",
                namespace=self.namespace,
            )
            recorded = (getattr(cm, "data", None) or {}).get("appliedRevision")
            return recorded == desired_revision
        except ApiException:
            return False

    def _reconcile_switch_attempts(
        self,
        plan: Dict[str, Any],
        attempts: Sequence[Dict[str, Any]],
        current_digest: str,
        update_strategy: str,
    ) -> bool:
        expected_digest = plan.get("template_digest")
        if expected_digest and current_digest and current_digest != expected_digest:
            self.send_report(
                {
                    "kind": "helm",
                    "phase": "drift",
                    "template_digest": current_digest,
                    "update_strategy": update_strategy,
                    "message": (
                        f"worker DaemonSet template drift detected "
                        f"(expected {expected_digest}, got {current_digest})"
                    ),
                }
            )
            return True

        requested = [a for a in attempts if a.get("phase") == "requested"]
        switching = [a for a in attempts if a.get("phase") == "switching"]
        if not requested and not switching:
            return False

        worker_pods = self._find_worker_pods_by_node()
        target_image = plan.get("target_image") or ""
        reported = False

        for attempt in requested:
            if attempt.get("prepulled") is False:
                continue
            node = attempt.get("node") or attempt.get("worker_name")
            req_id = attempt.get("request_id")
            pod = worker_pods.get(node)
            if pod is None:
                self.send_report(
                    {
                        "kind": "attempt",
                        "node": node,
                        "request_id": req_id,
                        "phase": "failed",
                        "reason": "not_ready",
                        "message": f"worker pod not found on node {node}",
                    }
                )
                reported = True
                continue

            spec_image, _, is_ready = _pod_image_and_ready(pod)
            if target_image and spec_image == target_image and is_ready:
                self.send_report(
                    {
                        "kind": "attempt",
                        "node": node,
                        "request_id": req_id,
                        "phase": "switching",
                        "message": "worker pod already running target image",
                    }
                )
                reported = True
                continue

            pod_meta = getattr(pod, "metadata", None)
            pod_name = getattr(pod_meta, "name", "")
            pod_uid = getattr(pod_meta, "uid", None)
            delete_opts = (
                k8s_client.V1DeleteOptions(
                    preconditions=k8s_client.V1Preconditions(uid=pod_uid)
                )
                if pod_uid
                else None
            )
            try:
                self.core_api.delete_namespaced_pod(
                    name=pod_name,
                    namespace=self.namespace,
                    body=delete_opts,
                )
            except ApiException as exc:
                if exc.status in (404, 409, 412):
                    continue
                raise

            self.send_report(
                {
                    "kind": "attempt",
                    "node": node,
                    "request_id": req_id,
                    "phase": "switching",
                    "message": f"deleted worker pod {pod_name}",
                }
            )
            reported = True

        for attempt in switching:
            node = attempt.get("node") or attempt.get("worker_name")
            req_id = attempt.get("request_id")
            pod = worker_pods.get(node)
            if pod is None:
                continue
            crash_detail = _pod_crashloop_detail(pod)
            if crash_detail:
                pod_name = getattr(getattr(pod, "metadata", None), "name", "")
                log_tail = self._read_pod_log_tail(pod_name)
                msg = (
                    f"{crash_detail}\n{log_tail}".strip() if log_tail else crash_detail
                )
                self.send_report(
                    {
                        "kind": "attempt",
                        "node": node,
                        "request_id": req_id,
                        "phase": "failed",
                        "reason": "crashloop",
                        "message": truncate_log_tail(msg),
                    }
                )
                reported = True

        return reported

    def run_once(self) -> bool:
        """Execute one reconciliation tick. Returns False when the helper should exit."""
        plan = self.fetch_plan()
        plan_run_id = plan.get("run_id")
        phase = plan.get("phase")
        if plan_run_id != self.run_id or phase in ("completed", "cancelled", "failed"):
            self.cleanup_prepull_daemonsets()
            return False

        worker_daemonsets = self.list_worker_daemonsets()
        current_digest = compute_worker_ds_template_digest(worker_daemonsets)
        update_strategy = summarize_update_strategy(worker_daemonsets)
        attempts = plan.get("attempts") or []
        target_image = plan.get("target_image") or ""

        reported = False
        if phase == "prepulling":
            if self._reconcile_prepull_attempts(
                attempts, worker_daemonsets, target_image
            ):
                reported = True
            if self._check_applied_revision(plan.get("desired_revision")):
                self.send_report(
                    {
                        "kind": "helm",
                        "phase": "succeeded",
                        "template_digest": current_digest,
                        "update_strategy": update_strategy,
                    }
                )
                reported = True
        elif phase in ("running", "paused"):
            if self._reconcile_prepull_attempts(
                attempts, worker_daemonsets, target_image
            ):
                reported = True
            if self._reconcile_switch_attempts(
                plan, attempts, current_digest, update_strategy
            ):
                reported = True

        need_baseline = (
            not plan.get("template_digest")
            and bool(current_digest)
            and phase in ("running", "paused")
        ) or plan.get("update_strategy") in (None, "unknown")
        if not reported and (
            need_baseline
            or (time.monotonic() - self._last_report_monotonic)
            >= DEFAULT_HEARTBEAT_INTERVAL_SECONDS
        ):
            self.send_report(
                {
                    "kind": "heartbeat",
                    "phase": "alive",
                    "update_strategy": update_strategy,
                    "template_digest": (
                        current_digest if phase in ("running", "paused") else None
                    ),
                }
            )
        return True

    def run(self) -> None:
        """Startup cleanup followed by periodic polling until run reaches terminal state."""
        try:
            self.cleanup_prepull_daemonsets()
        except Exception as exc:
            logger.warning("Startup prepull DaemonSet cleanup failed: %s", exc)

        try:
            while True:
                try:
                    keep_going = self.run_once()
                    if not keep_going:
                        logger.info(
                            "Upgrade run %s reached terminal state; helper exiting.",
                            self.run_id,
                        )
                        return
                except Exception as exc:
                    logger.warning("Upgrade helper tick failed: %s", exc)
                time.sleep(self.poll_interval)
        finally:
            self.close()
