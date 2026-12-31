"""Docker worker self-upgrade helpers: capability detection, container rebuild, and cleanup."""

from __future__ import annotations

import copy
import json
import logging
import os
from pathlib import Path
import re
import socket
import sys
import time
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Sequence

from gpustack.config.config import Config
from gpustack.schemas.cluster_upgrades import WorkerUpgradeCapability

logger = logging.getLogger(__name__)

# Cross-version contract environment variable names passed from old worker to new container.
# Never rename or remove these keys; old and new worker images coordinate through them.
ENV_UPGRADE_PREDECESSOR_ID = "GPUSTACK_UPGRADE_PREDECESSOR_ID"
ENV_UPGRADE_PREDECESSOR_NAME = "GPUSTACK_UPGRADE_PREDECESSOR_NAME"
ENV_UPGRADE_REQUEST_ID = "GPUSTACK_UPGRADE_REQUEST_ID"
UPGRADE_CONTRACT_ENV_NAMES = (
    ENV_UPGRADE_PREDECESSOR_ID,
    ENV_UPGRADE_PREDECESSOR_NAME,
    ENV_UPGRADE_REQUEST_ID,
)

MIRRORED_NAME_ENV = "GPUSTACK_RUNTIME_DEPLOY_MIRRORED_NAME"
DEFAULT_DOCKER_SOCKET = "/var/run/docker.sock"

PREPULL_TIMEOUT_SECONDS = 1800
NEW_CONTAINER_OBSERVE_SECONDS = 10
NEW_CONTAINER_OBSERVE_POLL_SECONDS = 1.0
TAKEOVER_WAIT_SECONDS = 300
TAKEOVER_POLL_SECONDS = 2.0
PREDECESSOR_STOP_TIMEOUT_SECONDS = 60
PREDECESSOR_WAIT_EXIT_SECONDS = 90
ROLLBACK_WINDOW_SECONDS = 600
MAX_RESTARTS_BEFORE_ROLLBACK = 3
PREV_RETENTION_SECONDS = 7 * 86400
MAX_LOG_TAIL_BYTES = 8 * 1024

TAKEOVER_MARKER_FILENAME = "upgrade_takeover.json"
ROLLBACK_MARKER_FILENAME = "upgrade_rollback.json"

_HEX64_RE = re.compile(r"([0-9a-fA-F]{64})")
_CGROUP_CONTAINER_PATTERNS = (
    re.compile(r"docker-([0-9a-fA-F]{64})\.scope"),
    re.compile(r"/docker/([0-9a-fA-F]{64})"),
    re.compile(r"/containers/([0-9a-fA-F]{64})"),
    re.compile(r"cri-containerd-([0-9a-fA-F]{64})\.scope"),
)
_MOUNTINFO_CONTAINER_RE = re.compile(r"/docker/containers/([0-9a-fA-F]{64})/")
_PREV_CONTAINER_RE = re.compile(r"^(.+)-prev-(\d+)$")


def truncate_log_tail(text: Optional[str], limit: int = MAX_LOG_TAIL_BYTES) -> str:
    """Keep the trailing ``limit`` bytes of a UTF-8 log/message string."""
    if not text:
        return ""
    encoded = text.encode("utf-8", errors="replace")
    if len(encoded) <= limit:
        return text
    return encoded[-limit:].decode("utf-8", errors="ignore")


def create_docker_client():
    """Return a connected ``docker.DockerClient`` using the default environment."""
    import docker

    return docker.from_env()


def parse_container_id_from_cgroup_text(text: str) -> Optional[str]:
    """Extract a 64-hex Docker container ID from ``/proc/self/cgroup`` content."""
    if not text:
        return None
    for line in text.splitlines():
        for pattern in _CGROUP_CONTAINER_PATTERNS:
            match = pattern.search(line)
            if match:
                return match.group(1).lower()
    return None


def parse_container_id_from_mountinfo_text(text: str) -> Optional[str]:
    """Extract a 64-hex Docker container ID from ``/proc/self/mountinfo`` content."""
    if not text:
        return None
    for line in text.splitlines():
        match = _MOUNTINFO_CONTAINER_RE.search(line)
        if match:
            return match.group(1).lower()
    return None


def read_self_container_id_from_proc(
    cgroup_path: str = "/proc/self/cgroup",
    mountinfo_path: str = "/proc/self/mountinfo",
) -> Optional[str]:
    """Read the current container ID from Linux procfs files when available."""
    try:
        if os.path.exists(cgroup_path):
            with open(cgroup_path, "r", encoding="utf-8", errors="ignore") as f:
                cid = parse_container_id_from_cgroup_text(f.read())
                if cid:
                    return cid
    except OSError:
        pass
    try:
        if os.path.exists(mountinfo_path):
            with open(mountinfo_path, "r", encoding="utf-8", errors="ignore") as f:
                cid = parse_container_id_from_mountinfo_text(f.read())
                if cid:
                    return cid
    except OSError:
        pass
    return None


def is_running_in_docker(
    *,
    dockerenv_path: str = "/.dockerenv",
    cgroup_path: str = "/proc/self/cgroup",
    mountinfo_path: str = "/proc/self/mountinfo",
    env: Optional[Dict[str, str]] = None,
) -> bool:
    """Return True if the current process appears to be running in a Docker container."""
    env_map = os.environ if env is None else env
    if env_map.get(MIRRORED_NAME_ENV):
        return True
    if os.path.exists(dockerenv_path):
        return True
    return (
        read_self_container_id_from_proc(
            cgroup_path=cgroup_path, mountinfo_path=mountinfo_path
        )
        is not None
    )


def has_docker_socket(
    *,
    socket_path: str = DEFAULT_DOCKER_SOCKET,
    env: Optional[Dict[str, str]] = None,
) -> bool:
    """Return True when the Docker daemon socket or DOCKER_HOST is configured."""
    env_map = os.environ if env is None else env
    if env_map.get("DOCKER_HOST"):
        return True
    return os.path.exists(socket_path)


def _env_list_to_dict(env_list: Optional[Sequence[str]]) -> Dict[str, str]:
    result: Dict[str, str] = {}
    for item in env_list or []:
        if "=" in item:
            k, v = item.split("=", 1)
            result[k] = v
    return result


def _extract_cli_option(args: Sequence[str], flag: str) -> Optional[str]:
    prefix = f"{flag}="
    for idx, token in enumerate(args):
        if token == flag and idx + 1 < len(args):
            return args[idx + 1]
        if token.startswith(prefix):
            return token[len(prefix) :]
    return None


def _normalize_gpustack_args(args: Optional[Sequence[str]]) -> List[str]:
    """Strip leading executable and ``start`` subcommand so container Cmd matches sys.argv."""
    if not args:
        return []
    tokens = list(args)
    if tokens and os.path.basename(tokens[0]).startswith("gpustack"):
        tokens = tokens[1:]
    if tokens and tokens[0] == "start":
        tokens = tokens[1:]
    return tokens


def _matches_self_identity(
    inspect_data: Dict[str, Any],
    cfg: Optional[Config],
    process_argv: Optional[Sequence[str]],
) -> bool:
    """Verify the inspected container's Env and Cmd match this worker process."""
    config_section = inspect_data.get("Config") or {}
    env_map = _env_list_to_dict(config_section.get("Env"))
    cmd_args = list(config_section.get("Cmd") or [])

    if cfg is not None:
        expected_server_url = (cfg.server_url or "").strip().rstrip("/")
        if expected_server_url:
            container_url = (
                (
                    env_map.get("GPUSTACK_SERVER_URL")
                    or _extract_cli_option(cmd_args, "--server-url")
                    or ""
                )
                .strip()
                .rstrip("/")
            )
            if container_url != expected_server_url:
                return False

        expected_token = (cfg.token or "").strip()
        if expected_token:
            container_token = (
                env_map.get("GPUSTACK_TOKEN")
                or _extract_cli_option(cmd_args, "--token")
                or ""
            ).strip()
            if container_token != expected_token:
                return False

    if process_argv is not None:
        if _normalize_gpustack_args(cmd_args) != _normalize_gpustack_args(process_argv):
            return False

    return True


def evaluate_container_upgrade_gates(
    inspect_data: Dict[str, Any],
    worker_port: int = 10150,
) -> Optional[str]:
    """Check Docker container inspect metadata against the self-upgrade safety gates.

    Returns a ``manual_*`` capability string if any gate blocks self-upgrade,
    or ``None`` when all gates pass.
    """
    config_section = inspect_data.get("Config") or {}
    labels = config_section.get("Labels") or {}
    for key in labels:
        if key.startswith("com.docker.compose."):
            return WorkerUpgradeCapability.MANUAL_COMPOSE.value
        if key.startswith("com.docker.swarm."):
            return WorkerUpgradeCapability.MANUAL_SWARM.value

    host_config = inspect_data.get("HostConfig") or {}
    if host_config.get("AutoRemove"):
        return WorkerUpgradeCapability.MANUAL_AUTO_REMOVE.value

    network_mode = (host_config.get("NetworkMode") or "").strip().lower()
    port_bindings = host_config.get("PortBindings") or {}
    if network_mode != "host":
        candidate_ports = {f"{worker_port}/tcp", "10150/tcp"}
        for port_key in candidate_ports:
            bindings = port_bindings.get(port_key)
            if bindings:
                return WorkerUpgradeCapability.MANUAL_BRIDGE_PUBLISHED_PORT.value

    networks = _extract_networks_map(inspect_data)
    if len(networks) > 1:
        return WorkerUpgradeCapability.MANUAL_STATIC_IP.value
    for net_cfg in networks.values():
        if not isinstance(net_cfg, dict):
            continue
        ipam = net_cfg.get("IPAMConfig") or {}
        if isinstance(ipam, dict) and (
            ipam.get("IPv4Address") or ipam.get("IPv6Address")
        ):
            return WorkerUpgradeCapability.MANUAL_STATIC_IP.value

    return None


def _extract_networks_map(inspect_data: Dict[str, Any]) -> Dict[str, Any]:
    networking_cfg = inspect_data.get("NetworkingConfig") or {}
    endpoints = networking_cfg.get("EndpointsConfig")
    if isinstance(endpoints, dict) and endpoints:
        return endpoints
    net_settings = inspect_data.get("NetworkSettings") or {}
    networks = net_settings.get("Networks")
    if isinstance(networks, dict):
        return networks
    return {}


def _is_not_found_error(exc: Exception) -> bool:
    cls_name = type(exc).__name__
    if cls_name == "NotFound":
        return True
    status = getattr(exc, "status_code", None)
    if status == 404:
        return True
    resp = getattr(exc, "response", None)
    return getattr(resp, "status_code", None) == 404


class DockerSelfProbe:
    """Probes and caches the worker's own Docker container ID and upgrade capability."""

    def __init__(
        self,
        cfg: Optional[Config] = None,
        *,
        docker_client_factory: Callable[[], Any] = create_docker_client,
        env: Optional[Dict[str, str]] = None,
        argv: Optional[Sequence[str]] = None,
        dockerenv_path: str = "/.dockerenv",
        cgroup_path: str = "/proc/self/cgroup",
        mountinfo_path: str = "/proc/self/mountinfo",
        socket_path: str = DEFAULT_DOCKER_SOCKET,
    ):
        self._cfg = cfg
        self._docker_client_factory = docker_client_factory
        self._env = env
        self._argv = argv
        self._dockerenv_path = dockerenv_path
        self._cgroup_path = cgroup_path
        self._mountinfo_path = mountinfo_path
        self._socket_path = socket_path
        self._container_id: Optional[str] = None
        self._container_name: Optional[str] = None
        self._last_capability: Optional[str] = None

    @property
    def container_id(self) -> Optional[str]:
        return self._container_id

    @property
    def container_name(self) -> Optional[str]:
        return self._container_name

    @property
    def last_capability(self) -> Optional[str]:
        return self._last_capability

    def _current_env(self) -> Dict[str, str]:
        return os.environ if self._env is None else self._env

    def _current_argv(self) -> Sequence[str]:
        return sys.argv if self._argv is None else self._argv

    def _worker_port(self) -> int:
        if self._cfg is not None and getattr(self._cfg, "worker_port", None):
            return int(self._cfg.worker_port)
        return 10150

    def detect(self) -> str:
        """Detect self-upgrade capability; caches container ID on success and never raises."""
        try:
            capability = self._detect_impl(use_cached_id=False)
        except Exception as exc:
            logger.warning("Failed to detect worker upgrade capability: %s", exc)
            capability = WorkerUpgradeCapability.MANUAL_INSPECT_FAILED.value
        self._last_capability = capability
        return capability

    def refresh(self) -> str:
        """Refresh capability by cached container ID (or re-probe if not yet cached)."""
        try:
            capability = self._detect_impl(use_cached_id=True)
        except Exception as exc:
            logger.warning("Failed to refresh worker upgrade capability: %s", exc)
            capability = WorkerUpgradeCapability.MANUAL_INSPECT_FAILED.value
        self._last_capability = capability
        return capability

    def _detect_impl(self, *, use_cached_id: bool) -> str:
        env_map = self._current_env()
        if not is_running_in_docker(
            dockerenv_path=self._dockerenv_path,
            cgroup_path=self._cgroup_path,
            mountinfo_path=self._mountinfo_path,
            env=env_map,
        ):
            return WorkerUpgradeCapability.MANUAL_NOT_IN_DOCKER.value

        if not has_docker_socket(socket_path=self._socket_path, env=env_map):
            return WorkerUpgradeCapability.MANUAL_NO_DOCKER_SOCKET.value

        lookup_ref = self._resolve_lookup_ref(env_map, use_cached_id=use_cached_id)
        if not lookup_ref:
            return WorkerUpgradeCapability.MANUAL_CONTAINER_NOT_FOUND.value

        client = self._docker_client_factory()
        try:
            inspect_data = client.api.inspect_container(lookup_ref)
        except Exception as exc:
            if _is_not_found_error(exc):
                return WorkerUpgradeCapability.MANUAL_CONTAINER_NOT_FOUND.value
            return WorkerUpgradeCapability.MANUAL_INSPECT_FAILED.value
        finally:
            close_fn = getattr(client, "close", None)
            if callable(close_fn):
                try:
                    close_fn()
                except Exception:
                    pass

        if not isinstance(inspect_data, dict) or not inspect_data.get("Id"):
            return WorkerUpgradeCapability.MANUAL_INSPECT_FAILED.value

        if not _matches_self_identity(inspect_data, self._cfg, self._current_argv()):
            return WorkerUpgradeCapability.MANUAL_CONTAINER_NOT_FOUND.value

        self._container_id = str(inspect_data["Id"])
        raw_name = inspect_data.get("Name") or ""
        self._container_name = raw_name.lstrip("/") or self._container_name

        gate_failure = evaluate_container_upgrade_gates(
            inspect_data, worker_port=self._worker_port()
        )
        if gate_failure is not None:
            return gate_failure

        return WorkerUpgradeCapability.SELF.value

    def _resolve_lookup_ref(
        self, env_map: Dict[str, str], *, use_cached_id: bool
    ) -> Optional[str]:
        if use_cached_id and self._container_id:
            return self._container_id
        mirrored = (env_map.get(MIRRORED_NAME_ENV) or "").strip()
        if mirrored:
            return mirrored
        return read_self_container_id_from_proc(
            cgroup_path=self._cgroup_path,
            mountinfo_path=self._mountinfo_path,
        )


def _bind_destination(bind_spec: str) -> Optional[str]:
    """Extract the container mount target from a Docker ``HostConfig.Binds`` string."""
    if not bind_spec:
        return None
    parts = bind_spec.split(":")
    if len(parts) < 2:
        return None
    # Handle Windows-style drive prefix only if present (e.g. C:\foo:/bar:ro).
    if len(parts[0]) == 1 and parts[0].isalpha() and len(parts) >= 3:
        return parts[2]
    return parts[1]


def _translate_inspect_mount(m: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    dest = m.get("Destination")
    if not dest:
        return None
    m_type = m.get("Type")
    read_only = not bool(m.get("RW", True))
    if m_type == "volume":
        vol_name = m.get("Name")
        if not vol_name:
            return None
        return {
            "Type": "volume",
            "Source": vol_name,
            "Target": dest,
            "ReadOnly": read_only,
        }
    if m_type == "bind":
        source = m.get("Source")
        if not source:
            return None
        entry: Dict[str, Any] = {
            "Type": "bind",
            "Source": source,
            "Target": dest,
            "ReadOnly": read_only,
        }
        propagation = m.get("Propagation")
        if propagation:
            entry["BindOptions"] = {"Propagation": propagation}
        return entry
    if m_type == "tmpfs":
        return {"Type": "tmpfs", "Target": dest}
    return None


def _merge_mounts_into_host_config(
    host_config: Dict[str, Any],
    inspect_mounts: Optional[Sequence[Dict[str, Any]]],
) -> None:
    """Ensure every inspected mount (including anonymous volumes by name) is preserved."""
    if not inspect_mounts:
        return

    covered_targets = set()
    for bind in host_config.get("Binds") or []:
        dest = _bind_destination(bind)
        if dest:
            covered_targets.add(dest.rstrip("/") or "/")

    existing_mounts = list(host_config.get("Mounts") or [])
    for m in existing_mounts:
        target = m.get("Target")
        if target:
            covered_targets.add(str(target).rstrip("/") or "/")

    added_mounts: List[Dict[str, Any]] = []
    for m in inspect_mounts:
        dest = m.get("Destination")
        if not dest:
            continue
        norm_dest = str(dest).rstrip("/") or "/"
        if norm_dest in covered_targets:
            continue
        entry = _translate_inspect_mount(m)
        if entry is not None:
            added_mounts.append(entry)
            covered_targets.add(norm_dest)

    if added_mounts:
        host_config["Mounts"] = existing_mounts + added_mounts


def _subtract_config_defaults(
    old_cfg: Dict[str, Any],
    old_img_cfg: Dict[str, Any],
    *,
    old_id: str,
    old_name: str,
    target_image: str,
    request_id: str,
) -> Dict[str, Any]:
    old_img_env_set = set(old_img_cfg.get("Env") or [])
    new_env: List[str] = []
    for entry in old_cfg.get("Env") or []:
        key = entry.split("=", 1)[0] if "=" in entry else entry
        if key in UPGRADE_CONTRACT_ENV_NAMES or entry in old_img_env_set:
            continue
        new_env.append(entry)
    new_env.extend(
        [
            f"{ENV_UPGRADE_PREDECESSOR_ID}={old_id}",
            f"{ENV_UPGRADE_PREDECESSOR_NAME}={old_name}",
            f"{ENV_UPGRADE_REQUEST_ID}={request_id}",
        ]
    )

    config_payload: Dict[str, Any] = {
        "Image": target_image,
        "Env": new_env,
    }

    for key in (
        "Entrypoint",
        "Cmd",
        "User",
        "WorkingDir",
        "StopSignal",
        "StopTimeout",
        "Healthcheck",
        "ExposedPorts",
    ):
        val = old_cfg.get(key)
        if val is not None and val != old_img_cfg.get(key):
            config_payload[key] = copy.deepcopy(val)

    old_labels = old_cfg.get("Labels") or {}
    old_img_labels = old_img_cfg.get("Labels") or {}
    if old_labels != old_img_labels:
        user_labels = {
            k: v for k, v in old_labels.items() if old_img_labels.get(k) != v
        }
        if user_labels:
            config_payload["Labels"] = user_labels

    for bool_key in ("Tty", "OpenStdin", "StdinOnce"):
        if old_cfg.get(bool_key):
            config_payload[bool_key] = True

    return config_payload


def _apply_network_config_to_payload(
    config_payload: Dict[str, Any],
    old_inspect: Dict[str, Any],
    host_config: Dict[str, Any],
    old_id: str,
) -> None:
    old_cfg = old_inspect.get("Config") or {}
    network_mode = (host_config.get("NetworkMode") or "").strip().lower()
    if network_mode != "host":
        hostname = old_cfg.get("Hostname")
        if hostname and (not old_id or hostname != old_id[:12]):
            config_payload["Hostname"] = hostname
        if old_cfg.get("Domainname"):
            config_payload["Domainname"] = old_cfg["Domainname"]

    if network_mode in ("", "default", "bridge", "host", "none") or (
        network_mode.startswith("container:")
    ):
        return
    networks = _extract_networks_map(old_inspect)
    net_entry = networks.get(host_config.get("NetworkMode"))
    if isinstance(net_entry, dict):
        endpoint_cfg: Dict[str, Any] = {}
        if net_entry.get("Aliases"):
            endpoint_cfg["Aliases"] = list(net_entry["Aliases"])
        config_payload["NetworkingConfig"] = {
            "EndpointsConfig": {host_config["NetworkMode"]: endpoint_cfg}
        }


def build_upgraded_container_create_kwargs(
    old_inspect: Dict[str, Any],
    old_image_inspect: Optional[Dict[str, Any]],
    *,
    target_image: str,
    new_name: str,
    request_id: str,
    restart_policy: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Build ``docker.APIClient.create_container_from_config`` arguments for the upgraded container.

    Shared by both in-worker ``switch`` and one-shot ``gpustack upgrade --worker``.
    Subtracts old image defaults from ``Config`` (``Env``, ``Entrypoint``, ``Cmd``,
    ``Labels``), injects the three cross-version upgrade environment variables,
    keeps ``HostConfig`` with the saved ``RestartPolicy``, and preserves all
    ``Mounts`` including anonymous volumes by volume name.
    """
    old_id = str(old_inspect.get("Id") or "")
    old_name = str(old_inspect.get("Name") or "").lstrip("/")
    old_cfg = old_inspect.get("Config") or {}
    old_img_cfg = (old_image_inspect or {}).get("Config") or {}

    config_payload = _subtract_config_defaults(
        old_cfg,
        old_img_cfg,
        old_id=old_id,
        old_name=old_name,
        target_image=target_image,
        request_id=request_id,
    )

    host_config = copy.deepcopy(old_inspect.get("HostConfig") or {})
    if restart_policy is not None:
        host_config["RestartPolicy"] = copy.deepcopy(restart_policy)
    _merge_mounts_into_host_config(host_config, old_inspect.get("Mounts"))
    config_payload["HostConfig"] = host_config

    _apply_network_config_to_payload(config_payload, old_inspect, host_config, old_id)

    return {
        "config": config_payload,
        "name": new_name,
    }


def _container_created_timestamp(
    container_summary: Dict[str, Any], name: str
) -> Optional[float]:
    created = container_summary.get("Created")
    if isinstance(created, (int, float)):
        return float(created)
    if isinstance(created, str) and created:
        try:
            return datetime.fromisoformat(created.replace("Z", "+00:00")).timestamp()
        except ValueError:
            pass
    match = _PREV_CONTAINER_RE.match(name)
    if match:
        try:
            return float(int(match.group(2)))
        except ValueError:
            return None
    return None


def cleanup_expired_prev_containers(
    docker_client: Any,
    *,
    self_container_name: Optional[str],
    predecessor_id: Optional[str] = None,
    retention_seconds: float = PREV_RETENTION_SECONDS,
    now: Optional[float] = None,
) -> List[str]:
    """Remove stopped ``<self_name>-prev-<ts>`` containers older than 7 days.

    Only deletes containers matching the worker's own name prefix (or explicitly
    recorded predecessor ID) and the ``-prev-<ts>`` naming contract so unrelated
    containers on the host are never touched.
    """
    if not self_container_name and not predecessor_id:
        return []
    now_ts = time.time() if now is None else now
    removed: List[str] = []
    expected_prefix = (
        f"{self_container_name.lstrip('/')}-prev-" if self_container_name else None
    )

    containers = docker_client.api.containers(all=True)
    for item in containers or []:
        state = str(item.get("State") or "").lower()
        if state == "running":
            continue
        names = [str(n).lstrip("/") for n in (item.get("Names") or [])]
        cid = str(item.get("Id") or "")
        matched_name = None
        for name in names:
            match = _PREV_CONTAINER_RE.match(name)
            if not match:
                continue
            if expected_prefix and name.startswith(expected_prefix):
                matched_name = name
                break
            if predecessor_id and cid == predecessor_id:
                matched_name = name
                break
        if matched_name is None:
            continue

        created_ts = _container_created_timestamp(item, matched_name)
        if created_ts is None:
            continue
        if (now_ts - created_ts) < retention_seconds:
            continue

        try:
            docker_client.api.remove_container(cid, force=False)
            removed.append(matched_name)
            logger.info(
                "Removed expired upgrade prev container %s (%s)", matched_name, cid[:12]
            )
        except Exception as exc:
            logger.warning(
                "Failed to remove expired prev container %s: %s", matched_name, exc
            )

    return removed


def _find_container_by_predecessor_env(
    docker_client: Any, predecessor_id: str
) -> Optional[str]:
    try:
        items = docker_client.api.containers(all=True) or []
    except Exception:
        return None
    for item in items:
        cid = str(item.get("Id") or "")
        if not cid or cid == predecessor_id:
            continue
        try:
            info = docker_client.api.inspect_container(cid)
        except Exception:
            continue
        env_map = _env_list_to_dict((info.get("Config") or {}).get("Env"))
        if env_map.get(ENV_UPGRADE_PREDECESSOR_ID) == predecessor_id:
            return cid
    return None


def _find_container_by_name_prefix(
    docker_client: Any, prefix: str, predecessor_id: Optional[str]
) -> Optional[str]:
    try:
        items = docker_client.api.containers(all=True) or []
    except Exception:
        return None
    for item in items:
        cid = str(item.get("Id") or "")
        if not cid or cid == predecessor_id:
            continue
        names = [str(n).lstrip("/") for n in (item.get("Names") or [])]
        if any(n.startswith(prefix) for n in names):
            return cid
    return None


def find_self_container_id_for_upgrade(
    docker_client: Any,
    *,
    predecessor_id: Optional[str] = None,
    predecessor_name: Optional[str] = None,
    cgroup_path: str = "/proc/self/cgroup",
    mountinfo_path: str = "/proc/self/mountinfo",
) -> Optional[str]:
    """Locate this container's own ID during prerun/upgrade without relying on mirrored name."""
    proc_id = read_self_container_id_from_proc(
        cgroup_path=cgroup_path, mountinfo_path=mountinfo_path
    )
    if proc_id and proc_id != predecessor_id:
        return proc_id

    hostname = socket.gethostname()
    if hostname and len(hostname) >= 12:
        try:
            info = docker_client.api.inspect_container(hostname)
            cid = str(info.get("Id") or "")
            if cid and cid != predecessor_id:
                return cid
        except Exception:
            pass

    if predecessor_id:
        found = _find_container_by_predecessor_env(docker_client, predecessor_id)
        if found:
            return found

    if predecessor_name:
        return _find_container_by_name_prefix(
            docker_client, f"{predecessor_name}-new-", predecessor_id
        )

    return None


def read_container_log_tail(
    docker_client: Any,
    container_id: str,
    *,
    tail: int = 100,
    limit: int = MAX_LOG_TAIL_BYTES,
) -> str:
    """Fetch and truncate the last ``tail`` lines of a container's logs."""
    try:
        raw = docker_client.api.logs(container_id, stdout=True, stderr=True, tail=tail)
        if isinstance(raw, bytes):
            text = raw.decode("utf-8", errors="replace")
        else:
            text = str(raw or "")
        return truncate_log_tail(text.strip(), limit=limit)
    except Exception:
        return ""


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def takeover_marker_path(data_dir: str) -> Path:
    return Path(data_dir) / TAKEOVER_MARKER_FILENAME


def rollback_marker_path(data_dir: str) -> Path:
    return Path(data_dir) / ROLLBACK_MARKER_FILENAME


def read_json_marker(path: Path) -> Optional[Dict[str, Any]]:
    """Read a JSON upgrade marker file, returning None if absent or unreadable."""
    try:
        if not path.exists():
            return None
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else None
    except Exception as exc:
        logger.warning("Failed to read upgrade marker %s: %s", path, exc)
        return None


def write_json_marker(path: Path, payload: Dict[str, Any]) -> None:
    """Atomically persist a JSON upgrade marker file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    os.replace(tmp_path, path)


def remove_json_marker(path: Path) -> None:
    """Remove a JSON upgrade marker file if present."""
    try:
        if path.exists():
            path.unlink()
    except OSError as exc:
        logger.warning("Failed to remove upgrade marker %s: %s", path, exc)
