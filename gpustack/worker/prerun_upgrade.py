"""Prerun container takeover, worker_token file locking, and automatic rollback."""

from __future__ import annotations

import copy
import logging
import os
from pathlib import Path
import re
import socket
import sys
import time
from typing import Any, Callable, Dict, Optional, Sequence

from gpustack.config.config import Config
from gpustack.config.registration import worker_token_filename
from gpustack.worker.docker_upgrade import (
    ENV_UPGRADE_PREDECESSOR_ID,
    ENV_UPGRADE_PREDECESSOR_NAME,
    ENV_UPGRADE_REQUEST_ID,
    MAX_RESTARTS_BEFORE_ROLLBACK,
    PREDECESSOR_STOP_TIMEOUT_SECONDS,
    PREDECESSOR_WAIT_EXIT_SECONDS,
    ROLLBACK_WINDOW_SECONDS,
    _is_not_found_error,
    create_docker_client,
    find_self_container_id_for_upgrade,
    read_json_marker,
    remove_json_marker,
    rollback_marker_path,
    takeover_marker_path,
    write_json_marker,
)

try:
    import fcntl
except ImportError:  # pragma: no cover - Windows
    fcntl = None  # type: ignore[assignment]

logger = logging.getLogger(__name__)

_PREV_NAME_RE = re.compile(r"^.+-prev-\d+$")


class WorkerTokenLockError(RuntimeError):
    """Raised when another live worker process already holds ``worker_token``."""


class UpgradePortInUseError(RuntimeError):
    """Raised when a required worker port is occupied after stopping predecessor."""


class UpgradeRollbackError(RuntimeError):
    """Raised after rolling back to the predecessor container."""


def acquire_worker_token_lock(data_dir: str) -> Optional[int]:
    """Acquire a non-blocking exclusive flock on ``<data_dir>/worker_token``.

    Returns the open file descriptor (which the caller must keep open for the
    duration of ownership), or ``None`` on platforms without ``fcntl``.
    Raises ``WorkerTokenLockError`` if another live process already holds the lock.
    """
    if fcntl is None:
        return None
    os.makedirs(data_dir, exist_ok=True)
    token_path = Path(data_dir) / worker_token_filename
    fd = os.open(str(token_path), os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as exc:
        os.close(fd)
        raise WorkerTokenLockError(
            f"Cannot acquire exclusive lock on {token_path}: another worker "
            f"process is already using data_dir '{data_dir}' ({exc})"
        ) from exc
    return fd


def release_worker_token_lock(fd: Optional[int]) -> None:
    """Release and close a previously acquired ``worker_token`` lock descriptor."""
    if fd is None:
        return
    try:
        if fcntl is not None:
            fcntl.flock(fd, fcntl.LOCK_UN)
    except OSError:
        pass
    try:
        os.close(fd)
    except OSError:
        pass


def probe_ports_bindable(ports: Sequence[int]) -> Optional[int]:
    """Bind-probe each port on ``0.0.0.0`` and release immediately.

    Returns the first occupied port, or ``None`` if every port is free.
    """
    for port in ports:
        if not port or port <= 0:
            continue
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind(("0.0.0.0", int(port)))
        except OSError:
            return int(port)
        finally:
            try:
                sock.close()
            except OSError:
                pass
    return None


def _close_client(client: Any) -> None:
    close_fn = getattr(client, "close", None)
    if callable(close_fn):
        try:
            close_fn()
        except Exception:
            pass


def _is_container_running(client: Any, container_id: str) -> Optional[bool]:
    """Return True if running, False if stopped, None if 404 NotFound."""
    try:
        info = client.api.inspect_container(container_id)
    except Exception as exc:
        if _is_not_found_error(exc):
            return None
        raise
    return bool((info.get("State") or {}).get("Running"))


def stop_and_wait_predecessor(
    client: Any,
    predecessor_id: str,
    *,
    stop_timeout: int = PREDECESSOR_STOP_TIMEOUT_SECONDS,
    wait_exit_timeout: float = PREDECESSOR_WAIT_EXIT_SECONDS,
    poll_interval: float = 1.0,
    monotonic_fn: Callable[[], float] = time.monotonic,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> bool:
    """Stop ``predecessor_id`` (60 s grace), wait up to 90 s, and kill on timeout.

    Returns True if the predecessor container exists (and is now stopped), or
    False if the predecessor returned 404 NotFound.
    """
    running = _is_container_running(client, predecessor_id)
    if running is None:
        logger.info(
            "Predecessor container %s not found (404); proceeding with takeover",
            predecessor_id,
        )
        return False
    if not running:
        return True

    deadline = monotonic_fn() + wait_exit_timeout
    try:
        client.api.stop(predecessor_id, timeout=stop_timeout)
    except Exception as exc:
        if _is_not_found_error(exc):
            return False
        logger.warning("docker stop on predecessor %s raised: %s", predecessor_id, exc)

    while True:
        running = _is_container_running(client, predecessor_id)
        if running is None:
            return False
        if not running:
            return True
        remaining = deadline - monotonic_fn()
        if remaining <= 0:
            break
        sleep_fn(min(poll_interval, remaining))

    logger.warning(
        "Predecessor %s did not exit within %ss; sending SIGKILL",
        predecessor_id,
        wait_exit_timeout,
    )
    try:
        client.api.kill(predecessor_id)
    except Exception as exc:
        if _is_not_found_error(exc):
            return False
        logger.error("Failed to kill predecessor %s: %s", predecessor_id, exc)
    return True


def _restore_and_start_predecessor(
    client: Any,
    predecessor_id: str,
    prev_restart_policy: Optional[Dict[str, Any]],
) -> None:
    if prev_restart_policy is not None:
        try:
            client.api.update_container(
                predecessor_id, restart_policy=prev_restart_policy
            )
        except Exception as exc:
            logger.error(
                "Failed to restore restart policy on predecessor %s: %s",
                predecessor_id,
                exc,
            )
    client.api.start(predecessor_id)


def perform_rollback_to_predecessor(
    cfg: Config,
    marker: Dict[str, Any],
    *,
    reason: str = "rolled_back",
    message: str = "",
    docker_client_factory: Callable[[], Any] = create_docker_client,
    wall_time_fn: Callable[[], float] = time.time,
    stop_self: bool = True,
) -> None:
    """Roll back a failing new worker container to its saved predecessor container.

    Renames self to ``<name>-failed-<ts>``, disables self restart policy, renames
    prev back to ``<name>``, restores prev's restart policy, writes the rollback
    marker so prev reports ``failed(<reason>)`` on its next sync, starts prev,
    and stops self.
    """
    predecessor_id = str(marker.get("predecessor_id") or "")
    predecessor_name = str(marker.get("predecessor_name") or "").lstrip("/")
    prev_name = str(marker.get("prev_name") or "")
    request_id = str(marker.get("request_id") or "")
    prev_restart_policy = marker.get("prev_restart_policy")

    remove_json_marker(takeover_marker_path(cfg.data_dir))
    write_json_marker(
        rollback_marker_path(cfg.data_dir),
        {
            "request_id": request_id,
            "predecessor_id": predecessor_id,
            "predecessor_name": predecessor_name,
            "prev_name": prev_name,
            "reason": reason,
            "message": message,
            "rolled_back_at": wall_time_fn(),
        },
    )

    client = docker_client_factory()
    try:
        self_id = marker.get("self_id") or find_self_container_id_for_upgrade(
            client,
            predecessor_id=predecessor_id,
            predecessor_name=predecessor_name,
        )
        if self_id:
            try:
                client.api.update_container(self_id, restart_policy={"Name": "no"})
            except Exception as exc:
                logger.warning("Failed to disable restart policy on self: %s", exc)
            if predecessor_name:
                failed_name = f"{predecessor_name}-failed-{int(wall_time_fn())}"
                try:
                    client.api.rename(self_id, failed_name)
                except Exception as exc:
                    logger.warning(
                        "Failed to rename failing container %s to %s: %s",
                        self_id,
                        failed_name,
                        exc,
                    )

        if predecessor_id:
            if predecessor_name:
                try:
                    client.api.rename(predecessor_id, predecessor_name)
                except Exception as exc:
                    logger.warning(
                        "Failed to rename predecessor %s back to %s: %s",
                        predecessor_id,
                        predecessor_name,
                        exc,
                    )
            _restore_and_start_predecessor(client, predecessor_id, prev_restart_policy)

        if stop_self and self_id:
            try:
                client.api.stop(self_id, timeout=10)
            except Exception as exc:
                logger.warning("Failed to stop rolled-back self container: %s", exc)
    finally:
        _close_client(client)


def _worker_ports_to_probe(cfg: Config) -> list[int]:
    ports = [int(cfg.worker_port)]
    if not cfg.disable_worker_metrics and cfg.worker_metrics_port:
        ports.append(int(cfg.worker_metrics_port))
    return ports


def _handle_existing_takeover_in_prerun(
    cfg: Config,
    marker: Dict[str, Any],
    *,
    docker_client_factory: Callable[[], Any],
    wall_time_fn: Callable[[], float],
) -> Dict[str, Any]:
    now_ts = wall_time_fn()
    started_at = float(marker.get("started_at") or 0)
    within_window = started_at > 0 and (now_ts - started_at) <= ROLLBACK_WINDOW_SECONDS

    if within_window and marker.get("booted"):
        restart_count = int(marker.get("restart_count") or 0) + 1
        marker["restart_count"] = restart_count
        write_json_marker(takeover_marker_path(cfg.data_dir), marker)
        if restart_count >= MAX_RESTARTS_BEFORE_ROLLBACK:
            msg = (
                f"new worker container restarted {restart_count} times within "
                f"{int(ROLLBACK_WINDOW_SECONDS / 60)} minutes"
            )
            logger.error(
                "Crash-loop threshold reached in prerun (%s); rolling back", msg
            )
            perform_rollback_to_predecessor(
                cfg,
                marker,
                reason="rolled_back",
                message=msg,
                docker_client_factory=docker_client_factory,
                wall_time_fn=wall_time_fn,
            )
            raise UpgradeRollbackError(msg)

    lock_fd = acquire_worker_token_lock(cfg.data_dir)
    release_worker_token_lock(lock_fd)
    return marker


def _resolve_and_rename_containers(
    client: Any,
    *,
    predecessor_id: str,
    predecessor_name: str,
    predecessor_exists: bool,
    self_id: Optional[str],
    self_name: str,
    wall_time_fn: Callable[[], float],
) -> str:
    prev_name = f"{predecessor_name}-prev-{int(wall_time_fn())}"
    if predecessor_exists:
        try:
            pred_info = client.api.inspect_container(predecessor_id)
            current_pred_name = str(pred_info.get("Name") or "").lstrip("/")
            if _PREV_NAME_RE.match(current_pred_name):
                prev_name = current_pred_name
            else:
                client.api.rename(predecessor_id, prev_name)
        except Exception as exc:
            if not _is_not_found_error(exc):
                raise

    if self_id and self_name != predecessor_name:
        client.api.rename(self_id, predecessor_name)
    return prev_name


def maybe_run_upgrade_takeover(
    cfg: Config,
    *,
    docker_client_factory: Callable[[], Any] = create_docker_client,
    port_prober: Callable[[Sequence[int]], Optional[int]] = probe_ports_bindable,
    env: Optional[Dict[str, str]] = None,
    wall_time_fn: Callable[[], float] = time.time,
    monotonic_fn: Callable[[], float] = time.monotonic,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> Optional[Dict[str, Any]]:
    """Run Docker container takeover at the start of ``gpustack prerun``.

    Executes only when ``GPUSTACK_UPGRADE_PREDECESSOR_ID`` is set. Order:
    1. Stop predecessor (60 s grace, wait <= 90 s, kill on timeout; 404 proceeds)
    2. Bind-probe worker and metrics ports (occupied -> restart prev, report port_in_use, fail)
    3. Rename predecessor to ``<name>-prev-<ts>`` and self to ``<name>``
    4. Write takeover marker in ``cfg.data_dir``
    5. Verify exclusive ``worker_token`` lock (held -> fail without rollback)
    """
    env_map = os.environ if env is None else env
    predecessor_id = (env_map.get(ENV_UPGRADE_PREDECESSOR_ID) or "").strip()
    if not predecessor_id:
        return None

    predecessor_name = (
        (env_map.get(ENV_UPGRADE_PREDECESSOR_NAME) or "").strip().lstrip("/")
    )
    request_id = (env_map.get(ENV_UPGRADE_REQUEST_ID) or "").strip()

    existing_marker = read_json_marker(takeover_marker_path(cfg.data_dir))
    if (
        existing_marker is not None
        and existing_marker.get("predecessor_id") == predecessor_id
        and existing_marker.get("request_id") == request_id
    ):
        return _handle_existing_takeover_in_prerun(
            cfg,
            existing_marker,
            docker_client_factory=docker_client_factory,
            wall_time_fn=wall_time_fn,
        )

    client = docker_client_factory()
    try:
        self_id = find_self_container_id_for_upgrade(
            client,
            predecessor_id=predecessor_id,
            predecessor_name=predecessor_name,
        )
        self_name = ""
        prev_restart_policy: Dict[str, Any] = {"Name": ""}
        if self_id:
            self_info = client.api.inspect_container(self_id)
            self_name = str(self_info.get("Name") or "").lstrip("/")
            prev_restart_policy = copy.deepcopy(
                (self_info.get("HostConfig") or {}).get("RestartPolicy") or {"Name": ""}
            )

        predecessor_exists = stop_and_wait_predecessor(
            client,
            predecessor_id,
            monotonic_fn=monotonic_fn,
            sleep_fn=sleep_fn,
        )

        occupied_port = port_prober(_worker_ports_to_probe(cfg))
        if occupied_port is not None:
            msg = (
                f"Port {occupied_port} is still occupied by another process "
                f"after stopping predecessor {predecessor_name or predecessor_id}"
            )
            logger.error("%s; rolling back to predecessor", msg)
            write_json_marker(
                rollback_marker_path(cfg.data_dir),
                {
                    "request_id": request_id,
                    "predecessor_id": predecessor_id,
                    "predecessor_name": predecessor_name,
                    "reason": "port_in_use",
                    "message": msg,
                    "rolled_back_at": wall_time_fn(),
                },
            )
            if self_id:
                try:
                    client.api.update_container(self_id, restart_policy={"Name": "no"})
                except Exception:
                    pass
            if predecessor_exists:
                _restore_and_start_predecessor(
                    client, predecessor_id, prev_restart_policy
                )
            raise UpgradePortInUseError(msg)

        prev_name = _resolve_and_rename_containers(
            client,
            predecessor_id=predecessor_id,
            predecessor_name=predecessor_name,
            predecessor_exists=predecessor_exists,
            self_id=self_id,
            self_name=self_name,
            wall_time_fn=wall_time_fn,
        )

        marker = {
            "request_id": request_id,
            "predecessor_id": predecessor_id,
            "predecessor_name": predecessor_name,
            "self_id": self_id,
            "prev_name": prev_name,
            "prev_restart_policy": prev_restart_policy,
            "started_at": wall_time_fn(),
            "restart_count": 0,
            "booted": False,
            "synced": False,
        }
        write_json_marker(takeover_marker_path(cfg.data_dir), marker)
    finally:
        _close_client(client)

    # Lock check runs after takeover so the stopped predecessor has released its
    # flock; if still held, another worker process shares data_dir -> fail
    # loudly without registering or rolling back.
    lock_fd = acquire_worker_token_lock(cfg.data_dir)
    release_worker_token_lock(lock_fd)
    return marker


def record_worker_start_and_check_crashloop(
    cfg: Config,
    *,
    docker_client_factory: Callable[[], Any] = create_docker_client,
    wall_time_fn: Callable[[], float] = time.time,
) -> Optional[Dict[str, Any]]:
    """Track worker startup restarts under an active takeover marker.

    - First boot sets ``booted = True`` with ``restart_count = 0``.
    - Subsequent boots within 10 minutes increment ``restart_count``; reaching 3
      triggers automatic rollback to the predecessor container.
    - Past 10 minutes: no automatic rollback (clean up once synced).
    """
    marker_path = takeover_marker_path(cfg.data_dir)
    marker = read_json_marker(marker_path)
    if marker is None:
        return None

    now_ts = wall_time_fn()
    started_at = float(marker.get("started_at") or 0)
    elapsed = now_ts - started_at if started_at > 0 else 0.0

    if elapsed > ROLLBACK_WINDOW_SECONDS:
        if marker.get("synced"):
            remove_json_marker(marker_path)
        return None

    if not marker.get("booted"):
        marker["booted"] = True
        write_json_marker(marker_path, marker)
        return marker

    restart_count = int(marker.get("restart_count") or 0) + 1
    marker["restart_count"] = restart_count
    write_json_marker(marker_path, marker)
    if restart_count >= MAX_RESTARTS_BEFORE_ROLLBACK:
        msg = (
            f"new worker container restarted {restart_count} times within "
            f"{int(ROLLBACK_WINDOW_SECONDS / 60)} minutes"
        )
        logger.error("Crash-loop threshold reached (%s); rolling back to prev", msg)
        perform_rollback_to_predecessor(
            cfg,
            marker,
            reason="rolled_back",
            message=msg,
            docker_client_factory=docker_client_factory,
            wall_time_fn=wall_time_fn,
        )
        raise UpgradeRollbackError(msg)

    return marker


def should_rollback_registration_failure(
    marker: Optional[Dict[str, Any]],
    *,
    now: Optional[float] = None,
    rollback_window_seconds: float = ROLLBACK_WINDOW_SECONDS,
) -> bool:
    """Return True when registration has kept failing for >= 10 minutes after takeover."""
    if not marker:
        return False
    started_at = float(marker.get("started_at") or 0)
    if started_at <= 0:
        return False
    now_ts = time.time() if now is None else now
    return (now_ts - started_at) >= rollback_window_seconds


def exit_on_rollback() -> None:
    sys.exit(1)
