"""Worker-side Docker upgrade executor for prepull, switch, and marker reporting."""

from __future__ import annotations

from collections import deque
import copy
import logging
import os
import threading
import time
from typing import Any, Callable, Deque, Dict, List, Optional, Set, Tuple

from gpustack.config.config import Config
from gpustack.schemas.cluster_upgrades import (
    WorkerUpgradeCapability,
    WorkerUpgradeReport,
)
from gpustack.utils.process import threading_stop_event
from gpustack.worker.docker_upgrade import (
    ENV_UPGRADE_PREDECESSOR_ID,
    NEW_CONTAINER_OBSERVE_POLL_SECONDS,
    NEW_CONTAINER_OBSERVE_SECONDS,
    PREV_RETENTION_SECONDS,
    ROLLBACK_WINDOW_SECONDS,
    TAKEOVER_POLL_SECONDS,
    TAKEOVER_WAIT_SECONDS,
    DockerSelfProbe,
    _is_not_found_error,
    build_upgraded_container_create_kwargs,
    cleanup_expired_prev_containers,
    create_docker_client,
    has_docker_socket,
    read_container_log_tail,
    read_json_marker,
    remove_json_marker,
    rollback_marker_path,
    takeover_marker_path,
    truncate_log_tail,
    write_json_marker,
)

logger = logging.getLogger(__name__)


def _image_exists_locally(docker_client: Any, image: str) -> bool:
    try:
        docker_client.api.inspect_image(image)
        return True
    except Exception as exc:
        if _is_not_found_error(exc):
            return False
        raise


def _pull_image(docker_client: Any, image: str) -> None:
    if hasattr(docker_client, "images") and hasattr(docker_client.images, "pull"):
        docker_client.images.pull(image)
        return
    docker_client.api.pull(image)


def _container_status(docker_client: Any, container_id: str) -> Optional[str]:
    try:
        info = docker_client.api.inspect_container(container_id)
    except Exception as exc:
        if _is_not_found_error(exc):
            return None
        raise
    state = info.get("State") or {}
    return str(state.get("Status") or "").lower() or (
        "running" if state.get("Running") else "exited"
    )


def _safe_remove_container(docker_client: Any, container_id: str) -> None:
    try:
        docker_client.api.remove_container(container_id, force=True)
    except Exception as exc:
        if not _is_not_found_error(exc):
            logger.warning(
                "Failed to remove temporary upgrade container %s: %s",
                container_id,
                exc,
            )


def _safe_restore_restart_policy(
    docker_client: Any,
    container_id: str,
    restart_policy: Dict[str, Any],
) -> None:
    try:
        docker_client.api.update_container(container_id, restart_policy=restart_policy)
    except Exception as exc:
        logger.error(
            "Failed to restore restart policy %s on container %s: %s",
            restart_policy,
            container_id,
            exc,
        )


def _close_docker_client(docker_client: Any) -> None:
    close_fn = getattr(docker_client, "close", None)
    if callable(close_fn):
        try:
            close_fn()
        except Exception:
            pass


class DockerUpgradeManager:
    """Executes server-dispatched Docker ``prepull`` and ``switch`` upgrade requests."""

    def __init__(
        self,
        cfg: Config,
        probe: DockerSelfProbe,
        *,
        docker_client_factory: Callable[[], Any] = create_docker_client,
        on_report_enqueued: Optional[Callable[[], None]] = None,
        stop_event: Optional[threading.Event] = None,
        observe_seconds: float = NEW_CONTAINER_OBSERVE_SECONDS,
        observe_poll_seconds: float = NEW_CONTAINER_OBSERVE_POLL_SECONDS,
        takeover_wait_seconds: float = TAKEOVER_WAIT_SECONDS,
        takeover_poll_seconds: float = TAKEOVER_POLL_SECONDS,
        sleep_fn: Callable[[float], None] = time.sleep,
        monotonic_fn: Callable[[], float] = time.monotonic,
        wall_time_fn: Callable[[], float] = time.time,
    ):
        self._cfg = cfg
        self._probe = probe
        self._docker_client_factory = docker_client_factory
        self._on_report_enqueued = on_report_enqueued
        self._stop_event = stop_event or threading_stop_event
        self._observe_seconds = observe_seconds
        self._observe_poll_seconds = observe_poll_seconds
        self._takeover_wait_seconds = takeover_wait_seconds
        self._takeover_poll_seconds = takeover_poll_seconds
        self._sleep = sleep_fn
        self._monotonic = monotonic_fn
        self._wall_time = wall_time_fn

        self._lock = threading.Lock()
        self._pending_reports: Deque[WorkerUpgradeReport] = deque()
        self._seen_requests: Set[Tuple[str, str]] = set()
        self._switch_active = False
        self._pending_rollback_marker_ack: Optional[str] = None
        self._pending_takeover_marker_ack: Optional[str] = None

        self._load_startup_markers()

    def set_on_report_enqueued(self, callback: Optional[Callable[[], None]]) -> None:
        self._on_report_enqueued = callback

    def cleanup_expired_prev_containers(
        self,
        *,
        retention_seconds: float = PREV_RETENTION_SECONDS,
        now: Optional[float] = None,
    ) -> List[str]:
        """Remove stopped ``<self>-prev-<ts>`` containers older than 7 days."""
        if not has_docker_socket():
            return []
        self_name = self._probe.container_name
        predecessor_id = (
            os.environ.get(ENV_UPGRADE_PREDECESSOR_ID) or ""
        ).strip() or None
        if not self_name and not predecessor_id:
            return []
        client = None
        try:
            client = self._docker_client_factory()
            return cleanup_expired_prev_containers(
                client,
                self_container_name=self_name,
                predecessor_id=predecessor_id,
                retention_seconds=retention_seconds,
                now=self._wall_time() if now is None else now,
            )
        except Exception as exc:
            logger.debug("Skipping expired prev container cleanup: %s", exc)
            return []
        finally:
            if client is not None:
                _close_docker_client(client)

    def _load_startup_markers(self) -> None:
        """Queue post-rollback or post-takeover reports from persisted markers."""
        data_dir = self._cfg.data_dir
        rb_path = rollback_marker_path(data_dir)
        rb_marker = read_json_marker(rb_path)
        if rb_marker and rb_marker.get("request_id"):
            req_id = str(rb_marker["request_id"])
            self._pending_rollback_marker_ack = req_id
            self._pending_reports.append(
                WorkerUpgradeReport(
                    request_id=req_id,
                    phase="failed",
                    reason=str(rb_marker.get("reason") or "rolled_back"),
                    message=rb_marker.get("message"),
                    prev_container_name=rb_marker.get("prev_name"),
                )
            )
            return

        tk_path = takeover_marker_path(data_dir)
        tk_marker = read_json_marker(tk_path)
        if not tk_marker:
            return
        started_at = float(tk_marker.get("started_at") or 0)
        now_ts = self._wall_time()
        if started_at > 0 and (now_ts - started_at) > ROLLBACK_WINDOW_SECONDS:
            if tk_marker.get("synced"):
                remove_json_marker(tk_path)
                return
        if not tk_marker.get("synced") and tk_marker.get("request_id"):
            req_id = str(tk_marker["request_id"])
            self._pending_takeover_marker_ack = req_id
            self._pending_reports.append(
                WorkerUpgradeReport(
                    request_id=req_id,
                    phase="completed",
                    prev_container_name=tk_marker.get("prev_name"),
                )
            )

    def peek_pending_report(self) -> Optional[WorkerUpgradeReport]:
        """Return the next queued upgrade report without removing it."""
        with self._lock:
            return self._pending_reports[0] if self._pending_reports else None

    def ack_report_sent(self, report: WorkerUpgradeReport) -> None:
        """Mark a report as delivered to the server and update any linked markers."""
        clear_rollback = False
        mark_takeover_synced = False
        with self._lock:
            if self._pending_reports and self._pending_reports[0] == report:
                self._pending_reports.popleft()
            if (
                self._pending_rollback_marker_ack is not None
                and report.request_id == self._pending_rollback_marker_ack
            ):
                self._pending_rollback_marker_ack = None
                clear_rollback = True
            if (
                self._pending_takeover_marker_ack is not None
                and report.request_id == self._pending_takeover_marker_ack
            ):
                self._pending_takeover_marker_ack = None
                mark_takeover_synced = True

        if clear_rollback:
            remove_json_marker(rollback_marker_path(self._cfg.data_dir))
        if mark_takeover_synced:
            tk_path = takeover_marker_path(self._cfg.data_dir)
            tk_marker = read_json_marker(tk_path)
            if tk_marker is not None:
                tk_marker["synced"] = True
                write_json_marker(tk_path, tk_marker)

    def _enqueue_report(self, report: WorkerUpgradeReport) -> None:
        with self._lock:
            self._pending_reports.append(report)
        callback = self._on_report_enqueued
        if callback is not None:
            threading.Thread(target=self._safe_notify_sync, daemon=True).start()

    def _safe_notify_sync(self) -> None:
        callback = self._on_report_enqueued
        if callback is None:
            return
        try:
            callback()
        except Exception as exc:
            logger.debug("Immediate upgrade report sync failed: %s", exc)

    def handle_upgrade_request(self, request_payload: Dict[str, Any]) -> bool:
        """Accept a ``{request_id, action, image}`` command from status sync.

        Returns True when a new background action was scheduled, False when
        ignored as duplicate, invalid, or busy.
        """
        if not isinstance(request_payload, dict):
            return False
        request_id = str(request_payload.get("request_id") or "").strip()
        action = str(request_payload.get("action") or "").strip().lower()
        image = str(request_payload.get("image") or "").strip()
        if not request_id or not image or action not in ("prepull", "switch"):
            return False

        key = (request_id, action)
        with self._lock:
            if key in self._seen_requests:
                return False
            if action == "switch" and self._switch_active:
                return False
            self._seen_requests.add(key)
            if action == "switch":
                self._switch_active = True

        target = self.execute_prepull if action == "prepull" else self.execute_switch
        threading.Thread(
            target=target,
            args=(request_id, image),
            name=f"worker-upgrade-{action}-{request_id[:8]}",
            daemon=True,
        ).start()
        return True

    def execute_prepull(self, request_id: str, image: str) -> None:
        """Pull ``image`` only if absent locally, then enqueue prepull report."""
        client = None
        try:
            client = self._docker_client_factory()
            if not _image_exists_locally(client, image):
                logger.info(
                    "Prepulling target upgrade image %s for request %s",
                    image,
                    request_id,
                )
                _pull_image(client, image)
            else:
                logger.info(
                    "Target upgrade image %s already present locally for request %s",
                    image,
                    request_id,
                )
            self._enqueue_report(
                WorkerUpgradeReport(
                    request_id=request_id,
                    phase="prepulled",
                    source="registry",
                )
            )
        except Exception as exc:
            logger.error(
                "Prepull failed for image %s (request %s): %s",
                image,
                request_id,
                exc,
            )
            self._enqueue_report(
                WorkerUpgradeReport(
                    request_id=request_id,
                    phase="failed",
                    reason="pull_failed",
                    message=truncate_log_tail(str(exc)),
                )
            )
        finally:
            if client is not None:
                _close_docker_client(client)

    def execute_switch(self, request_id: str, image: str) -> None:
        """Launch the upgraded sibling container and monitor takeover with safe rollback."""
        client = None
        try:
            client = self._docker_client_factory()
            self._execute_switch_with_client(client, request_id, image)
        except Exception as exc:
            logger.error("Docker switch failed for request %s: %s", request_id, exc)
            self._enqueue_report(
                WorkerUpgradeReport(
                    request_id=request_id,
                    phase="failed",
                    reason="switch_failed",
                    message=truncate_log_tail(str(exc)),
                )
            )
        finally:
            if client is not None:
                _close_docker_client(client)
            with self._lock:
                self._switch_active = False

    def _execute_switch_with_client(
        self, client: Any, request_id: str, image: str
    ) -> None:
        cap = self._probe.refresh()
        self_id = self._probe.container_id
        if cap != WorkerUpgradeCapability.SELF.value or not self_id:
            self._enqueue_report(
                WorkerUpgradeReport(
                    request_id=request_id,
                    phase="failed",
                    reason="switch_failed",
                    message=f"worker is not self-upgradable (capability={cap})",
                )
            )
            return

        old_inspect = client.api.inspect_container(self_id)
        actual_name = str(old_inspect.get("Name") or "").lstrip("/")
        original_restart_policy = copy.deepcopy(
            (old_inspect.get("HostConfig") or {}).get("RestartPolicy") or {"Name": ""}
        )

        if not self._ensure_target_image_present(client, request_id, image):
            return

        old_image_inspect = self._inspect_image_or_none(
            client, old_inspect.get("Image")
        )
        new_name = f"{actual_name}-new-{int(self._wall_time())}"
        create_kwargs = build_upgraded_container_create_kwargs(
            old_inspect,
            old_image_inspect,
            target_image=image,
            new_name=new_name,
            request_id=request_id,
            restart_policy=original_restart_policy,
        )

        try:
            created = client.api.create_container_from_config(**create_kwargs)
            new_id = str(created["Id"])
        except Exception as exc:
            self._enqueue_report(
                WorkerUpgradeReport(
                    request_id=request_id,
                    phase="failed",
                    reason="switch_failed",
                    message=truncate_log_tail(
                        f"failed to create container {new_name}: {exc}"
                    ),
                )
            )
            return

        self._launch_and_monitor_new_container(
            client,
            request_id=request_id,
            self_id=self_id,
            new_id=new_id,
            new_name=new_name,
            original_restart_policy=original_restart_policy,
        )

    def _ensure_target_image_present(
        self, client: Any, request_id: str, image: str
    ) -> bool:
        try:
            if not _image_exists_locally(client, image):
                _pull_image(client, image)
            return True
        except Exception as exc:
            self._enqueue_report(
                WorkerUpgradeReport(
                    request_id=request_id,
                    phase="failed",
                    reason="pull_failed",
                    message=truncate_log_tail(str(exc)),
                )
            )
            return False

    @staticmethod
    def _inspect_image_or_none(
        client: Any, image_ref: Optional[str]
    ) -> Optional[Dict[str, Any]]:
        if not image_ref:
            return None
        try:
            return client.api.inspect_image(image_ref)
        except Exception:
            return None

    def _abort_new_container(
        self,
        client: Any,
        *,
        request_id: str,
        self_id: str,
        new_id: str,
        original_restart_policy: Dict[str, Any],
        reason: str,
        fallback_message: str,
    ) -> None:
        log_tail = read_container_log_tail(client, new_id)
        _safe_remove_container(client, new_id)
        _safe_restore_restart_policy(client, self_id, original_restart_policy)
        self._enqueue_report(
            WorkerUpgradeReport(
                request_id=request_id,
                phase="failed",
                reason=reason,
                message=truncate_log_tail(log_tail or fallback_message),
            )
        )

    def _poll_container_until(
        self,
        client: Any,
        new_id: str,
        *,
        duration_seconds: float,
        poll_seconds: float,
    ) -> str:
        """Poll ``new_id`` up to ``duration_seconds``.

        Returns ``"stopped"`` if ``self._stop_event`` triggered (takeover),
        ``"exited"`` if the new container disappeared/exited, or ``"running"``
        if it remained alive through the full duration.
        """
        deadline = self._monotonic() + duration_seconds
        while True:
            if self._stop_event.is_set():
                return "stopped"
            status = _container_status(client, new_id)
            if status in (None, "exited", "dead"):
                return "exited"
            remaining = deadline - self._monotonic()
            if remaining <= 0:
                return "running"
            self._sleep(min(poll_seconds, remaining))

    def _launch_and_monitor_new_container(
        self,
        client: Any,
        *,
        request_id: str,
        self_id: str,
        new_id: str,
        new_name: str,
        original_restart_policy: Dict[str, Any],
    ) -> None:
        # Disable auto-restart on self before starting the sibling container so
        # a host reboot mid-handover does not revive the old container.
        try:
            client.api.update_container(self_id, restart_policy={"Name": "no"})
        except Exception as exc:
            _safe_remove_container(client, new_id)
            self._enqueue_report(
                WorkerUpgradeReport(
                    request_id=request_id,
                    phase="failed",
                    reason="switch_failed",
                    message=truncate_log_tail(
                        f"failed to update self restart policy: {exc}"
                    ),
                )
            )
            return

        try:
            client.api.start(new_id)
        except Exception as exc:
            self._abort_new_container(
                client,
                request_id=request_id,
                self_id=self_id,
                new_id=new_id,
                original_restart_policy=original_restart_policy,
                reason="switch_failed",
                fallback_message=f"failed to start {new_name}: {exc}",
            )
            return

        observe_result = self._poll_container_until(
            client,
            new_id,
            duration_seconds=self._observe_seconds,
            poll_seconds=self._observe_poll_seconds,
        )
        if observe_result == "stopped":
            return
        if observe_result == "exited":
            self._abort_new_container(
                client,
                request_id=request_id,
                self_id=self_id,
                new_id=new_id,
                original_restart_policy=original_restart_policy,
                reason="switch_failed",
                fallback_message=f"container {new_name} exited within 10s",
            )
            return

        self._enqueue_report(
            WorkerUpgradeReport(
                request_id=request_id,
                phase="switching",
            )
        )

        # Continue serving while polling up to 5 minutes for the new container
        # to take over (stop us). Tear down cleanly if it exits or stalls.
        takeover_result = self._poll_container_until(
            client,
            new_id,
            duration_seconds=self._takeover_wait_seconds,
            poll_seconds=self._takeover_poll_seconds,
        )
        if takeover_result == "stopped":
            return
        if takeover_result == "exited":
            self._abort_new_container(
                client,
                request_id=request_id,
                self_id=self_id,
                new_id=new_id,
                original_restart_policy=original_restart_policy,
                reason="switch_failed",
                fallback_message=f"container {new_name} exited before takeover",
            )
            return

        self._abort_new_container(
            client,
            request_id=request_id,
            self_id=self_id,
            new_id=new_id,
            original_restart_policy=original_restart_policy,
            reason="timeout",
            fallback_message=(
                f"container {new_name} did not take over within "
                f"{int(self._takeover_wait_seconds)}s"
            ),
        )
