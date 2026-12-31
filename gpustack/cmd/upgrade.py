"""One-shot CLI command ``gpustack upgrade --worker <name>`` for upgrading legacy Docker workers."""

from __future__ import annotations

import argparse
import copy
import logging
import sys
import time
from typing import Any, Callable, Dict, Optional

from gpustack.logging import setup_logging
from gpustack.worker.docker_upgrade import (
    build_upgraded_container_create_kwargs,
    create_docker_client,
    find_self_container_id_for_upgrade,
)
from gpustack.worker.prerun_upgrade import stop_and_wait_predecessor

logger = logging.getLogger(__name__)


def setup_upgrade_cmd(subparsers: argparse._SubParsersAction) -> None:
    parser: argparse.ArgumentParser = subparsers.add_parser(
        "upgrade",
        description="Upgrade an existing Docker GPUStack worker container in place.",
    )
    parser.add_argument(
        "--worker",
        required=True,
        type=str,
        help="Name or ID of the existing Docker worker container to upgrade.",
    )
    parser.add_argument(
        "--image",
        default=None,
        type=str,
        help="Target container image. Defaults to the image running this command.",
    )
    parser.add_argument(
        "--debug",
        action="store_true",
        default=False,
        help="Enable debug logging.",
    )
    parser.set_defaults(func=run)


def _resolve_target_image(client: Any, explicit_image: Optional[str]) -> str:
    if explicit_image and explicit_image.strip():
        return explicit_image.strip()
    self_id = find_self_container_id_for_upgrade(client)
    if self_id:
        info = client.api.inspect_container(self_id)
        image = str((info.get("Config") or {}).get("Image") or "").strip()
        if image:
            return image
    raise RuntimeError(
        "Unable to determine target image automatically; pass --image or run "
        "this command inside the target GPUStack container image."
    )


def _inspect_image_safe(
    client: Any, image_ref: Optional[str]
) -> Optional[Dict[str, Any]]:
    if not image_ref:
        return None
    try:
        return client.api.inspect_image(image_ref)
    except Exception:
        return None


def _rollback_one_shot(
    client: Any,
    *,
    old_id: str,
    actual_name: str,
    original_restart_policy: Dict[str, Any],
    new_id: Optional[str] = None,
) -> None:
    if new_id:
        try:
            client.api.remove_container(new_id, force=True)
        except Exception as exc:
            logger.warning("Failed to remove failed new container %s: %s", new_id, exc)
    try:
        client.api.rename(old_id, actual_name)
    except Exception as exc:
        logger.warning(
            "Failed to rename old container %s back to %s: %s", old_id, actual_name, exc
        )
    try:
        client.api.update_container(old_id, restart_policy=original_restart_policy)
    except Exception as exc:
        logger.warning("Failed to restore restart policy on %s: %s", old_id, exc)
    try:
        client.api.start(old_id)
    except Exception as exc:
        logger.error(
            "Failed to restart old container %s after rollback: %s", old_id, exc
        )


def upgrade_docker_worker(
    worker_container: str,
    *,
    target_image: Optional[str] = None,
    docker_client_factory: Callable[[], Any] = create_docker_client,
    wall_time_fn: Callable[[], float] = time.time,
    monotonic_fn: Callable[[], float] = time.monotonic,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> Dict[str, str]:
    """Perform a one-shot in-place upgrade of a Docker worker container.

    Uses the shared ``build_upgraded_container_create_kwargs`` rebuild helper:
    inspect old -> stop -> disable old restart policy -> rename old to
    ``<name>-prev-<ts>`` -> create new container under ``<name>`` -> start -> exit.
    """
    client = docker_client_factory()
    try:
        resolved_image = _resolve_target_image(client, target_image)
        old_inspect = client.api.inspect_container(worker_container)
        old_id = str(old_inspect["Id"])
        actual_name = str(old_inspect.get("Name") or worker_container).lstrip("/")
        original_restart_policy = copy.deepcopy(
            (old_inspect.get("HostConfig") or {}).get("RestartPolicy") or {"Name": ""}
        )
        old_image_inspect = _inspect_image_safe(client, old_inspect.get("Image"))

        logger.info(
            "Upgrading Docker worker container %s (%s) to image %s",
            actual_name,
            old_id[:12],
            resolved_image,
        )
        stop_and_wait_predecessor(
            client,
            old_id,
            monotonic_fn=monotonic_fn,
            sleep_fn=sleep_fn,
        )
        client.api.update_container(old_id, restart_policy={"Name": "no"})

        prev_name = f"{actual_name}-prev-{int(wall_time_fn())}"
        client.api.rename(old_id, prev_name)

        create_kwargs = build_upgraded_container_create_kwargs(
            old_inspect,
            old_image_inspect,
            target_image=resolved_image,
            new_name=actual_name,
            request_id="",
            restart_policy=original_restart_policy,
        )

        new_id: Optional[str] = None
        try:
            created = client.api.create_container_from_config(**create_kwargs)
            new_id = str(created["Id"])
            client.api.start(new_id)
        except Exception:
            logger.error(
                "Failed to create or start upgraded container %s; restoring %s",
                actual_name,
                prev_name,
            )
            _rollback_one_shot(
                client,
                old_id=old_id,
                actual_name=actual_name,
                original_restart_policy=original_restart_policy,
                new_id=new_id,
            )
            raise

        logger.info(
            "Started upgraded worker container %s (%s); previous container preserved as %s",
            actual_name,
            new_id[:12],
            prev_name,
        )
        return {
            "new_id": new_id,
            "new_name": actual_name,
            "prev_id": old_id,
            "prev_name": prev_name,
            "image": resolved_image,
        }
    finally:
        close_fn = getattr(client, "close", None)
        if callable(close_fn):
            try:
                close_fn()
            except Exception:
                pass


def run(args: argparse.Namespace) -> None:
    setup_logging(bool(getattr(args, "debug", False)))
    try:
        upgrade_docker_worker(
            args.worker,
            target_image=getattr(args, "image", None),
        )
    except Exception as exc:
        logger.fatal("Failed to upgrade worker container '%s': %s", args.worker, exc)
        sys.exit(1)
