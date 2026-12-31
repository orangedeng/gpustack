"""Graceful worker drain coordinator for SIGTERM shutdowns."""

from __future__ import annotations

import asyncio
import logging
from typing import Optional

logger = logging.getLogger(__name__)

# Shutdown grace gradient:
# in-process drain (30 s) + task sync/cancel (5 s) <= s6 gracetime (35 s)
# < K8s terminationGracePeriodSeconds (45 s) < docker stop timeout (60 s).
WORKER_DRAIN_TIMEOUT_SECONDS = 30.0
WORKER_SHUTDOWN_SYNC_SECONDS = 5.0
S6_GRACETIME_MS = 35000
K8S_TERMINATION_GRACE_PERIOD_SECONDS = 45
DOCKER_STOP_TIMEOUT_SECONDS = 60
DEFAULT_RETRY_AFTER_SECONDS = 5


class WorkerDrainCoordinator:
    """Rejects new proxy/tunnel requests on SIGTERM and waits for in-flight ones to finish."""

    def __init__(
        self,
        *,
        drain_timeout_seconds: float = WORKER_DRAIN_TIMEOUT_SECONDS,
        retry_after_seconds: int = DEFAULT_RETRY_AFTER_SECONDS,
    ) -> None:
        self._drain_timeout_seconds = float(drain_timeout_seconds)
        self._retry_after_seconds = int(retry_after_seconds)
        self._draining = False
        self._active_requests = 0
        self._drained_event: Optional[asyncio.Event] = None

    @property
    def is_draining(self) -> bool:
        return self._draining

    @property
    def active_requests(self) -> int:
        return self._active_requests

    @property
    def retry_after_seconds(self) -> int:
        return self._retry_after_seconds

    @property
    def drain_timeout_seconds(self) -> float:
        return self._drain_timeout_seconds

    def begin_drain(self) -> None:
        """Enter draining mode so new proxy/tunnel connections are rejected."""
        self._draining = True
        if self._active_requests == 0 and self._drained_event is not None:
            self._drained_event.set()

    def try_enter_request(self) -> bool:
        """Admit a new in-flight request if not draining; returns False when draining."""
        if self._draining:
            return False
        self._active_requests += 1
        return True

    def exit_request(self) -> None:
        """Mark an in-flight request finished and wake drain waiter if count hits zero."""
        if self._active_requests > 0:
            self._active_requests -= 1
        if self._draining and self._active_requests == 0:
            if self._drained_event is not None:
                self._drained_event.set()

    async def wait_until_drained(self, timeout: Optional[float] = None) -> bool:
        """Begin draining and wait up to ``timeout`` seconds for active requests to reach 0.

        Returns True if all in-flight requests drained before the timeout, False
        if the timeout expired with requests still in flight.
        """
        effective_timeout = (
            self._drain_timeout_seconds if timeout is None else float(timeout)
        )
        self._draining = True
        if self._active_requests == 0:
            return True

        event = asyncio.Event()
        self._drained_event = event
        if self._active_requests == 0:
            event.set()
            return True

        try:
            await asyncio.wait_for(event.wait(), timeout=effective_timeout)
            return True
        except (asyncio.TimeoutError, TimeoutError):
            logger.warning(
                "Worker drain timed out after %.1fs with %d active request(s) remaining",
                effective_timeout,
                self._active_requests,
            )
            return False
        finally:
            self._drained_event = None
