"""Unit tests for worker SIGTERM drain (/proxy/*, WebSocket TUNNEL, and s6 grace gradient)."""

from __future__ import annotations

import asyncio
from pathlib import Path
import uuid

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest

from gpustack.routes.worker.proxy import WorkerProxyDrainMiddleware
from gpustack.websocket_proxy.connection_manager import ClientConnectionManager
from gpustack.websocket_proxy.message import (
    ConnectRequestMessage,
    ConnectResponseMessage,
    parse_message,
)
from gpustack.worker.drain import (
    DOCKER_STOP_TIMEOUT_SECONDS,
    K8S_TERMINATION_GRACE_PERIOD_SECONDS,
    S6_GRACETIME_MS,
    WORKER_DRAIN_TIMEOUT_SECONDS,
    WORKER_SHUTDOWN_SYNC_SECONDS,
    WorkerDrainCoordinator,
)


def test_shutdown_grace_gradient_and_dockerfile_s6_values():
    # In-process drain (30s) + sync/cancel (5s) <= s6 (35s) < K8s (45s) < docker stop (60s).
    assert WORKER_DRAIN_TIMEOUT_SECONDS == 30.0
    assert S6_GRACETIME_MS == 35000
    assert (
        WORKER_DRAIN_TIMEOUT_SECONDS + WORKER_SHUTDOWN_SYNC_SECONDS
        <= S6_GRACETIME_MS / 1000.0
    )
    assert S6_GRACETIME_MS / 1000.0 < K8S_TERMINATION_GRACE_PERIOD_SECONDS
    assert K8S_TERMINATION_GRACE_PERIOD_SECONDS < DOCKER_STOP_TIMEOUT_SECONDS

    dockerfile = Path(__file__).resolve().parents[2] / "pack" / "Dockerfile"
    content = dockerfile.read_text(encoding="utf-8")
    assert "S6_SERVICES_GRACETIME=35000" in content
    assert "S6_KILL_GRACETIME=35000" in content


def test_proxy_drain_middleware_rejects_new_requests_with_503_and_retry_after():
    app = FastAPI()
    drain = WorkerDrainCoordinator(drain_timeout_seconds=1.0, retry_after_seconds=5)
    app.state.drain_coordinator = drain
    app.add_middleware(WorkerProxyDrainMiddleware)

    @app.get("/proxy/v1/models")
    async def fake_proxy():
        return {"ok": True}

    @app.get("/healthz")
    async def healthz():
        return "ok"

    client = TestClient(app)
    assert client.get("/proxy/v1/models").status_code == 200
    assert drain.active_requests == 0

    drain.begin_drain()
    resp = client.get("/proxy/v1/models")
    assert resp.status_code == 503
    assert resp.headers.get("retry-after") == "5"
    # Non-proxy endpoints remain reachable during drain.
    assert client.get("/healthz").status_code == 200


@pytest.mark.asyncio
async def test_drain_coordinator_waits_for_inflight_and_times_out_when_stuck():
    drain = WorkerDrainCoordinator(drain_timeout_seconds=0.5)
    assert drain.try_enter_request() is True
    assert drain.active_requests == 1

    async def finish_soon():
        await asyncio.sleep(0.05)
        drain.exit_request()

    asyncio.create_task(finish_soon())
    drained = await drain.wait_until_drained()
    assert drained is True
    assert drain.is_draining is True
    assert drain.try_enter_request() is False

    # Timeout case when a request never exits.
    drain2 = WorkerDrainCoordinator(drain_timeout_seconds=0.05)
    assert drain2.try_enter_request() is True
    drained2 = await drain2.wait_until_drained()
    assert drained2 is False
    assert drain2.active_requests == 1


@pytest.mark.asyncio
async def test_websocket_tunnel_rejects_new_connect_request_while_draining():
    sent_frames = []

    class _FakeWebSocket:
        async def send(self, data: bytes):
            sent_frames.append(data)

    drain = WorkerDrainCoordinator()
    drain.begin_drain()
    manager = ClientConnectionManager(_FakeWebSocket(), drain_coordinator=drain)
    session_id = uuid.uuid4()
    await manager.dispatch(
        ConnectRequestMessage(session_id=session_id, target_url="tcp://127.0.0.1:10150")
    )
    # Wait for spawned rejection task to flush.
    await asyncio.sleep(0.05)

    assert len(sent_frames) == 1
    reply = parse_message(sent_frames[0])
    assert isinstance(reply, ConnectResponseMessage)
    assert reply.session_id == session_id
    assert reply.success is False
    assert "503" in (reply.error or "")
    assert "Retry-After" in (reply.error or "")
