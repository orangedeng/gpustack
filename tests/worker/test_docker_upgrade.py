"""Unit tests for Docker worker self-upgrade: capability probe, rebuild, switch, prerun, cleanup, CLI."""

from __future__ import annotations

import copy
import threading
from types import SimpleNamespace
from typing import Any, Dict, List, Optional

import pytest

from gpustack.cmd.upgrade import upgrade_docker_worker
from gpustack.config.config import Config
from gpustack.schemas.cluster_upgrades import WorkerUpgradeCapability
from gpustack.worker.docker_upgrade import (
    ENV_UPGRADE_PREDECESSOR_ID,
    ENV_UPGRADE_PREDECESSOR_NAME,
    ENV_UPGRADE_REQUEST_ID,
    PREV_RETENTION_SECONDS,
    UPGRADE_CONTRACT_ENV_NAMES,
    DockerSelfProbe,
    build_upgraded_container_create_kwargs,
    cleanup_expired_prev_containers,
)
from gpustack.worker.docker_upgrade_manager import DockerUpgradeManager
from gpustack.worker.prerun_upgrade import (
    UpgradePortInUseError,
    UpgradeRollbackError,
    WorkerTokenLockError,
    acquire_worker_token_lock,
    maybe_run_upgrade_takeover,
    perform_rollback_to_predecessor,
    record_worker_start_and_check_crashloop,
    release_worker_token_lock,
    should_rollback_registration_failure,
)
from gpustack.worker.docker_upgrade import (
    read_json_marker,
    rollback_marker_path,
    takeover_marker_path,
    write_json_marker,
)


class _FakeNotFound(Exception):
    status_code = 404


class _FakeDockerAPI:
    def __init__(
        self,
        containers: Optional[Dict[str, Dict[str, Any]]] = None,
        images: Optional[Dict[str, Dict[str, Any]]] = None,
    ):
        self.containers_by_id: Dict[str, Dict[str, Any]] = copy.deepcopy(
            containers or {}
        )
        self.images_by_ref: Dict[str, Dict[str, Any]] = copy.deepcopy(images or {})
        self.calls: List[tuple] = []
        self.logs_by_id: Dict[str, bytes] = {}
        self.pulled_images: List[str] = []
        self.fail_pull = False
        self.fail_start = False
        self.fail_create = False
        self.stop_leaves_running = False
        self.inspect_hooks: Dict[str, Any] = {}
        self._next_id = 1

    def _find_container(self, ref: str) -> Dict[str, Any]:
        if ref in self.containers_by_id:
            return self.containers_by_id[ref]
        stripped = ref.lstrip("/")
        for info in self.containers_by_id.values():
            if info.get("Name", "").lstrip("/") == stripped:
                return info
            if info.get("Id", "").startswith(ref) and len(ref) >= 12:
                return info
        raise _FakeNotFound(f"container {ref} not found")

    def inspect_container(self, ref: str) -> Dict[str, Any]:
        self.calls.append(("inspect_container", ref))
        info = self._find_container(ref)
        hook = self.inspect_hooks.get(info["Id"])
        if callable(hook):
            hook(info)
        return copy.deepcopy(info)

    def inspect_image(self, ref: str) -> Dict[str, Any]:
        self.calls.append(("inspect_image", ref))
        if ref in self.images_by_ref:
            return copy.deepcopy(self.images_by_ref[ref])
        raise _FakeNotFound(f"image {ref} not found")

    def pull(self, image: str) -> None:
        self.calls.append(("pull", image))
        if self.fail_pull:
            raise RuntimeError("manifest unknown")
        self.pulled_images.append(image)
        self.images_by_ref[image] = {"Id": f"sha256:{image}", "Config": {"Env": []}}

    def create_container_from_config(
        self, config: Dict[str, Any], name: Optional[str] = None, platform=None
    ) -> Dict[str, Any]:
        self.calls.append(("create_container_from_config", name, copy.deepcopy(config)))
        if self.fail_create:
            raise RuntimeError("create failed")
        cid = f"new{self._next_id:061d}"
        self._next_id += 1
        self.containers_by_id[cid] = {
            "Id": cid,
            "Name": f"/{name or cid[:12]}",
            "Image": config["Image"],
            "Config": copy.deepcopy(
                {
                    k: v
                    for k, v in config.items()
                    if k not in ("HostConfig", "NetworkingConfig")
                }
            ),
            "HostConfig": copy.deepcopy(config.get("HostConfig") or {}),
            "State": {"Running": False, "Status": "created"},
        }
        return {"Id": cid}

    def update_container(self, ref: str, **kwargs) -> None:
        self.calls.append(("update_container", ref, copy.deepcopy(kwargs)))
        info = self._find_container(ref)
        if "restart_policy" in kwargs:
            info.setdefault("HostConfig", {})["RestartPolicy"] = copy.deepcopy(
                kwargs["restart_policy"]
            )

    def start(self, ref: str) -> None:
        self.calls.append(("start", ref))
        if self.fail_start:
            raise RuntimeError("start failed")
        info = self._find_container(ref)
        info["State"] = {"Running": True, "Status": "running"}

    def stop(self, ref: str, timeout: int = 10) -> None:
        self.calls.append(("stop", ref, timeout))
        info = self._find_container(ref)
        if not self.stop_leaves_running:
            info["State"] = {"Running": False, "Status": "exited"}

    def kill(self, ref: str) -> None:
        self.calls.append(("kill", ref))
        info = self._find_container(ref)
        info["State"] = {"Running": False, "Status": "exited"}

    def rename(self, ref: str, new_name: str) -> None:
        self.calls.append(("rename", ref, new_name))
        info = self._find_container(ref)
        info["Name"] = f"/{new_name.lstrip('/')}"

    def remove_container(self, ref: str, force: bool = False) -> None:
        self.calls.append(("remove_container", ref, force))
        info = self._find_container(ref)
        self.containers_by_id.pop(info["Id"], None)

    def logs(self, ref: str, **kwargs) -> bytes:
        info = self._find_container(ref)
        return self.logs_by_id.get(info["Id"], b"")

    def containers(self, all: bool = False) -> List[Dict[str, Any]]:
        out = []
        for info in self.containers_by_id.values():
            state = str((info.get("State") or {}).get("Status") or "exited")
            if not all and state != "running":
                continue
            out.append(
                {
                    "Id": info["Id"],
                    "Names": [info["Name"]],
                    "State": state,
                    "Created": info.get("Created", 0),
                }
            )
        return out


class _FakeDockerClient:
    def __init__(self, api: _FakeDockerAPI):
        self.api = api
        self.images = SimpleNamespace(pull=api.pull)

    def close(self) -> None:
        pass


def _make_worker_inspect(
    *,
    cid: str = "a" * 64,
    name: str = "/gpustack-worker",
    image: str = "gpustack/gpustack:v2.3.0",
    env: Optional[List[str]] = None,
    cmd: Optional[List[str]] = None,
    entrypoint: Optional[List[str]] = None,
    labels: Optional[Dict[str, str]] = None,
    host_config: Optional[Dict[str, Any]] = None,
    mounts: Optional[List[Dict[str, Any]]] = None,
    networks: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    return {
        "Id": cid,
        "Name": name,
        "Image": image,
        "State": {"Running": True, "Status": "running"},
        "Config": {
            "Image": image,
            "Hostname": cid[:12],
            "Env": (
                env
                if env is not None
                else [
                    "PATH=/usr/local/bin:/usr/bin",
                    "GPUSTACK_SERVER_URL=http://server:80",
                    "GPUSTACK_TOKEN=tok-123",
                    "GPUSTACK_RUNTIME_DEPLOY_MIRRORED_NAME=gpustack-worker",
                ]
            ),
            "Cmd": cmd if cmd is not None else ["--worker-ip", "10.0.0.5"],
            "Entrypoint": entrypoint if entrypoint is not None else ["/entrypoint.sh"],
            "Labels": (
                labels
                if labels is not None
                else {"org.opencontainers.image.version": "2.3.0"}
            ),
        },
        "HostConfig": (
            host_config
            if host_config is not None
            else {
                "NetworkMode": "host",
                "AutoRemove": False,
                "RestartPolicy": {"Name": "unless-stopped", "MaximumRetryCount": 0},
                "Binds": ["/var/run/docker.sock:/var/run/docker.sock"],
                "DeviceRequests": [{"Driver": "nvidia", "Count": -1}],
            }
        ),
        "Mounts": (
            mounts
            if mounts is not None
            else [
                {
                    "Type": "bind",
                    "Source": "/var/run/docker.sock",
                    "Destination": "/var/run/docker.sock",
                    "RW": True,
                    "Propagation": "rprivate",
                },
                {
                    "Type": "volume",
                    "Name": "anonvol1234567890",
                    "Source": "/var/lib/docker/volumes/anonvol1234567890/_data",
                    "Destination": "/var/lib/gpustack",
                    "RW": True,
                },
            ]
        ),
        "NetworkSettings": {
            "Networks": (
                networks if networks is not None else {"host": {"IPAMConfig": None}}
            )
        },
    }


def _make_old_image_inspect() -> Dict[str, Any]:
    return {
        "Id": "sha256:oldimage",
        "Config": {
            "Env": ["PATH=/usr/local/bin:/usr/bin", "S6_VERBOSITY=1"],
            "Entrypoint": ["/entrypoint.sh"],
            "Cmd": None,
            "Labels": {"org.opencontainers.image.version": "2.3.0"},
        },
    }


def _make_cfg(tmp_path) -> Config:
    return Config(
        data_dir=str(tmp_path),
        server_url="http://server:80",
        token="tok-123",
        worker_port=10150,
        worker_metrics_port=10151,
    )


class TestContractAndCapabilityProbe:
    def test_three_upgrade_contract_env_names_are_locked(self):
        assert ENV_UPGRADE_PREDECESSOR_ID == "GPUSTACK_UPGRADE_PREDECESSOR_ID"
        assert ENV_UPGRADE_PREDECESSOR_NAME == "GPUSTACK_UPGRADE_PREDECESSOR_NAME"
        assert ENV_UPGRADE_REQUEST_ID == "GPUSTACK_UPGRADE_REQUEST_ID"
        assert UPGRADE_CONTRACT_ENV_NAMES == (
            "GPUSTACK_UPGRADE_PREDECESSOR_ID",
            "GPUSTACK_UPGRADE_PREDECESSOR_NAME",
            "GPUSTACK_UPGRADE_REQUEST_ID",
        )

    def test_probe_mirrored_name_caches_id_and_refreshes_by_id(self, tmp_path):
        cid = "b" * 64
        api = _FakeDockerAPI(containers={cid: _make_worker_inspect(cid=cid)})
        sock = tmp_path / "docker.sock"
        sock.write_text("")
        cfg = _make_cfg(tmp_path)
        probe = DockerSelfProbe(
            cfg=cfg,
            docker_client_factory=lambda: _FakeDockerClient(api),
            env={"GPUSTACK_RUNTIME_DEPLOY_MIRRORED_NAME": "gpustack-worker"},
            argv=["gpustack", "start", "--worker-ip", "10.0.0.5"],
            socket_path=str(sock),
            dockerenv_path=str(tmp_path / "missing"),
        )
        assert probe.detect() == WorkerUpgradeCapability.SELF.value
        assert probe.container_id == cid

        # Rename container after initial probe; refresh must still inspect by ID.
        api.rename(cid, "gpustack-worker-renamed")
        api.calls.clear()
        assert probe.refresh() == WorkerUpgradeCapability.SELF.value
        assert ("inspect_container", cid) in api.calls

    def test_probe_cgroup_fallback_without_mirrored_name(self, tmp_path):
        cid = "c" * 64
        api = _FakeDockerAPI(containers={cid: _make_worker_inspect(cid=cid)})
        sock = tmp_path / "docker.sock"
        sock.write_text("")
        cgroup = tmp_path / "cgroup"
        cgroup.write_text(f"12:memory:/system.slice/docker-{cid}.scope\n")
        dockerenv = tmp_path / ".dockerenv"
        dockerenv.write_text("")
        probe = DockerSelfProbe(
            cfg=_make_cfg(tmp_path),
            docker_client_factory=lambda: _FakeDockerClient(api),
            env={},
            argv=["gpustack", "start", "--worker-ip", "10.0.0.5"],
            socket_path=str(sock),
            cgroup_path=str(cgroup),
            dockerenv_path=str(dockerenv),
        )
        assert probe.detect() == WorkerUpgradeCapability.SELF.value
        assert probe.container_id == cid

    def test_probe_environment_failures_never_raise(self, tmp_path):
        cfg = _make_cfg(tmp_path)
        # Not in Docker.
        probe_host = DockerSelfProbe(
            cfg=cfg,
            env={},
            dockerenv_path=str(tmp_path / "no-dockerenv"),
            cgroup_path=str(tmp_path / "no-cgroup"),
            mountinfo_path=str(tmp_path / "no-mountinfo"),
            socket_path=str(tmp_path / "no-sock"),
        )
        assert probe_host.detect() == WorkerUpgradeCapability.MANUAL_NOT_IN_DOCKER.value

        # Inside Docker without docker.sock.
        dockerenv = tmp_path / ".dockerenv"
        dockerenv.write_text("")
        probe_no_sock = DockerSelfProbe(
            cfg=cfg,
            env={"GPUSTACK_RUNTIME_DEPLOY_MIRRORED_NAME": "gpustack-worker"},
            dockerenv_path=str(dockerenv),
            socket_path=str(tmp_path / "missing.sock"),
        )
        assert (
            probe_no_sock.detect()
            == WorkerUpgradeCapability.MANUAL_NO_DOCKER_SOCKET.value
        )

        # Inspect raises arbitrary runtime error -> manual_inspect_failed, never raises.
        sock = tmp_path / "docker.sock"
        sock.write_text("")
        probe_err = DockerSelfProbe(
            cfg=cfg,
            docker_client_factory=lambda: (_ for _ in ()).throw(RuntimeError("boom")),
            env={"GPUSTACK_RUNTIME_DEPLOY_MIRRORED_NAME": "gpustack-worker"},
            dockerenv_path=str(dockerenv),
            socket_path=str(sock),
        )
        assert probe_err.detect() == WorkerUpgradeCapability.MANUAL_INSPECT_FAILED.value

    @pytest.mark.parametrize(
        "override,expected",
        [
            (
                {"labels": {"com.docker.compose.project": "stack"}},
                WorkerUpgradeCapability.MANUAL_COMPOSE.value,
            ),
            (
                {"labels": {"com.docker.swarm.service.name": "svc"}},
                WorkerUpgradeCapability.MANUAL_SWARM.value,
            ),
            (
                {
                    "host_config": {
                        "NetworkMode": "host",
                        "AutoRemove": True,
                        "RestartPolicy": {"Name": ""},
                    }
                },
                WorkerUpgradeCapability.MANUAL_AUTO_REMOVE.value,
            ),
            (
                {
                    "host_config": {
                        "NetworkMode": "bridge",
                        "AutoRemove": False,
                        "PortBindings": {"10150/tcp": [{"HostPort": "10150"}]},
                        "RestartPolicy": {"Name": "always"},
                    }
                },
                WorkerUpgradeCapability.MANUAL_BRIDGE_PUBLISHED_PORT.value,
            ),
            (
                {
                    "networks": {
                        "custom": {"IPAMConfig": {"IPv4Address": "172.20.0.10"}}
                    }
                },
                WorkerUpgradeCapability.MANUAL_STATIC_IP.value,
            ),
            (
                {"networks": {"net1": {}, "net2": {}}},
                WorkerUpgradeCapability.MANUAL_STATIC_IP.value,
            ),
        ],
    )
    def test_probe_safety_gates(self, tmp_path, override, expected):
        cid = "d" * 64
        api = _FakeDockerAPI(
            containers={cid: _make_worker_inspect(cid=cid, **override)}
        )
        sock = tmp_path / "docker.sock"
        sock.write_text("")
        probe = DockerSelfProbe(
            cfg=_make_cfg(tmp_path),
            docker_client_factory=lambda: _FakeDockerClient(api),
            env={"GPUSTACK_RUNTIME_DEPLOY_MIRRORED_NAME": "gpustack-worker"},
            argv=["gpustack", "start", "--worker-ip", "10.0.0.5"],
            socket_path=str(sock),
        )
        assert probe.detect() == expected


class TestContainerRebuild:
    def test_config_subtraction_mounts_and_three_envs(self):
        cid = "e" * 64
        old_inspect = _make_worker_inspect(
            cid=cid,
            env=[
                "PATH=/usr/local/bin:/usr/bin",  # image default -> subtracted
                "S6_VERBOSITY=2",  # user override of image default -> kept
                "GPUSTACK_SERVER_URL=http://server:80",
                "GPUSTACK_UPGRADE_PREDECESSOR_ID=stale-id",  # stripped & replaced
            ],
            labels={
                "org.opencontainers.image.version": "2.3.0",  # image default -> subtracted
                "team": "ml",  # user label -> kept
            },
        )
        old_image = _make_old_image_inspect()
        saved_rp = {"Name": "unless-stopped", "MaximumRetryCount": 0}

        kwargs = build_upgraded_container_create_kwargs(
            old_inspect,
            old_image,
            target_image="gpustack/gpustack:v2.4.0",
            new_name="gpustack-worker-new-100",
            request_id="req-42",
            restart_policy=saved_rp,
        )
        assert kwargs["name"] == "gpustack-worker-new-100"
        cfg = kwargs["config"]
        assert cfg["Image"] == "gpustack/gpustack:v2.4.0"

        # Old image defaults subtracted; user overrides & 3 contract envs present.
        assert "PATH=/usr/local/bin:/usr/bin" not in cfg["Env"]
        assert "S6_VERBOSITY=2" in cfg["Env"]
        assert "GPUSTACK_SERVER_URL=http://server:80" in cfg["Env"]
        assert f"{ENV_UPGRADE_PREDECESSOR_ID}={cid}" in cfg["Env"]
        assert f"{ENV_UPGRADE_PREDECESSOR_NAME}=gpustack-worker" in cfg["Env"]
        assert f"{ENV_UPGRADE_REQUEST_ID}=req-42" in cfg["Env"]
        assert "GPUSTACK_UPGRADE_PREDECESSOR_ID=stale-id" not in cfg["Env"]

        # Entrypoint identical to old image -> dropped; Cmd differs -> kept.
        assert "Entrypoint" not in cfg
        assert cfg["Cmd"] == ["--worker-ip", "10.0.0.5"]
        # Only user label kept; old image OCI label subtracted.
        assert cfg["Labels"] == {"team": "ml"}
        # HostConfig preserved including GPU DeviceRequests and saved RestartPolicy.
        hc = cfg["HostConfig"]
        assert hc["RestartPolicy"] == saved_rp
        assert hc["DeviceRequests"] == [{"Driver": "nvidia", "Count": -1}]
        # Anonymous volume preserved by volume name; docker.sock bind not duplicated.
        mounts = hc["Mounts"]
        assert len(mounts) == 1
        assert mounts[0] == {
            "Type": "volume",
            "Source": "anonvol1234567890",
            "Target": "/var/lib/gpustack",
            "ReadOnly": False,
        }
        # Host network omits Hostname to avoid Docker API conflict.
        assert "Hostname" not in cfg


class TestDockerUpgradeManager:
    def _make_manager(self, tmp_path, api, cid, *, clock_step=5.0, stop_event=None):
        sock = tmp_path / "docker.sock"
        sock.write_text("")
        cfg = _make_cfg(tmp_path)
        probe = DockerSelfProbe(
            cfg=cfg,
            docker_client_factory=lambda: _FakeDockerClient(api),
            env={"GPUSTACK_RUNTIME_DEPLOY_MIRRORED_NAME": "gpustack-worker"},
            argv=["gpustack", "start", "--worker-ip", "10.0.0.5"],
            socket_path=str(sock),
        )
        assert probe.detect() == WorkerUpgradeCapability.SELF.value

        clock = {"t": 0.0}

        def monotonic():
            return clock["t"]

        def fake_sleep(dt):
            clock["t"] += max(dt, clock_step)

        mgr = DockerUpgradeManager(
            cfg=cfg,
            probe=probe,
            docker_client_factory=lambda: _FakeDockerClient(api),
            stop_event=stop_event or threading.Event(),
            observe_seconds=10.0,
            observe_poll_seconds=5.0,
            takeover_wait_seconds=300.0,
            takeover_poll_seconds=50.0,
            sleep_fn=fake_sleep,
            monotonic_fn=monotonic,
            wall_time_fn=lambda: 1700000000.0,
        )
        return mgr, clock

    def test_prepull_pulls_only_when_missing_and_reports_source(self, tmp_path):
        cid = "1" * 64
        api = _FakeDockerAPI(containers={cid: _make_worker_inspect(cid=cid)})
        mgr, _ = self._make_manager(tmp_path, api, cid)

        mgr.execute_prepull("req-p1", "gpustack/gpustack:v2.4.0")
        rep = mgr.peek_pending_report()
        assert rep is not None
        assert rep.phase == "prepulled"
        assert rep.source == "registry"
        assert api.pulled_images == ["gpustack/gpustack:v2.4.0"]
        mgr.ack_report_sent(rep)

        # Second call with image already present locally does not pull again.
        mgr.execute_prepull("req-p2", "gpustack/gpustack:v2.4.0")
        assert api.pulled_images == ["gpustack/gpustack:v2.4.0"]
        rep2 = mgr.peek_pending_report()
        assert rep2 is not None and rep2.phase == "prepulled"

    def test_prepull_failure_reports_pull_failed_without_touching_worker(
        self, tmp_path
    ):
        cid = "2" * 64
        api = _FakeDockerAPI(containers={cid: _make_worker_inspect(cid=cid)})
        api.fail_pull = True
        mgr, _ = self._make_manager(tmp_path, api, cid)

        mgr.execute_prepull("req-pf", "gpustack/gpustack:bad")
        rep = mgr.peek_pending_report()
        assert rep is not None
        assert rep.phase == "failed"
        assert rep.reason == "pull_failed"
        assert "manifest unknown" in (rep.message or "")
        # Old worker restart policy and state untouched.
        assert (
            api.containers_by_id[cid]["HostConfig"]["RestartPolicy"]["Name"]
            == "unless-stopped"
        )

    def test_switch_exits_within_10s_removes_new_and_restores_restart_policy(
        self, tmp_path
    ):
        cid = "3" * 64
        api = _FakeDockerAPI(
            containers={cid: _make_worker_inspect(cid=cid)},
            images={"gpustack/gpustack:v2.4.0": {"Id": "sha256:new", "Config": {}}},
        )
        orig_create = api.create_container_from_config

        def create_and_fail_fast(config, name=None, platform=None):
            res = orig_create(config, name=name, platform=platform)
            new_id = res["Id"]
            api.logs_by_id[new_id] = b"fatal: bad config"

            def exit_on_inspect(info):
                info["State"] = {"Running": False, "Status": "exited"}

            api.inspect_hooks[new_id] = exit_on_inspect
            return res

        api.create_container_from_config = create_and_fail_fast
        mgr, _ = self._make_manager(tmp_path, api, cid)
        mgr.execute_switch("req-s1", "gpustack/gpustack:v2.4.0")

        rep = mgr.peek_pending_report()
        assert rep is not None
        assert rep.phase == "failed"
        assert "fatal: bad config" in (rep.message or "")
        # Only old container remains; its restart policy is restored.
        assert list(api.containers_by_id.keys()) == [cid]
        assert api.containers_by_id[cid]["HostConfig"]["RestartPolicy"] == {
            "Name": "unless-stopped",
            "MaximumRetryCount": 0,
        }
        # Verify update --restart=no happened before start.
        call_names = [c[0] for c in api.calls]
        assert call_names.index("update_container") < call_names.index("start")

    def test_switch_5min_no_takeover_tears_down_new_and_restores_policy(self, tmp_path):
        cid = "4" * 64
        api = _FakeDockerAPI(
            containers={cid: _make_worker_inspect(cid=cid)},
            images={"gpustack/gpustack:v2.4.0": {"Id": "sha256:new", "Config": {}}},
        )
        mgr, _ = self._make_manager(tmp_path, api, cid)
        mgr.execute_switch("req-s2", "gpustack/gpustack:v2.4.0")

        # First report: switching (after 10 s); second report: failed(timeout) after 5 min.
        r1 = mgr.peek_pending_report()
        assert r1 is not None and r1.phase == "switching"
        mgr.ack_report_sent(r1)
        r2 = mgr.peek_pending_report()
        assert r2 is not None and r2.phase == "failed" and r2.reason == "timeout"
        assert list(api.containers_by_id.keys()) == [cid]
        assert (
            api.containers_by_id[cid]["HostConfig"]["RestartPolicy"]["Name"]
            == "unless-stopped"
        )

    def test_switch_stop_event_means_takeover_succeeded(self, tmp_path):
        cid = "5" * 64
        api = _FakeDockerAPI(
            containers={cid: _make_worker_inspect(cid=cid)},
            images={"gpustack/gpustack:v2.4.0": {"Id": "sha256:new", "Config": {}}},
        )
        stop_ev = threading.Event()
        mgr, clock = self._make_manager(tmp_path, api, cid, stop_event=stop_ev)

        orig_sleep = mgr._sleep

        def sleep_and_takeover(dt):
            orig_sleep(dt)
            if clock["t"] >= 15.0:
                stop_ev.set()

        mgr._sleep = sleep_and_takeover
        mgr.execute_switch("req-s3", "gpustack/gpustack:v2.4.0")

        # Reported switching, did NOT remove new container or report failure.
        r1 = mgr.peek_pending_report()
        assert r1 is not None and r1.phase == "switching"
        mgr.ack_report_sent(r1)
        assert mgr.peek_pending_report() is None
        assert len(api.containers_by_id) == 2


class TestPrerunTakeoverAndRollback:
    def test_prerun_takeover_order_stop_probe_rename_marker_lock(self, tmp_path):
        pred_id = "f" * 64
        self_id = "9" * 64
        api = _FakeDockerAPI(
            containers={
                pred_id: _make_worker_inspect(cid=pred_id, name="/gpustack-worker"),
                self_id: _make_worker_inspect(
                    cid=self_id,
                    name="/gpustack-worker-new-100",
                    env=[
                        f"{ENV_UPGRADE_PREDECESSOR_ID}={pred_id}",
                        f"{ENV_UPGRADE_PREDECESSOR_NAME}=gpustack-worker",
                        f"{ENV_UPGRADE_REQUEST_ID}=req-takeover",
                    ],
                ),
            }
        )
        events: List[str] = []
        orig_stop = api.stop
        orig_rename = api.rename

        def tracked_stop(ref, timeout=10):
            events.append(f"stop:{timeout}")
            return orig_stop(ref, timeout=timeout)

        def tracked_rename(ref, new_name):
            events.append(f"rename:{new_name}")
            return orig_rename(ref, new_name)

        api.stop = tracked_stop
        api.rename = tracked_rename

        def fake_port_probe(ports):
            events.append(f"probe:{list(ports)}")
            return None

        cfg = _make_cfg(tmp_path)
        marker = maybe_run_upgrade_takeover(
            cfg,
            docker_client_factory=lambda: _FakeDockerClient(api),
            port_prober=fake_port_probe,
            env={
                ENV_UPGRADE_PREDECESSOR_ID: pred_id,
                ENV_UPGRADE_PREDECESSOR_NAME: "gpustack-worker",
                ENV_UPGRADE_REQUEST_ID: "req-takeover",
            },
            wall_time_fn=lambda: 1700000123.0,
        )
        assert marker is not None
        assert events == [
            "stop:60",
            "probe:[10150, 10151]",
            "rename:gpustack-worker-prev-1700000123",
            "rename:gpustack-worker",
        ]
        assert (
            api.containers_by_id[pred_id]["Name"] == "/gpustack-worker-prev-1700000123"
        )
        assert api.containers_by_id[self_id]["Name"] == "/gpustack-worker"
        saved = read_json_marker(takeover_marker_path(cfg.data_dir))
        assert saved is not None
        assert saved["request_id"] == "req-takeover"
        assert saved["prev_name"] == "gpustack-worker-prev-1700000123"
        assert saved["restart_count"] == 0

    def test_prerun_port_in_use_restarts_prev_and_writes_rollback_marker(
        self, tmp_path
    ):
        pred_id = "f" * 64
        self_id = "9" * 64
        api = _FakeDockerAPI(
            containers={
                pred_id: _make_worker_inspect(
                    cid=pred_id,
                    name="/gpustack-worker",
                    host_config={
                        "NetworkMode": "host",
                        "RestartPolicy": {"Name": "no"},
                    },
                ),
                self_id: _make_worker_inspect(
                    cid=self_id,
                    name="/gpustack-worker-new-100",
                    env=[f"{ENV_UPGRADE_PREDECESSOR_ID}={pred_id}"],
                ),
            }
        )
        cfg = _make_cfg(tmp_path)
        with pytest.raises(UpgradePortInUseError):
            maybe_run_upgrade_takeover(
                cfg,
                docker_client_factory=lambda: _FakeDockerClient(api),
                port_prober=lambda ports: 10150,
                env={
                    ENV_UPGRADE_PREDECESSOR_ID: pred_id,
                    ENV_UPGRADE_PREDECESSOR_NAME: "gpustack-worker",
                    ENV_UPGRADE_REQUEST_ID: "req-port",
                },
            )
        # Predecessor was restarted with restored restart policy; rollback marker written.
        assert api.containers_by_id[pred_id]["State"]["Running"] is True
        assert (
            api.containers_by_id[pred_id]["HostConfig"]["RestartPolicy"]["Name"]
            == "unless-stopped"
        )
        rb = read_json_marker(rollback_marker_path(cfg.data_dir))
        assert rb is not None
        assert rb["reason"] == "port_in_use"
        assert rb["request_id"] == "req-port"

    def test_worker_token_lock_conflict_fails_without_rollback(self, tmp_path):
        cfg = _make_cfg(tmp_path)
        held_fd = acquire_worker_token_lock(cfg.data_dir)
        try:
            with pytest.raises(WorkerTokenLockError):
                acquire_worker_token_lock(cfg.data_dir)
        finally:
            release_worker_token_lock(held_fd)
        # No rollback marker written on lock conflict.
        assert read_json_marker(rollback_marker_path(cfg.data_dir)) is None

    def test_registration_failure_10min_triggers_rollback_and_prev_reports(
        self, tmp_path
    ):
        pred_id = "a" * 64
        self_id = "b" * 64
        api = _FakeDockerAPI(
            containers={
                pred_id: _make_worker_inspect(
                    cid=pred_id,
                    name="/gpustack-worker-prev-100",
                    host_config={
                        "NetworkMode": "host",
                        "RestartPolicy": {"Name": "no"},
                    },
                ),
                self_id: _make_worker_inspect(cid=self_id, name="/gpustack-worker"),
            }
        )
        api.containers_by_id[pred_id]["State"] = {"Running": False, "Status": "exited"}
        cfg = _make_cfg(tmp_path)
        marker = {
            "request_id": "req-reg",
            "predecessor_id": pred_id,
            "predecessor_name": "gpustack-worker",
            "self_id": self_id,
            "prev_name": "gpustack-worker-prev-100",
            "prev_restart_policy": {"Name": "unless-stopped", "MaximumRetryCount": 0},
            "started_at": 1000.0,
            "restart_count": 0,
            "booted": True,
        }
        write_json_marker(takeover_marker_path(cfg.data_dir), marker)
        assert not should_rollback_registration_failure(marker, now=1599.0)
        assert should_rollback_registration_failure(marker, now=1600.0)

        perform_rollback_to_predecessor(
            cfg,
            marker,
            reason="rolled_back",
            message="registration failed for 10m",
            docker_client_factory=lambda: _FakeDockerClient(api),
            wall_time_fn=lambda: 1600.0,
        )
        assert api.containers_by_id[self_id]["Name"] == "/gpustack-worker-failed-1600"
        assert api.containers_by_id[self_id]["State"]["Running"] is False
        assert api.containers_by_id[pred_id]["Name"] == "/gpustack-worker"
        assert api.containers_by_id[pred_id]["State"]["Running"] is True
        assert (
            api.containers_by_id[pred_id]["HostConfig"]["RestartPolicy"]["Name"]
            == "unless-stopped"
        )

        # When prev boots, DockerUpgradeManager loads rollback marker and queues failed(rolled_back).
        probe = DockerSelfProbe(cfg=cfg)
        mgr = DockerUpgradeManager(cfg=cfg, probe=probe)
        rep = mgr.peek_pending_report()
        assert rep is not None
        assert rep.request_id == "req-reg"
        assert rep.phase == "failed"
        assert rep.reason == "rolled_back"
        mgr.ack_report_sent(rep)
        assert read_json_marker(rollback_marker_path(cfg.data_dir)) is None

    def test_crashloop_3_restarts_in_10min_triggers_rollback_but_past_10min_does_not(
        self, tmp_path
    ):
        pred_id = "a" * 64
        self_id = "b" * 64
        api = _FakeDockerAPI(
            containers={
                pred_id: _make_worker_inspect(
                    cid=pred_id,
                    name="/gpustack-worker-prev-100",
                    host_config={
                        "NetworkMode": "host",
                        "RestartPolicy": {"Name": "no"},
                    },
                ),
                self_id: _make_worker_inspect(cid=self_id, name="/gpustack-worker"),
            }
        )
        api.containers_by_id[pred_id]["State"] = {"Running": False, "Status": "exited"}
        cfg = _make_cfg(tmp_path)
        write_json_marker(
            takeover_marker_path(cfg.data_dir),
            {
                "request_id": "req-cl",
                "predecessor_id": pred_id,
                "predecessor_name": "gpustack-worker",
                "self_id": self_id,
                "prev_name": "gpustack-worker-prev-100",
                "prev_restart_policy": {"Name": "always", "MaximumRetryCount": 0},
                "started_at": 1000.0,
                "restart_count": 0,
                "booted": False,
                "synced": True,
            },
        )
        # First boot marks booted=True (restart_count=0); next two restarts stay alive; 3rd rolls back.
        record_worker_start_and_check_crashloop(cfg, wall_time_fn=lambda: 1010.0)
        record_worker_start_and_check_crashloop(cfg, wall_time_fn=lambda: 1050.0)
        record_worker_start_and_check_crashloop(cfg, wall_time_fn=lambda: 1100.0)
        with pytest.raises(UpgradeRollbackError):
            record_worker_start_and_check_crashloop(
                cfg,
                docker_client_factory=lambda: _FakeDockerClient(api),
                wall_time_fn=lambda: 1200.0,
            )
        assert api.containers_by_id[pred_id]["State"]["Running"] is True

        # Past 10 min window: does NOT roll back even if marker exists.
        write_json_marker(
            takeover_marker_path(cfg.data_dir),
            {
                "request_id": "req-late",
                "predecessor_id": pred_id,
                "predecessor_name": "gpustack-worker",
                "self_id": self_id,
                "started_at": 1000.0,
                "restart_count": 2,
                "booted": True,
                "synced": True,
            },
        )
        res = record_worker_start_and_check_crashloop(cfg, wall_time_fn=lambda: 1700.0)
        assert res is None
        assert read_json_marker(takeover_marker_path(cfg.data_dir)) is None


class TestPrevCleanupAndOneShotCLI:
    def test_7_day_cleanup_deletes_only_contract_matching_stopped_containers(self):
        now = 2_000_000_000.0
        old_ts = int(now - PREV_RETENTION_SECONDS - 60)
        recent_ts = int(now - 3600)
        api = _FakeDockerAPI(
            containers={
                "old_prev": {
                    "Id": "old_prev",
                    "Name": f"/gpustack-worker-prev-{old_ts}",
                    "State": {"Running": False, "Status": "exited"},
                    "Created": old_ts,
                },
                "recent_prev": {
                    "Id": "recent_prev",
                    "Name": f"/gpustack-worker-prev-{recent_ts}",
                    "State": {"Running": False, "Status": "exited"},
                    "Created": recent_ts,
                },
                "running_prev": {
                    "Id": "running_prev",
                    "Name": f"/gpustack-worker-prev-{old_ts - 10}",
                    "State": {"Running": True, "Status": "running"},
                    "Created": old_ts - 10,
                },
                "unrelated_prev": {
                    "Id": "unrelated_prev",
                    "Name": f"/other-service-prev-{old_ts}",
                    "State": {"Running": False, "Status": "exited"},
                    "Created": old_ts,
                },
            }
        )
        removed = cleanup_expired_prev_containers(
            _FakeDockerClient(api),
            self_container_name="gpustack-worker",
            now=now,
        )
        assert removed == [f"gpustack-worker-prev-{old_ts}"]
        assert "old_prev" not in api.containers_by_id
        assert "recent_prev" in api.containers_by_id
        assert "running_prev" in api.containers_by_id
        assert "unrelated_prev" in api.containers_by_id

    def test_one_shot_cli_uses_shared_rebuild_and_preserves_mounts(self):
        old_id = "7" * 64
        api = _FakeDockerAPI(
            containers={old_id: _make_worker_inspect(cid=old_id)},
            images={"gpustack/gpustack:v2.3.0": _make_old_image_inspect()},
        )
        result = upgrade_docker_worker(
            "gpustack-worker",
            target_image="gpustack/gpustack:v2.4.0",
            docker_client_factory=lambda: _FakeDockerClient(api),
            wall_time_fn=lambda: 1700000555.0,
        )
        assert result["new_name"] == "gpustack-worker"
        assert result["prev_name"] == "gpustack-worker-prev-1700000555"
        assert (
            api.containers_by_id[old_id]["Name"] == "/gpustack-worker-prev-1700000555"
        )
        assert api.containers_by_id[old_id]["State"]["Running"] is False
        assert api.containers_by_id[old_id]["HostConfig"]["RestartPolicy"] == {
            "Name": "no"
        }

        new_info = api.containers_by_id[result["new_id"]]
        assert new_info["Name"] == "/gpustack-worker"
        assert new_info["State"]["Running"] is True
        assert new_info["Config"]["Image"] == "gpustack/gpustack:v2.4.0"
        assert f"{ENV_UPGRADE_PREDECESSOR_ID}={old_id}" in new_info["Config"]["Env"]
        assert (
            f"{ENV_UPGRADE_PREDECESSOR_NAME}=gpustack-worker"
            in new_info["Config"]["Env"]
        )
        assert f"{ENV_UPGRADE_REQUEST_ID}=" in new_info["Config"]["Env"]
        assert "PATH=/usr/local/bin:/usr/bin" not in new_info["Config"]["Env"]
        assert new_info["HostConfig"]["RestartPolicy"]["Name"] == "unless-stopped"
        assert new_info["HostConfig"]["Mounts"][0]["Source"] == "anonvol1234567890"

    def test_one_shot_cli_rolls_back_prev_if_start_fails(self):
        old_id = "8" * 64
        api = _FakeDockerAPI(
            containers={old_id: _make_worker_inspect(cid=old_id)},
            images={"gpustack/gpustack:v2.3.0": _make_old_image_inspect()},
        )
        # Fail only the first start (the new container); allow rollback start of old_id.
        orig_start = api.start
        started_once = {"flag": False}

        def fail_new_start(ref):
            if not started_once["flag"]:
                started_once["flag"] = True
                raise RuntimeError("boom on start")
            return orig_start(ref)

        api.start = fail_new_start

        with pytest.raises(RuntimeError, match="boom on start"):
            upgrade_docker_worker(
                "gpustack-worker",
                target_image="gpustack/gpustack:v2.4.0",
                docker_client_factory=lambda: _FakeDockerClient(api),
                wall_time_fn=lambda: 1700000666.0,
            )
        assert list(api.containers_by_id.keys()) == [old_id]
        assert api.containers_by_id[old_id]["Name"] == "/gpustack-worker"
        assert api.containers_by_id[old_id]["State"]["Running"] is True
        assert (
            api.containers_by_id[old_id]["HostConfig"]["RestartPolicy"]["Name"]
            == "unless-stopped"
        )
