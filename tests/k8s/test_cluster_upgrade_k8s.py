"""Unit tests for server-side K8s upgrade helpers and in-cluster upgrade-helper CLI."""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

from kubernetes import client as sync_k8s_client
from kubernetes_asyncio.client.exceptions import ApiException as AsyncApiException
import pytest

from gpustack.k8s.chart import chart_available
from gpustack.k8s.manifest_template import TemplateConfig
from gpustack.k8s.upgrade import (
    UPGRADE_HELPER_LABEL,
    UPGRADE_PREPULL_LABEL,
    UPGRADE_RUN_ID_LABEL,
    apply_manifest_via_bootstrap_pod,
    build_helper_pod_manifest,
    job_doc_to_bootstrap_pod,
    probe_k8s_cluster_upgrade_info,
    upsert_bootstrap_rbac,
    verify_prepull_pods_ready,
)
from gpustack.k8s.upgrade_helper import (
    PREPULL_RETRIED_ANNOTATION,
    UpgradeHelperRunner,
    build_prepull_daemonset,
    compute_worker_ds_template_digest,
    is_worker_daemonset_name,
    prepull_daemonset_name,
)
from gpustack.schemas.clusters import ImageCredential, K8sOptions
from gpustack_runtime.detector import ManufacturerEnum


def _make_worker_ds(
    name: str = "gpustack-worker-nvidia",
    namespace: str = "gpustack-system",
    image: str = "gpustack/gpustack:v2.3.1",
    update_strategy: str = "OnDelete",
):
    return {
        "metadata": {"name": name, "namespace": namespace},
        "spec": {
            "updateStrategy": {"type": update_strategy},
            "template": {
                "metadata": {"labels": {"app": name}},
                "spec": {
                    "hostNetwork": True,
                    "hostIPC": True,
                    "runtimeClassName": "nvidia",
                    "nodeSelector": {
                        "feature.node.kubernetes.io/pci-10de.present": "true"
                    },
                    "tolerations": [
                        {
                            "key": "nvidia.com/gpu",
                            "operator": "Exists",
                            "effect": "NoSchedule",
                        }
                    ],
                    "imagePullSecrets": [{"name": "gpustack-image-pull-secret-0"}],
                    "affinity": {
                        "nodeAffinity": {
                            "requiredDuringSchedulingIgnoredDuringExecution": {
                                "nodeSelectorTerms": [
                                    {
                                        "matchExpressions": [
                                            {
                                                "key": "zone",
                                                "operator": "In",
                                                "values": ["a"],
                                            }
                                        ]
                                    }
                                ]
                            }
                        },
                        "podAntiAffinity": {
                            "requiredDuringSchedulingIgnoredDuringExecution": [
                                {
                                    "topologyKey": "kubernetes.io/hostname",
                                    "labelSelector": {
                                        "matchLabels": {
                                            "app.kubernetes.io/component": "worker"
                                        }
                                    },
                                }
                            ]
                        },
                    },
                    "volumes": [
                        {
                            "name": "gpustack-data-dir",
                            "hostPath": {"path": "/var/lib/gpustack"},
                        }
                    ],
                    "containers": [
                        {
                            "name": "gpustack-worker",
                            "image": image,
                            "imagePullPolicy": "Always",
                            "resources": {"limits": {"nvidia.com/gpu": "1"}},
                        }
                    ],
                },
            },
        },
    }


def test_helper_pod_manifest_payload():
    pod = build_helper_pod_manifest(
        namespace="gpustack-system",
        cluster_id=7,
        run_id=42,
        target_image="registry.io/gpustack/gpustack:v2.4.0",
        server_url="http://server:30080",
        node_name="gpu-node-1",
        image_pull_secrets=["gpustack-image-pull-secret-0"],
    )
    assert pod["kind"] == "Pod"
    assert pod["metadata"]["labels"][UPGRADE_HELPER_LABEL] == "true"
    assert pod["metadata"]["labels"][UPGRADE_RUN_ID_LABEL] == "42"
    spec = pod["spec"]
    assert spec["serviceAccountName"] == "gpustack-bootstrap"
    assert spec["restartPolicy"] == "Never"
    assert spec["nodeName"] == "gpu-node-1"
    assert "activeDeadlineSeconds" not in spec
    assert spec["imagePullSecrets"] == [{"name": "gpustack-image-pull-secret-0"}]
    container = spec["containers"][0]
    assert container["image"] == "registry.io/gpustack/gpustack:v2.4.0"
    assert container["command"] == ["gpustack", "upgrade-helper"]
    env = {e["name"]: e["value"] for e in container["env"]}
    assert env == {
        "GPUSTACK_SERVER_URL": "http://server:30080",
        "GPUSTACK_CLUSTER_ID": "7",
        "GPUSTACK_UPGRADE_RUN_ID": "42",
    }
    assert container["envFrom"] == [
        {"secretRef": {"name": "registration-token", "optional": False}}
    ]


def test_prepull_daemonset_payload_and_naming():
    worker_ds = _make_worker_ds("gpustack-worker-nvidia")
    prepull = build_prepull_daemonset(
        worker_ds,
        target_image="gpustack/gpustack:v2.4.0",
        run_id=9,
    )
    name = prepull["metadata"]["name"]
    assert name == "gpustack-prepull-nvidia"
    assert not is_worker_daemonset_name(name)
    assert prepull_daemonset_name("gpustack-worker") == "gpustack-prepull"
    assert prepull["metadata"]["labels"][UPGRADE_PREPULL_LABEL] == "true"

    pod_spec = prepull["spec"]["template"]["spec"]
    assert pod_spec["hostNetwork"] is False
    assert pod_spec["hostIPC"] is False
    assert "runtimeClassName" not in pod_spec
    assert "volumes" not in pod_spec
    assert pod_spec["nodeSelector"] == {
        "feature.node.kubernetes.io/pci-10de.present": "true"
    }
    assert pod_spec["tolerations"] == [
        {"key": "nvidia.com/gpu", "operator": "Exists", "effect": "NoSchedule"}
    ]
    assert pod_spec["imagePullSecrets"] == [{"name": "gpustack-image-pull-secret-0"}]
    # Worker component anti-affinity is stripped while nodeAffinity is preserved.
    assert "nodeAffinity" in pod_spec["affinity"]
    assert "podAntiAffinity" not in pod_spec["affinity"]

    container = pod_spec["containers"][0]
    assert container["image"] == "gpustack/gpustack:v2.4.0"
    assert container["imagePullPolicy"] == "Always"
    assert container["command"] == ["tail", "-f", "/dev/null"]
    assert container["resources"] == {}


@pytest.mark.asyncio
async def test_upsert_bootstrap_rbac_treats_403_and_409_as_existing(monkeypatch):
    core_api = SimpleNamespace(
        create_namespaced_service_account=AsyncMock(
            side_effect=AsyncApiException(status=403, reason="Forbidden")
        )
    )
    rbac_api = SimpleNamespace(
        create_cluster_role_binding=AsyncMock(
            side_effect=AsyncApiException(status=409, reason="Conflict")
        )
    )
    monkeypatch.setattr("gpustack.k8s.upgrade.k8s_client.CoreV1Api", lambda _: core_api)
    monkeypatch.setattr(
        "gpustack.k8s.upgrade.k8s_client.RbacAuthorizationV1Api", lambda _: rbac_api
    )

    await upsert_bootstrap_rbac(MagicMock(), "gpustack-system")
    core_api.create_namespaced_service_account.assert_awaited_once()
    rbac_api.create_cluster_role_binding.assert_awaited_once()


@pytest.mark.skipif(not chart_available(), reason="packaged chart unavailable")
@pytest.mark.asyncio
async def test_apply_manifest_via_bootstrap_pod_skips_existing_ns_and_runs_pod(
    monkeypatch,
):
    created_pods = []
    replaced_cms = []
    core_api = SimpleNamespace(
        create_namespace=AsyncMock(
            side_effect=AsyncApiException(status=409, reason="AlreadyExists")
        ),
        create_namespaced_secret=AsyncMock(
            side_effect=AsyncApiException(status=409, reason="AlreadyExists")
        ),
        replace_namespaced_secret=AsyncMock(return_value=None),
        create_namespaced_config_map=AsyncMock(
            side_effect=AsyncApiException(status=409, reason="AlreadyExists")
        ),
        replace_namespaced_config_map=AsyncMock(
            side_effect=lambda name, namespace, body: replaced_cms.append(name)
        ),
        create_namespaced_service_account=AsyncMock(
            side_effect=AsyncApiException(status=403, reason="Forbidden")
        ),
        create_namespaced_pod=AsyncMock(
            side_effect=lambda namespace, body: (
                created_pods.append(body)
                or SimpleNamespace(
                    metadata=SimpleNamespace(name=body["metadata"]["name"])
                )
            )
        ),
    )
    rbac_api = SimpleNamespace(
        create_cluster_role_binding=AsyncMock(
            side_effect=AsyncApiException(status=403, reason="Forbidden")
        )
    )
    monkeypatch.setattr("gpustack.k8s.upgrade.k8s_client.CoreV1Api", lambda _: core_api)
    monkeypatch.setattr(
        "gpustack.k8s.upgrade.k8s_client.RbacAuthorizationV1Api", lambda _: rbac_api
    )

    cfg = TemplateConfig(
        token="tok",
        server_url="http://server:30080",
        image="gpustack/gpustack:v2.4.0",
        env={"GPUSTACK_TOKEN": "tok"},
        args=[],
        runtimes=[ManufacturerEnum.NVIDIA],
        cpu_worker_enabled=True,
        worker_upgrade_enabled=True,
        k8s_options=K8sOptions(
            image_credentials=[
                ImageCredential(registry="docker.io", username="u", password="p")
            ]
        ),
    )
    result = await apply_manifest_via_bootstrap_pod(MagicMock(), cfg)
    assert result.pod_name.startswith("gpustack-bootstrap-")
    assert result.desired_revision
    assert "gpustack-bootstrap" in replaced_cms
    assert len(created_pods) == 1
    assert created_pods[0]["kind"] == "Pod"
    assert created_pods[0]["spec"]["serviceAccountName"] == "gpustack-bootstrap"
    assert created_pods[0]["spec"]["restartPolicy"] == "Never"


@pytest.mark.asyncio
async def test_verify_prepull_pods_ready(monkeypatch):
    pods = [
        SimpleNamespace(
            spec=SimpleNamespace(node_name="node-1"),
            status=SimpleNamespace(
                phase="Running",
                container_statuses=[SimpleNamespace(ready=True, state=None)],
            ),
        ),
        SimpleNamespace(
            spec=SimpleNamespace(node_name="node-2"),
            status=SimpleNamespace(phase="Pending", container_statuses=[]),
        ),
    ]
    core_api = SimpleNamespace(
        list_namespaced_pod=AsyncMock(return_value=SimpleNamespace(items=pods))
    )
    monkeypatch.setattr("gpustack.k8s.upgrade.k8s_client.CoreV1Api", lambda _: core_api)

    ok, ready, desired = await verify_prepull_pods_ready(
        MagicMock(), "gpustack-system", 1, ["node-1", "node-2"]
    )
    assert (ok, ready, desired) == (False, 1, 2)

    ok2, ready2, desired2 = await verify_prepull_pods_ready(
        MagicMock(), "gpustack-system", 1, ["node-1"]
    )
    assert (ok2, ready2, desired2) == (True, 1, 1)


@pytest.mark.asyncio
async def test_probe_k8s_cluster_upgrade_info_reads_bootstrap_values(monkeypatch):
    async def read_cm(name, namespace):
        if name == "gpustack-applied-revision":
            return SimpleNamespace(data={"appliedRevision": "rev123"})
        if name == "gpustack-bootstrap":
            return SimpleNamespace(
                data={
                    "values.yaml": (
                        "worker:\n"
                        "  gpuVendors:\n"
                        "    - nvidia\n"
                        "  cpuEnabled: false\n"
                        "  serverURL: http://srv:30080\n"
                    )
                }
            )
        raise AsyncApiException(status=404)

    class _FakeClientCtx:
        async def __aenter__(self):
            return MagicMock()

        async def __aexit__(self, *args):
            return False

    monkeypatch.setattr(
        "gpustack.k8s.upgrade.get_k8s_client", lambda **kwargs: _FakeClientCtx()
    )
    monkeypatch.setattr(
        "gpustack.k8s.upgrade.k8s_client.CoreV1Api",
        lambda _: SimpleNamespace(read_namespaced_config_map=read_cm),
    )

    probe = await probe_k8s_cluster_upgrade_info(
        server_api_port=30080,
        cluster_id=1,
        registration_token="tok",
        namespace="gpustack-system",
        timeout=5.0,
    )
    assert probe.previous_revision == "rev123"
    assert probe.gpu_vendors == ["nvidia"]
    assert probe.cpu_worker_enabled is False
    assert probe.server_url == "http://srv:30080"
    assert probe.update_strategy == "unknown"


class TestUpgradeHelperRunner:
    def _make_runner(self, plan_queue, core_api, apps_api, now=None):
        reports = []
        plans = list(plan_queue)

        class _FakeHTTP:
            def get(self, url, headers=None):
                payload = plans.pop(0) if len(plans) > 1 else plans[0]
                return SimpleNamespace(
                    raise_for_status=lambda: None,
                    json=lambda: payload,
                )

            def post(self, url, json=None, headers=None):
                reports.append(json)
                return SimpleNamespace(raise_for_status=lambda: None)

            def close(self):
                pass

        runner = UpgradeHelperRunner(
            server_url="http://server:30080",
            cluster_id=1,
            run_id=10,
            token="reg-tok",
            namespace="gpustack-system",
            core_api=core_api,
            apps_api=apps_api,
            http_client=_FakeHTTP(),
            now_fn=(lambda: now) if now else None,
        )
        return runner, reports

    def test_prepull_running_and_timeout_single_retry_then_pull_failed(self):
        now = datetime(2026, 12, 31, 12, 0, tzinfo=timezone.utc)
        old_start = (now - timedelta(minutes=35)).isoformat()

        worker_ds = SimpleNamespace(
            metadata=SimpleNamespace(
                name="gpustack-worker-nvidia", namespace="gpustack-system"
            ),
            to_dict=lambda: _make_worker_ds("gpustack-worker-nvidia"),
        )
        prepull_ds_annotations = {}
        prepull_ds = SimpleNamespace(
            metadata=SimpleNamespace(
                name="gpustack-prepull-nvidia",
                annotations=prepull_ds_annotations,
                labels={UPGRADE_PREPULL_LABEL: "true"},
            )
        )

        pods = [
            SimpleNamespace(
                metadata=SimpleNamespace(
                    name="prepull-ok",
                    creation_timestamp=now - timedelta(minutes=5),
                    owner_references=[
                        SimpleNamespace(
                            kind="DaemonSet", name="gpustack-prepull-nvidia"
                        )
                    ],
                ),
                spec=SimpleNamespace(node_name="node-1"),
                status=SimpleNamespace(
                    phase="Running",
                    container_statuses=[
                        SimpleNamespace(
                            ready=True,
                            image_id="docker://sha256:abc",
                            state=SimpleNamespace(running=object(), waiting=None),
                        )
                    ],
                ),
            ),
            SimpleNamespace(
                metadata=SimpleNamespace(
                    name="prepull-bad",
                    creation_timestamp=now - timedelta(minutes=35),
                    owner_references=[
                        SimpleNamespace(
                            kind="DaemonSet", name="gpustack-prepull-nvidia"
                        )
                    ],
                ),
                spec=SimpleNamespace(node_name="node-2"),
                status=SimpleNamespace(
                    phase="Pending",
                    container_statuses=[
                        SimpleNamespace(
                            ready=False,
                            image_id=None,
                            state=SimpleNamespace(
                                running=None,
                                waiting=SimpleNamespace(
                                    reason="ImagePullBackOff",
                                    message="manifest unknown",
                                ),
                            ),
                        )
                    ],
                ),
            ),
        ]

        deleted_pods = []

        def patch_ds(name, namespace, body):
            prepull_ds_annotations.update(body["metadata"]["annotations"])

        core_api = SimpleNamespace(
            list_namespaced_pod=lambda **kwargs: SimpleNamespace(items=pods),
            delete_namespaced_pod=lambda name, namespace, **kwargs: deleted_pods.append(
                name
            ),
            list_namespaced_event=lambda **kwargs: SimpleNamespace(
                items=[SimpleNamespace(reason="Failed", message="ErrImagePull 404")]
            ),
        )
        apps_api = SimpleNamespace(
            list_namespaced_daemon_set=lambda namespace, label_selector=None: (
                SimpleNamespace(items=[prepull_ds])
                if label_selector
                else SimpleNamespace(items=[worker_ds])
            ),
            patch_namespaced_daemon_set=patch_ds,
        )

        plan = {
            "run_id": 10,
            "phase": "prepulling",
            "target_image": "gpustack/gpustack:v2.4.0",
            "attempts": [
                {
                    "request_id": "req-1",
                    "node": "node-1",
                    "phase": "prepulling",
                    "started_at": old_start,
                },
                {
                    "request_id": "req-2",
                    "node": "node-2",
                    "phase": "prepulling",
                    "started_at": old_start,
                },
            ],
        }
        runner, reports = self._make_runner([plan], core_api, apps_api, now=now)

        # First tick: node-1 reports prepulled; node-2 exceeds 30m so pod is deleted once (retry).
        assert runner.run_once() is True
        assert any(
            r["kind"] == "prepull"
            and r["node"] == "node-1"
            and r["phase"] == "prepulled"
            for r in reports
        )
        assert deleted_pods == ["prepull-bad"]
        assert "node-2" in prepull_ds_annotations[PREPULL_RETRIED_ANNOTATION]
        assert not any(r.get("reason") == "pull_failed" for r in reports)

        # Second tick: node-2 already retried once and still failing -> reports pull_failed with Event.
        reports.clear()
        plan["attempts"][0]["phase"] = "prepulled"
        assert runner.run_once() is True
        failed_reports = [
            r for r in reports if r["kind"] == "prepull" and r["node"] == "node-2"
        ]
        assert len(failed_reports) == 1
        assert failed_reports[0]["reason"] == "pull_failed"
        assert "ErrImagePull 404" in failed_reports[0]["message"]

    def test_delete_worker_pod_with_uid_precondition_and_skip_unprepulled(self):
        worker_ds_dict = _make_worker_ds("gpustack-worker-nvidia")
        worker_ds = SimpleNamespace(
            metadata=SimpleNamespace(name="gpustack-worker-nvidia"),
            to_dict=lambda: worker_ds_dict,
        )
        digest = compute_worker_ds_template_digest([worker_ds])
        worker_pod = SimpleNamespace(
            metadata=SimpleNamespace(
                name="gpustack-worker-nvidia-abc",
                uid="uid-worker-1",
                labels={"app": "gpustack-worker-nvidia"},
                owner_references=[
                    SimpleNamespace(kind="DaemonSet", name="gpustack-worker-nvidia")
                ],
            ),
            spec=SimpleNamespace(
                node_name="node-1",
                containers=[SimpleNamespace(image="gpustack/gpustack:v2.3.1")],
            ),
            status=SimpleNamespace(phase="Running", container_statuses=[]),
        )
        delete_calls = []
        core_api = SimpleNamespace(
            list_namespaced_pod=lambda **kwargs: SimpleNamespace(items=[worker_pod]),
            delete_namespaced_pod=lambda name, namespace, body=None: delete_calls.append(
                (name, body)
            ),
        )
        apps_api = SimpleNamespace(
            list_namespaced_daemon_set=lambda **kwargs: SimpleNamespace(
                items=[worker_ds]
            )
        )
        plan = {
            "run_id": 10,
            "phase": "running",
            "target_image": "gpustack/gpustack:v2.4.0",
            "template_digest": digest,
            "update_strategy": "OnDelete",
            "attempts": [
                {
                    "request_id": "req-1",
                    "node": "node-1",
                    "phase": "requested",
                    "prepulled": True,
                },
                {
                    "request_id": "req-2",
                    "node": "node-2",
                    "phase": "requested",
                    "prepulled": False,
                },
            ],
        }
        runner, reports = self._make_runner([plan], core_api, apps_api)
        assert runner.run_once() is True
        assert len(delete_calls) == 1
        pod_name, delete_body = delete_calls[0]
        assert pod_name == "gpustack-worker-nvidia-abc"
        assert isinstance(delete_body, sync_k8s_client.V1DeleteOptions)
        assert delete_body.preconditions.uid == "uid-worker-1"
        assert any(
            r["kind"] == "attempt"
            and r["request_id"] == "req-1"
            and r["phase"] == "switching"
            for r in reports
        )

    def test_drift_detection_blocks_pod_deletion_and_reports_drift(self):
        worker_ds = SimpleNamespace(
            metadata=SimpleNamespace(name="gpustack-worker-nvidia"),
            to_dict=lambda: _make_worker_ds("gpustack-worker-nvidia"),
        )
        delete_calls = []
        core_api = SimpleNamespace(
            list_namespaced_pod=lambda **kwargs: SimpleNamespace(items=[]),
            delete_namespaced_pod=lambda **kwargs: delete_calls.append(kwargs),
        )
        apps_api = SimpleNamespace(
            list_namespaced_daemon_set=lambda **kwargs: SimpleNamespace(
                items=[worker_ds]
            )
        )
        plan = {
            "run_id": 10,
            "phase": "running",
            "target_image": "gpustack/gpustack:v2.4.0",
            "template_digest": "different_digest",
            "attempts": [
                {
                    "request_id": "req-1",
                    "node": "node-1",
                    "phase": "requested",
                    "prepulled": True,
                }
            ],
        }
        runner, reports = self._make_runner([plan], core_api, apps_api)
        assert runner.run_once() is True
        assert delete_calls == []
        assert any(r["kind"] == "helm" and r["phase"] == "drift" for r in reports)

    def test_cancelled_run_deletes_prepull_daemonsets_and_exits(self):
        deleted_ds = []
        prepull_ds = SimpleNamespace(
            metadata=SimpleNamespace(
                name="gpustack-prepull-nvidia",
                labels={UPGRADE_PREPULL_LABEL: "true"},
            )
        )
        apps_api = SimpleNamespace(
            list_namespaced_daemon_set=lambda **kwargs: SimpleNamespace(
                items=[prepull_ds]
            ),
            delete_namespaced_daemon_set=lambda name, namespace: deleted_ds.append(
                name
            ),
        )
        runner, _ = self._make_runner(
            [{"run_id": 10, "phase": "cancelled", "attempts": []}],
            SimpleNamespace(),
            apps_api,
        )
        assert runner.run_once() is False
        assert deleted_ds == ["gpustack-prepull-nvidia"]


def test_job_doc_to_bootstrap_pod_preserves_service_account_and_env():
    job_doc = {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {"name": "gpustack-bootstrap-123", "namespace": "gpustack-system"},
        "spec": {
            "activeDeadlineSeconds": 1800,
            "template": {
                "spec": {
                    "restartPolicy": "Never",
                    "serviceAccountName": "gpustack-bootstrap",
                    "containers": [{"name": "install", "image": "op:v1"}],
                }
            },
        },
    }
    pod = job_doc_to_bootstrap_pod(job_doc)
    assert pod["kind"] == "Pod"
    assert pod["metadata"]["name"] == "gpustack-bootstrap-123"
    assert pod["spec"]["serviceAccountName"] == "gpustack-bootstrap"
    assert pod["spec"]["activeDeadlineSeconds"] == 1800
