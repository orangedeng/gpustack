# Upgrade a Cluster Deployment

GPUStack organizes worker nodes into [clusters](../user-guide/cluster-management.md). This page covers upgrading the worker deployment of a cluster after the GPUStack server has been upgraded.

!!! note

    1. Upgrade the GPUStack **server** first (see [Upgrade via Docker](docker.md) or [Upgrade via Helm](helm.md)), then upgrade the cluster deployments.

    2. Upgrade a worker to the **same version** as the server. Do not mix a `main`(dev) or release candidate(rc) worker image with a stable server.

For supported clusters (**Kubernetes**, **Docker**, **DigitalOcean**, and **Shuihua**), you can upgrade workers directly from the GPUStack UI. You can also upgrade any cluster manually using the provider-specific steps below, which mirror how the cluster was originally deployed (see [Cluster Management](../user-guide/cluster-management.md)).

## Upgrade from the UI

The GPUStack server orchestrates UI-driven cluster upgrades: it pre-pulls the target image onto workers first, then switches workers in batches (one node at a time by default) while placing each switching node in maintenance mode to prevent new model scheduling.

!!! note

    Each worker is offline for about **20 to 30 seconds** while switching to the new image. Models with a single replica are briefly unavailable during that window.

To start an upgrade from the UI:

1. Go to the `Clusters` page. The `Upgrade` column shows how many workers in each cluster can be upgraded (for example, `2 of 3 upgradable`) and displays live progress once an upgrade starts.
2. Click the ellipsis button (`...`) in the operations column and select `Upgrade`. To upgrade several clusters with the same batch settings, select them in the list and use the batch `Upgrade` action.
3. Review the live preview (target version and image, worker summary, nodes requiring manual upgrade, and node selection) and configure the rollout options:
    - **Nodes upgraded at a time**: number of nodes switched in parallel (default `1`, range `1`–`50`).
    - **Pause after this many failed nodes**: pauses the upgrade after the current batch once this many nodes fail (default `1`, range `0`–`100`; set `0` to never pause automatically).
    - If the cluster uses a tagged custom worker image (`image_name_override`), GPUStack rewrites only its tag to the target version once the first node finishes pulling the image so newly scaled nodes also use the new version. Images pinned by digest (`@sha256:...`) cannot be upgraded automatically — switch to a tagged reference first.
4. Click `Upgrade` to start. Follow overall progress, per-node status, and log tails (up to 8 KB) in the upgrade drawer, or check each node in the `Upgrade status` column on the cluster's workers table.

### Kubernetes

**Prerequisites**

- Workers must run **v2.2.3 or later** with a parseable version; older or unparseable versions require manual upgrade.
- On the first UI upgrade of an existing Kubernetes cluster, if the deployment parameters are not stored on the cluster and cannot be read back from the `gpustack-bootstrap` ConfigMap, the preview asks you to confirm **GPU vendors**, **Run CPU workers**, and **Server URL**. This prevents GPU worker DaemonSets from being omitted when manifests are re-rendered, and the confirmed parameters are saved for later upgrades.

**What happens during the upgrade**

1. **Image pre-pull across all nodes**: Before touching any running worker, GPUStack pulls the target image onto all selected worker nodes in parallel (30-minute timeout per node, with one automatic retry). Nodes that fail to pull are marked `Skipped` (`pull_failed`) without interrupting their running workers. Cancelling during pre-pull removes the temporary image-pull workloads cleanly with zero downtime (downloaded images remain cached on nodes).
2. **Manifest apply with `OnDelete`**: Once pre-pull finishes, the server updates the cluster's Helm release with the target image and switches the worker DaemonSets to the `OnDelete` update strategy so Kubernetes does not roll all nodes at once. If this step fails, the upgrade stops before any worker Pod is replaced.
3. **Node-by-node switch**: For each batch, the server places the worker in maintenance mode and deletes its worker Pod. The worker drains in-flight proxy and tunnel connections for up to 30 seconds (`terminationGracePeriodSeconds: 45` s), Kubernetes recreates the Pod on the same node using the cached image, and the worker re-registers and passes `/readyz` continuously for **60 seconds** before the server marks it upgraded and restores its prior maintenance state.

!!! warning

    - **No per-node rollback on Kubernetes**: Because DaemonSet templates are shared across nodes, individual nodes are not rolled back on failure. **A failed Kubernetes node has no running worker until a retry succeeds** (or you intervene manually).
    - **`OnDelete` remains active until convergence**: If an upgrade is paused, cancelled, fails, or finishes with skipped nodes, the cluster's worker DaemonSets stay on `OnDelete` so un-upgraded or skipped nodes are not unexpectedly rolled during future manifest updates. Standard `RollingUpdate` returns automatically on the next manifest apply once an upgrade completes with no skipped nodes or all ready workers run the target version.

### Docker and Cloud Providers

Applies to **Docker**, **DigitalOcean**, and **Shuihua** clusters.

**Prerequisites**

- Workers must run **v2.2.3 or later** with built-in self-upgrade support. Older workers that predate this capability are listed as requiring a one-time host command (see [Legacy Docker Workers](#legacy-docker-workers)).
- Each worker must run inside a Docker container with access to the Docker daemon socket (`/var/run/docker.sock` or `DOCKER_HOST`) and be able to inspect its own container.
- Automatic in-place upgrade is **not supported** in the following four cases (these workers are flagged as manual and must be upgraded manually):
    1. Workers managed by **Docker Compose** or **Docker Swarm**.
    2. Worker containers started with **`--rm`** (`AutoRemove`).
    3. Worker containers on a **non-host (bridge) network** that publish the worker port (default `10150`).
    4. Worker containers configured with a **static IP address** or attached to **multiple Docker networks**.

**What happens during the upgrade**

1. **Image pre-pull**: Up to **3 workers** at a time pull the target image in the background (30-minute timeout) before entering maintenance mode. A worker that fails to pull is marked `Skipped` (`pull_failed`) without stopping it.
2. **Container handover**: When a worker's batch begins, the server places it in maintenance mode and sends a switch command. The existing worker creates and starts a new container using the target image while preserving its environment variables, arguments, volumes (including anonymous volumes), host settings, and restart policy, and temporarily disables its own restart policy during the handover.
    - If the new container exits within **10 seconds** or does not take over within **5 minutes**, the old worker removes the new container, restores its own restart policy, and keeps serving with zero downtime.
    - Otherwise, the new container stops the old container (60-second stop timeout, waiting up to 90 seconds before force-killing; the old worker drains in-flight requests for up to 30 seconds within a 35-second s6 grace period), verifies the worker and metrics ports are free, renames the old container to `<container-name>-prev-<timestamp>`, renames itself to `<container-name>`, acquires an exclusive lock on `<data_dir>/worker_token`, and starts normally.
    - Once the new worker re-registers on the target version and stays ready (`/readyz`) for **60 seconds**, the server marks it upgraded and restores its prior maintenance state.
3. **Previous container retention (7 days)**: The stopped `<container-name>-prev-<timestamp>` container is kept on the host for **7 days** and automatically removed by the worker on startup and once daily after expiration.
4. **Automatic rollback (10-minute window)**:
    - If port `10150` or the metrics port is still occupied after the old container exits, the new container immediately restarts the previous container (`port_in_use`).
    - If the new worker fails to register for **10 minutes**, or restarts **3 times within 10 minutes** of takeover (crash-loop), it automatically renames itself to `<container-name>-failed-<timestamp>`, renames `<container-name>-prev-<timestamp>` back to `<container-name>`, restores its restart policy, and starts the previous version (`rolled_back`).

!!! warning

    Within the **10-minute window** after container takeover, **every startup counts toward the restart counter**. Rebooting the host or manually running `docker restart` twice on the worker container during those 10 minutes can trigger an automatic rollback to the `-prev-` container.

**Manual rollback (after 10 minutes)**

If an issue surfaces more than 10 minutes after takeover (when automatic rollback no longer triggers), you can revert to the preserved `-prev-` container on the host in three steps (check the exact container name with `docker ps -a`):

```bash
# 1. Stop the new worker container and rename it out of the way
docker stop gpustack-worker
docker rename gpustack-worker gpustack-worker-failed

# 2. Rename the preserved previous container back to the original name
docker rename gpustack-worker-prev-<timestamp> gpustack-worker

# 3. Restore its restart policy and start it
docker update --restart=unless-stopped gpustack-worker
docker start gpustack-worker
```

### Legacy Docker Workers

Existing Docker or cloud workers running an older version without built-in self-upgrade support appear in the preview as manual (`worker_too_old`) with a copyable one-time command. Run it once on the worker host:

```bash
docker run --rm -v /var/run/docker.sock:/var/run/docker.sock <target-image> gpustack upgrade --worker <container-name>
```

Replace `<target-image>` with the server's image (for example, `gpustack/gpustack:vx.y.z`) and `<container-name>` with the worker container name (for example, `gpustack-worker`). The command inspects the existing container, stops it, renames it to `<container-name>-prev-<timestamp>`, and starts the upgraded container with the same name, arguments, and volumes (automatically rolling back if creation or startup fails). After this one-time upgrade, subsequent upgrades can be driven from the UI.

### Failure Reasons and Recovery

When failed nodes reach **Pause after this many failed nodes** (or when all other nodes finish while failures remain), the upgrade pauses after the in-flight batch settles. Open the upgrade drawer to inspect each node's status, failure reason, and log tail.

| Reason | Meaning and what to check first |
| --- | --- |
| `not_ready` | The node did not re-register or become ready within 20 minutes after switching (or its Kubernetes worker Pod was missing). Check the log tail in the drawer and inspect the node. |
| `crashloop` | The new worker container or Pod keeps restarting. Check the log tail in the drawer and inspect the node. |
| `drift` | On Kubernetes, the worker DaemonSet template was modified externally (for example, by GitOps or manual edits) during the upgrade, pausing the run. Find and stop the external change before continuing. |
| `port_in_use` | On Docker, port `10150` (or the metrics port) remained occupied after the old container exited, so the previous container was restarted. Find and stop the process holding the port. |
| `rolled_back` | On Docker, the new worker failed to register within 10 minutes or hit the restart limit within 10 minutes and was automatically rolled back to the previous version. Check server reachability, server URL, token, and container logs. |
| `timeout` | On Docker, the worker stopped reporting for 20 minutes (or the new container did not take over within 5 minutes). Check the worker container and host. |
| `unverifiable` | The worker reported completion, but the server could not verify its target version or readiness. Check the worker's actual status on the node. |
| `switch_failed` | On Docker, creating, starting, or keeping the new worker container running failed before takeover; the old worker remained online. Check the log tail and host resources. |
| `pull_failed` | Pulling the target image failed or timed out after 30 minutes; the node is marked `Skipped` without affecting the running worker. Check registry connectivity and credentials, then retry if needed. |
| `helper_unavailable` | On Kubernetes, the in-cluster upgrade workload remained unready for 30 minutes without reporting, failing the upgrade. Check Pod events and image pull access in the cluster namespace. |

While an upgrade is active or paused, you can recover using four actions in the drawer:

- **Retry** (or **Retry all failed** while paused): Starts a new attempt for a failed or skipped (`pull_failed` or operator-skipped) node. On Kubernetes, it deletes the node's worker Pod again (or re-runs pre-pull first for `pull_failed`). On Docker, an online worker retries immediately; an offline worker runs the retry when it reconnects (timing out after 20 minutes if it does not return).
- **Skip** (or **Skip all and continue** while paused): Marks the node as skipped by the operator and restores its maintenance state so it no longer blocks resuming.
- **Resume** (while paused): Continues upgrading the remaining batches. All failed nodes must be retried or skipped before you can resume. If a failed worker later recovers on the target version, or is removed from the cluster, the server automatically marks it upgraded or skipped so it does not block resuming.
- **Cancel** (while active or paused): Stops dispatching new nodes and releases the cluster. Already-upgraded nodes remain on the new version (there is no automatic cluster-wide rollback); starting a new upgrade later continues from the remaining outdated nodes.

If a node cannot be upgraded automatically or fails repeatedly, upgrade it manually using the provider-specific steps below.

## Docker Cluster

Workers in a Docker cluster run as containers started by the `docker run` command from the cluster's `Add Worker` step. Upgrade each worker by pulling the new image, removing the old container, and recreating it with the **same arguments and volumes** as before:

```bash
docker pull gpustack/gpustack:vx.y.z   # match the server version

docker stop gpustack-worker
docker rm gpustack-worker

docker run -d --name gpustack-worker \
  ... \
  gpustack/gpustack:vx.y.z \
  --server-url http://your_gpustack_server_url \
  --token your_cluster_registration_token \
  --advertise-address your_worker_ip
```

!!! tip

    You can obtain an up-to-date `docker run` command for the target version from the GPUStack UI: on the `Clusters` page, open the cluster's `Add Worker` step and copy the generated `Run command`.

### Enable Tracing on Existing Docker Workers

With built-in Tempo enabled on the Server, upgraded Docker Workers automatically forward traces through the authenticated Server API without exposing port `4317`. Built-in Tempo requires mutual TLS between the Server and Tempo.

To switch to an external receiver, first recreate the Server container with `GPUSTACK_TRACE_OTLP_ENDPOINT=<server-reachable-host>:<port>` and leave `GPUSTACK_TRACE_INGEST_URL` unset. Then recreate each Worker container with `-e GPUSTACK_TRACE_OTLP_ENDPOINT=<worker-reachable-host>:<port>`, keeping its existing Worker name and data volume to preserve its identity.

Restart existing model instances after upgrading so they receive instance-scoped trace credentials.

## Kubernetes Cluster

Workers in a Kubernetes cluster are deployed as DaemonSets, managed by the GPUStack Operator, from the manifests applied during cluster registration. To upgrade, re-apply the manifests generated for the new version:

1. Go to the `Clusters` page and find the Kubernetes cluster you want to upgrade.
2. Click the ellipsis button in the operations column, then select `Register Cluster`.
3. Follow the steps to the `Run command` step and copy the generated command.
4. Run the command in an environment where `kubectl` is installed and `kubeconfig` is configured for the target cluster. This re-applies the updated manifests, and the Operator rolls the worker DaemonSets to the new version.

Once the worker pods reach `Ready`, the cluster is running the new version.

For a Worker-only Helm release, reapply the generated registration configuration or set `tracing.endpoint` to the receiver address that the Workers and inference containers can reach. Configure log export separately through `logging.endpoint`. See [Configure Helm](../user-guide/observability.md#configure-helm).

## Cloud Provider Cluster

For cloud-provisioned clusters (e.g. DigitalOcean), each worker node is bootstrapped by cloud-init, which writes the worker config to `/var/lib/gpustack/config.yaml` and starts a `gpustack-worker` container via `/opt/gpustack-run-worker.sh`. To upgrade an existing node, SSH into it and recreate the container with the new image, reusing the same config and volumes:

```bash
# SSH into the worker node, then:
NEW_IMAGE=gpustack/gpustack:vx.y.z   # match the server version

docker pull "$NEW_IMAGE"

docker rm -f gpustack-worker

docker run -d --name gpustack-worker \
  -e "GPUSTACK_RUNTIME_DEPLOY_MIRRORED_NAME=gpustack-worker" \
  --restart=unless-stopped \
  --privileged \
  --network=host \
  -v /var/lib/gpustack:/var/lib/gpustack \
  -v /var/run/docker.sock:/var/run/docker.sock \
  "$NEW_IMAGE" \
  --config-file=/var/lib/gpustack/config.yaml
```

!!! note

    So that **newly provisioned** nodes (e.g. from scaling up a worker pool) come up on the new version too, also update the cluster's image configuration in the UI. See [Cluster Management](../user-guide/cluster-management.md#operating-worker-pools).
