# 升级集群部署 { #upgrade-a-cluster-deployment }

GPUStack 将 Worker 组织为[集群](../user-guide/cluster-management.md)。本页介绍在 GPUStack Server 升级后，如何升级集群中的 Worker 部署。

!!! note

    1. 先升级 GPUStack **Server**，见[通过 Docker 升级](docker.md)或[通过 Helm 升级](helm.md)，再升级集群部署。

    2. 将 Worker 升级为与 GPUStack Server **相同的版本**。请勿将 `main`（dev）或候选发布（rc）Worker 镜像与稳定版 GPUStack Server 混用。

对于受支持的集群（**Kubernetes**、**Docker**、**DigitalOcean** 和 **水华**），可以直接在 GPUStack UI 中一键升级 Worker。也可以按下方各提供方的手动步骤进行升级，其流程与集群最初的部署方式一致，参见[集群管理](../user-guide/cluster-management.md)。

## 从 UI 升级 { #upgrade-from-the-ui }

GPUStack Server 负责编排 UI 触发的集群升级：先将目标镜像预拉到各节点，再按批次逐台切换 Worker（默认每次 1 台），切换期间自动将对应节点置为维护模式以阻止新模型实例调度到该节点。

!!! note

    升级期间每台 Worker 下线约 **20 到 30 秒**，单副本模型会在这段时间内短暂不可用。

从 UI 发起升级的步骤：

1. 进入 `Clusters` 页面。`升级` 列会显示各集群可升级的节点数（例如 `可升级 2/3`），开始升级后实时展示进度。
2. 单击操作列的省略号按钮（`...`）并选择 `升级`。如需使用相同的批次参数同时升级多个集群，可在列表中勾选多个含可升级节点的集群，再点击批量 `升级` 操作。
3. 在实时预览中确认目标版本、目标镜像、节点统计、需手动升级的节点和本次勾选的节点，并设置滚动参数：
    - **同时升级节点数**：单批并行切换的节点数量（默认 `1`，范围 `1`–`50`）。
    - **失败几台后暂停**：失败节点达到该数量后，等当前批次结束即自动暂停（默认 `1`，范围 `0`–`100`；设为 `0` 表示不自动暂停）。
    - 如果集群配置了带标签的自定义 Worker 镜像（`image_name_override`），在第一台节点拉取镜像成功后，GPUStack 会自动将其中标签改写为目标版本，使后续扩容的新节点也使用新版本；若镜像按 digest（`@sha256:...`）固定，则无法自动升级，需先改为带标签的引用。
4. 点击 `升级` 开始。可在升级抽屉中查看整体进度、各节点状态和日志尾（最多 8 KB），也可以在集群详情的 Worker 列表 `升级状态` 列中查看每台节点的状态。

### Kubernetes { #kubernetes }

**前置条件**

- Worker 版本须为 **v2.2.3 及以上**且版本号可解析；低于该版本或无法解析版本号的节点需手动升级。
- 首次从 UI 升级存量 Kubernetes 集群时，如果集群未保存相关参数且无法从集群内的 `gpustack-bootstrap` ConfigMap 回读，预览页会要求确认 **GPU 厂商**、**启用 CPU worker** 和 **Server URL**。此确认可避免重新渲染清单时漏掉 GPU Worker DaemonSet；确认后的参数会被保存，后续升级无需重复填写。

**升级时会发生什么**

1. **全节点预拉镜像**：在改动任何运行中的 Worker 之前，GPUStack 先并行将目标镜像拉取到所有选中的 Worker 节点（单节点超时 30 分钟，失败自动重试一次）。拉取失败的节点会被标记为 `已跳过`（`pull_failed`），不会中断其上运行的 Worker。预拉阶段取消会清理临时拉取负载，对运行中的 Worker 零影响（已下载的镜像会保留在节点上供下次使用）。
2. **以 `OnDelete` 策略应用更新后的清单**：预拉完成后，Server 使用目标镜像更新集群的 Helm release，并将 Worker DaemonSet 的更新策略切换为 `OnDelete`，避免 Kubernetes 一次性滚动所有节点。若此步骤失败，升级会直接终止，不会动任何现有 Worker Pod。
3. **逐台受控切换**：每批次开始时，Server 将对应 Worker 置为维护模式并删除其 Worker Pod。旧 Worker 在退出前会先摘流等待在途代理与隧道连接结束，最长 30 秒（`terminationGracePeriodSeconds: 45` 秒）；随后 Kubernetes 在原节点使用本地已缓存的镜像重建 Pod，新 Worker 重新注册并连续 **60 秒**通过 `/readyz` 检查后，Server 将其标记为已升级并恢复该节点原有的维护状态。

!!! warning

    - **Kubernetes 不支持单节点自动回滚**：由于 DaemonSet 模板在节点间共享，单台节点失败时不会自动退回旧版本。**在重试成功（或人工介入恢复）之前，失败的 Kubernetes 节点上没有运行中的 Worker**。
    - **集群收敛前保持 `OnDelete`**：如果升级处于暂停、取消、失败状态，或完成时仍有被跳过的节点，Worker DaemonSet 会保持在 `OnDelete` 策略，防止下一次常规应用清单时把未升级或被跳过的节点直接滚掉。直到后续某次升级无跳过地完成，或集群所有就绪 Worker 都运行在目标版本，下一次清单应用才会恢复默认的 `RollingUpdate`。

### Docker 与云提供方 { #docker-and-cloud-providers }

适用于 **Docker**、**DigitalOcean** 和 **水华** 集群。

**前置条件**

- Worker 须运行 **v2.2.3 及以上**且具备内置自替换能力。未包含该能力的旧版本 Worker 会在预览中提示需先执行一次宿主机命令，参见[存量旧 Docker Worker](#legacy-docker-workers)。
- Worker 须运行在 Docker 容器中，具备访问 Docker daemon socket（`/var/run/docker.sock` 或 `DOCKER_HOST`）的权限，并能定位和检查自身容器。
- 以下四类容器配置**不支持**自动原地升级（会在预览中归为需手动升级，请改用下方手动步骤）：
    1. 由 **Docker Compose** 或 **Docker Swarm** 管理的 Worker 容器。
    2. 使用 **`--rm`**（`AutoRemove`）启动的 Worker 容器。
    3. 在**非 host（bridge）网络**上发布了 Worker 端口（默认 `10150`）的容器。
    4. 配置了**静态 IP** 或接入**多个 Docker 网络**的容器。

**升级时会发生什么**

1. **预拉镜像**：在进入维护模式之前，Server 每次最多通知 **3 台 Worker** 在后台拉取目标镜像（超时 30 分钟）。拉取失败的节点会标记为 `已跳过`（`pull_failed`），不会停止现有容器。
2. **新旧容器交接**：轮到某节点批次时，Server 将其置为维护模式并下发切换指令。旧 Worker 会基于目标镜像创建并启动新容器，完整保留环境变量、启动参数、数据卷（含匿名卷）、宿主机配置与重启策略，同时在交接期间临时关闭自身的自动重启策略。
    - 如果新容器在 **10 秒**内退出，或在 **5 分钟**内未完成接管，旧 Worker 会移除新容器并恢复自身的重启策略，继续正常提供服务（零停机）。
    - 否则，新容器会停止旧容器（`docker stop` 宽限 60 秒，最长等待 90 秒后强制结束；旧 Worker 会在 35 秒 s6 宽限内先摘流最长 30 秒），探测 Worker 端口与 metrics 端口空闲后，将旧容器改名为 `<容器名>-prev-<时间戳>`，将自身改名为 `<容器名>`，获取 `<data_dir>/worker_token` 排他锁后正常启动。
    - 新 Worker 以目标版本重新注册并连续 **60 秒**通过 `/readyz` 后，Server 将其标记为已升级并恢复原有的维护状态。
3. **旧容器保留 7 天**：停止后的 `<容器名>-prev-<时间戳>` 容器会在宿主机保留 **7 天**；过期后由 Worker 在启动时以及每日定时任务自动清理。
4. **自动回滚（10 分钟窗口）**：
    - 如果旧容器退出后 `10150` 或 metrics 端口仍被其他进程占用，新容器会立即重新启动旧容器（`port_in_use`）。
    - 如果新 Worker 接管后 **10 分钟**内一直无法注册到 Server，或在 **10 分钟内重启达到 3 次**（crash-loop），新容器会自动改名为 `<容器名>-failed-<时间戳>`，将 `<容器名>-prev-<时间戳>` 改回原名并恢复重启策略后启动旧版本（`rolled_back`）。

!!! warning

    Docker 接管后的 **10 分钟窗口**内，**任何一次启动都会计入重启计数**。在此期间重启宿主机，或对 Worker 容器手动执行两次 `docker restart`，都可能触发自动回滚到 `-prev-` 旧容器。

**手动回退（超过 10 分钟后）**

如果接管超过 10 分钟后才发现问题（此时不再触发自动回滚），仍可通过三步手动切回宿主机上保留的 `-prev-` 旧容器（先用 `docker ps -a` 确认完整容器名）：

```bash
# 1. 停止新 Worker 容器并改名让出原名称
docker stop gpustack-worker
docker rename gpustack-worker gpustack-worker-failed

# 2. 将保留的旧容器改回原名称
docker rename gpustack-worker-prev-<timestamp> gpustack-worker

# 3. 恢复重启策略并启动旧容器
docker update --restart=unless-stopped gpustack-worker
docker start gpustack-worker
```

### 存量旧 Docker Worker { #legacy-docker-workers }

运行较旧版本、尚无内置自替换能力的 Docker 或云提供方 Worker，会在预览页的需手动升级列表中标记为 `worker_too_old`，并给出可一键复制的命令。在对应 Worker 宿主机上执行一次即可：

```bash
docker run --rm -v /var/run/docker.sock:/var/run/docker.sock <target-image> gpustack upgrade --worker <container-name>
```

将 `<target-image>` 替换为与 Server 一致的目标镜像（例如 `gpustack/gpustack:vx.y.z`），`<container-name>` 替换为现有 Worker 容器名（例如 `gpustack-worker`）。该命令会检查旧容器、停止并改名为 `<container-name>-prev-<timestamp>`，再以相同名称、参数和数据卷启动新容器（创建或启动失败会自动回滚）。完成这一次升级后，该 Worker 即具备自替换能力，后续可直接从 UI 升级。

### 失败原因与恢复操作 { #failure-reasons-and-recovery }

当失败节点数达到 **失败几台后暂停** 阈值（或其余节点均已结束但仍有失败节点）时，升级会在当前在途批次完成后自动暂停。打开升级抽屉即可查看每台节点的状态、失败原因与日志尾。

| 原因 | 含义与首要排查项 |
| --- | --- |
| `not_ready` | 切换后 20 分钟内未重新注册或未就绪（或在 Kubernetes 上找不到该节点的 Worker Pod）。先查看抽屉中的日志尾并排查节点。 |
| `crashloop` | 新 Worker 容器或 Pod 反复重启。查看抽屉中的日志尾并排查节点。 |
| `drift` | 在 Kubernetes 上，升级期间 Worker DaemonSet 模板被外部修改（如 GitOps 或人工改动），升级已自动暂停。先找出修改来源并停止。 |
| `port_in_use` | 在 Docker 上，旧容器退出后 `10150` 或 metrics 端口仍被占用，已原地重启旧容器。找出占用端口的进程并处理。 |
| `rolled_back` | 在 Docker 上，新 Worker 在 10 分钟内注册失败或重启次数达到上限，已自动回滚到上一版本。检查 Server 可达性、Server URL、token 与容器日志。 |
| `timeout` | 在 Docker 上，Worker 失联满 20 分钟（或新容器 5 分钟内未完成接管）。检查 Worker 容器与宿主机。 |
| `unverifiable` | Worker 上报已完成，但 Server 校验版本或就绪状态未通过。检查节点上 Worker 的实际状态。 |
| `switch_failed` | 在 Docker 上，新容器在接管前创建、启动或保活失败，旧 Worker 保持在线。查看日志尾与宿主机资源。 |
| `pull_failed` | 目标镜像拉取失败或超过 30 分钟超时；该节点被标记为 `已跳过`，不影响运行中的 Worker。检查镜像仓库与网络后可按需重试。 |
| `helper_unavailable` | 在 Kubernetes 上，集群内升级任务 30 分钟未就绪且无上报导致升级失败。检查所在命名空间的 Pod 事件与镜像拉取权限。 |

升级进行中或已暂停时，可在抽屉中使用四个动作进行恢复：

- **重试**（暂停时可按节点点击，或点击 **重试全部失败**）：为失败节点或被跳过的节点（`pull_failed` 或操作者跳过）发起一次新的尝试。在 Kubernetes 上会重新删除该节点的 Worker Pod（`pull_failed` 会先重新预拉镜像）；在 Docker 上，在线节点会立即重试，离线节点会在重新连接后执行（20 分钟未恢复将再次超时）。
- **跳过**（暂停时可按节点点击，或点击 **跳过全部并继续**）：将失败节点标记为由操作者跳过并恢复其维护状态，使其不再阻塞继续升级。
- **继续**（暂停时可用）：继续升级剩余批次。存在未处理的失败节点时无法继续，必须先逐一重试或跳过。如果失败节点后续自行恢复并运行在目标版本，或该 Worker 已从集群删除，Server 会自动将其标记为已升级或已跳过，不再阻塞继续。
- **取消**（进行中或暂停时可用）：停止派发后续节点并结束本次升级。已完成升级的节点保持在新版本（没有整集群自动回滚）；之后重新发起升级会从未升级的节点继续。

对于无法自动升级或反复失败的节点，请使用下方对应提供方的手动步骤完成升级。

## Docker 集群 { #docker-cluster }

Docker 集群中的 Worker 由集群 `Add Worker` 步骤中的 `docker run` 命令启动，以容器形式运行。升级每个 Worker 时，请拉取新镜像、移除旧容器，并使用与之前**相同的参数和数据卷**重新创建：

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

    可以从 GPUStack UI 获取目标版本的最新 `docker run` 命令：在 `Clusters` 页面打开集群的 `Add Worker` 步骤，复制生成的 `Run command`。

### 为现有 Docker Worker 启用追踪 { #enable-tracing-on-existing-docker-workers }

当 Server 启用内置 Tempo 时，升级后的 Docker Worker 会自动通过需要认证的 Server API 转发追踪数据，无需暴露 `4317` 端口。Server 与内置 Tempo 之间使用双向 TLS。

如需切换到外部接收端，先用 `GPUSTACK_TRACE_OTLP_ENDPOINT=<server-reachable-host>:<port>` 重新创建 Server 容器，并确保 `GPUSTACK_TRACE_INGEST_URL` 未设置。然后用 `-e GPUSTACK_TRACE_OTLP_ENDPOINT=<worker-reachable-host>:<port>` 重新创建各 Worker 容器，保留原有 Worker 名称和数据卷以维持其身份。

升级后重启现有模型实例，使其获得实例专属追踪凭据。

## Kubernetes 集群 { #kubernetes-cluster }

Kubernetes 集群中的 Worker 部署为 DaemonSet，由 GPUStack Operator 管理，来自集群注册时应用的清单。如需升级，请重新应用为新版本生成的清单：

1. 进入 `Clusters` 页面，找到要升级的 Kubernetes 集群。
2. 单击操作列的省略号按钮，然后选择 `Register Cluster`。
3. 按照步骤进入 `Run command`，复制生成的命令。
4. 在已安装 `kubectl` 且 `kubeconfig` 配置为目标集群的环境中运行该命令。此操作重新应用更新后的清单，Operator 将 Worker DaemonSet 滚动更新到新版本。

Worker Pod 达到 `Ready` 状态后，集群即运行新版本。

对于仅部署 Worker 的 Helm release，请重新应用生成的注册配置，或将 `tracing.endpoint` 设为 Worker 和推理容器均可访问的接收端地址。通过 `logging.endpoint` 单独配置日志上报。参见[配置 Helm](../user-guide/observability.md#configure-helm)。

## 云提供方集群 { #cloud-provider-cluster }

对于通过云提供方创建的集群，例如 DigitalOcean，每个 Worker 由 cloud-init 初始化，将 Worker 配置写入 `/var/lib/gpustack/config.yaml`，并通过 `/opt/gpustack-run-worker.sh` 启动 `gpustack-worker` 容器。如需升级现有节点，请通过 SSH 登录，使用相同的配置和数据卷，以新镜像重新创建容器：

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

    为使**新创建**的节点，例如 Worker Pool 扩容新增的节点，也使用新版本，请同时在界面中更新集群镜像配置。参见[集群管理](../user-guide/cluster-management.md#operating-worker-pools)。
