# Volcano 架构与源码深度分析

## 2.1 项目定位与背景

### Volcano 是什么

Volcano 是 CNCF 孵化项目，定位为 **Kubernetes 原生的批调度系统（Batch Scheduling System）**。它在 Kubernetes 之上提供了面向 AI 训练、大模型推理、大数据、HPC 等场景的高级调度能力。

源码入口：`cmd/scheduler/main.go`（调度器）、`cmd/controller-manager/main.go`（控制器）、`cmd/webhook-manager/main.go`（准入控制）。

### Volcano 解决什么问题

Kubernetes 默认调度器（kube-scheduler）的核心限制：

1. **单 Pod 调度**：每次只调度一个 Pod，无法保证多个 Pod 同时被调度。
2. **无 Gang 语义**：无法表达"要么 N 个 Pod 全部调度成功，要么一个都不调度"。
3. **无队列管理**：缺乏多租户资源隔离、公平调度、资源配额等能力。
4. **无作业级生命周期**：不理解 Job 的概念，无法实现 Restart、Abort、Resume 等操作。
5. **缺乏拓扑感知**：对 NUMA、GPU/NPU 拓扑、网络拓扑的支持有限。

Volcano 通过以下方式解决这些问题：

- **PodGroup + Gang Scheduling**：将多个 Pod 组织为一个 PodGroup，通过 `minAvailable` 字段实现整体调度。
- **Queue + 资源管理**：通过 Queue CRD 实现多租户资源隔离、DRF 公平调度、抢占回收。
- **Job CRD + 生命周期管理**：通过 Job CRD 定义多 Task 作业，Job Controller 管理完整的作业生命周期。
- **Plugin 机制**：通过 24 个内置插件支持 NUMA、GPU/NPU、网络拓扑等高级调度需求。

### 为什么 AI workload 需要 Volcano

AI 训练任务（如 PyTorch 分布式训练）通常需要：
- 多个 Pod 同时启动（Gang Scheduling）
- 特定的网络拓扑（同机架、同交换机）
- GPU/NPU 设备亲和
- 资源预留和公平共享
- 故障自动恢复

大模型推理任务（如 PD 分离）需要：
- Prefill Worker 和 Decode Worker 整体调度
- 多副本推理服务的资源协调
- 网络拓扑亲和（减少通信延迟）
- 弹性扩缩容时的资源保障

### Volcano 如何解决多 Pod 任务的整体调度问题

核心机制是 **PodGroup + Gang Scheduling**：

1. 用户创建 Volcano Job，Job Controller 自动创建对应的 PodGroup。
2. PodGroup 的 `minAvailable` 字段定义了最少需要运行的 Pod 数量。
3. Scheduler 的 `enqueue` Action 检查集群资源是否满足 PodGroup 的 `minResources`。
4. Scheduler 的 `allocate` Action 在分配时，通过 gang 插件检查已分配的 Pod 数量是否达到 `minAvailable`。
5. 只有当 `minAvailable` 个 Pod 都能被分配时，这些 Pod 才会被实际 Bind 到 Node。

源码证据：`pkg/scheduler/plugins/gang/gang.go` 中的 `jobReadyFn` 函数：
```go
func jobReadyFn(obj interface{}) bool {
    ji := obj.(*api.JobInfo)
    // 检查所有 SubJob 是否 Ready
    if !ji.CheckSubJobReady() {
        return false
    }
    // 检查 Ready 的 Task 数量是否 >= MinAvailable
    return ji.ReadyTaskNum() >= ji.MinAvailable
}
```

---

## 2.2 仓库目录结构

基于当前分支（`view20260530`）的实际目录：

```
/home/luyuzhang/code/volcano/
├── cmd/                          # 二进制入口
│   ├── scheduler/                # volcano-scheduler 调度器
│   ├── controller-manager/       # volcano-controller-manager 控制器管理器
│   ├── webhook-manager/          # volcano-webhook-manager 准入控制
│   ├── agent/                    # volcano-agent 节点代理
│   ├── agent-scheduler/          # volcano-agent-scheduler 代理调度器
│   ├── network-qos/              # volcano-network-qos 网络 QoS
│   └── cli/                      # vcctl 命令行工具
├── pkg/                          # 核心 Go 库
│   ├── scheduler/                # 调度器核心
│   │   ├── scheduler.go          # 调度器主入口
│   │   ├── framework/            # 调度框架（Session、Statement、Plugin 接口）
│   │   ├── actions/              # 调度 Action（enqueue、allocate、backfill 等）
│   │   ├── plugins/              # 调度 Plugin（gang、priority、proportion 等 24 个）
│   │   ├── cache/                # 调度缓存（ClusterInfo、Informer 管理）
│   │   ├── api/                  # 内部数据结构（JobInfo、TaskInfo、NodeInfo、QueueInfo）
│   │   ├── conf/                 # 配置解析
│   │   ├── gate/                 # Feature Gate
│   │   └── metrics/              # 调度指标
│   ├── controllers/              # 控制器
│   │   ├── job/                  # Job Controller（核心作业生命周期）
│   │   ├── queue/                # Queue Controller（队列状态管理）
│   │   ├── podgroup/             # PodGroup Controller（为普通 Pod 创建 PodGroup）
│   │   ├── jobflow/              # JobFlow Controller（DAG 工作流）
│   │   ├── jobtemplate/          # JobTemplate Controller
│   │   ├── cronjob/              # CronJob Controller
│   │   ├── hypernode/            # HyperNode Controller（网络拓扑）
│   │   ├── sharding/             # Sharding Controller（控制器分片）
│   │   ├── garbagecollector/     # 垃圾回收
│   │   ├── colocationconfig/     # 混部配置
│   │   └── framework/            # 控制器框架（Controller 接口和注册）
│   ├── webhooks/                 # 准入控制
│   │   └── admission/            # 7 类资源的 Webhook 处理器
│   ├── agent/                    # Agent 逻辑
│   ├── agentscheduler/           # Agent Scheduler 逻辑
│   ├── cli/                      # CLI 实现
│   ├── features/                 # Feature Gate 定义
│   └── util/                     # 通用工具
├── staging/                      # API 类型定义
│   └── src/volcano.sh/apis/pkg/apis/
│       ├── scheduling/v1beta1/   # PodGroup、Queue
│       ├── batch/v1alpha1/       # Job、CronJob
│       ├── bus/v1alpha1/         # Command
│       ├── flow/v1alpha1/        # JobFlow、JobTemplate
│       ├── topology/v1alpha1/    # HyperNode
│       ├── training/v1alpha1/    # HyperJob
│       ├── nodeinfo/v1alpha1/    # Numatopology
│       ├── shard/v1alpha1/       # NodeShard
│       ├── config/v1alpha1/      # ColocationConfiguration
│       └── datadependency/v1alpha1/ # DataSource、DataSourceClaim
├── config/                       # CRD YAML 定义
├── installer/                    # 部署清单、Helm Chart、Dockerfile
├── docs/                         # 设计文档（30+ 设计提案）
├── example/                      # 使用示例
├── test/                         # 端到端测试
├── hack/                         # 构建和 CI 脚本
└── third_party/                  # 第三方依赖（hami、mindcluster 等）
```

### 目录职责详解

| 目录 | 系统职责 |
|------|---------|
| `cmd/scheduler/` | 调度器进程入口，初始化 Scheduler 对象并启动调度循环 |
| `cmd/controller-manager/` | 控制器管理器进程入口，启动所有注册的 Controller |
| `cmd/webhook-manager/` | Webhook 管理器进程入口，注册和启动 Admission Webhook |
| `pkg/scheduler/framework/` | 调度框架核心，定义 Session、Action、Plugin 接口、Statement 事务 |
| `pkg/scheduler/actions/` | 调度动作，每个 Action 代表调度流程的一个阶段 |
| `pkg/scheduler/plugins/` | 调度插件，每个 Plugin 实现特定的调度策略 |
| `pkg/scheduler/cache/` | 调度缓存，通过 Informer 监听集群状态并维护内存数据结构 |
| `pkg/scheduler/api/` | 调度内部 API，定义 JobInfo、TaskInfo、NodeInfo 等核心数据结构 |
| `pkg/controllers/job/` | Job Controller，管理 Volcano Job 的完整生命周期 |
| `pkg/controllers/queue/` | Queue Controller，管理 Queue 状态和层级队列 |
| `pkg/controllers/podgroup/` | PodGroup Controller，为非 Volcano Job 的 Pod 自动创建 PodGroup |
| `staging/` | API 类型定义，所有 CRD 的 Go struct 定义在此 |
| `config/crd/` | CRD YAML 清单，用于在 Kubernetes 中注册 CRD |
| `installer/helm/` | Helm Chart，包含 Scheduler、Controller、Webhook 的完整部署配置 |

---

## 2.3 系统架构总览

### 核心组件关系

```mermaid
graph TB
    subgraph "Volcano 系统"
        Scheduler["Volcano Scheduler<br/>pkg/scheduler/"]
        Controller["Volcano Controllers<br/>pkg/controllers/"]
        Webhook["Volcano Admission<br/>pkg/webhooks/"]
        CLI["vcctl CLI<br/>cmd/cli/"]
    end

    subgraph "调度器内部"
        Cache["Scheduler Cache<br/>cache/"]
        Session["Session<br/>framework/session.go"]
        Actions["Actions<br/>enqueue → allocate → backfill"]
        Plugins["Plugins<br/>gang, priority, proportion, drf, binpack..."]
        Statement["Statement<br/>framework/statement.go"]
    end

    subgraph "控制器"
        JobCtrl["Job Controller"]
        QueueCtrl["Queue Controller"]
        PGCtrl["PodGroup Controller"]
        FlowCtrl["JobFlow Controller"]
        HyperCtrl["HyperNode Controller"]
    end

    subgraph "CRD / API"
        Job["Job CRD<br/>batch/v1alpha1"]
        PG["PodGroup CRD<br/>scheduling/v1beta1"]
        Queue["Queue CRD<br/>scheduling/v1beta1"]
        Command["Command CRD<br/>bus/v1alpha1"]
        HyperNode["HyperNode CRD<br/>topology/v1alpha1"]
        HyperJob["HyperJob CRD<br/>training/v1alpha1"]
        NumaTopo["Numatopology CRD<br/>nodeinfo/v1alpha1"]
        JobFlow["JobFlow CRD<br/>flow/v1alpha1"]
    end

    subgraph "Kubernetes"
        KAPI["K8s API Server"]
        KNode["Node / Pod / Namespace"]
        K8sScheduler["kube-scheduler（默认不使用）"]
    end

    CLI -->|"创建/查询"| Job
    Controller -->|"Watch + Reconcile"| Job
    Controller -->|"创建"| PG
    Controller -->|"管理状态"| Queue
    Webhook -->|"Mutate + Validate"| KAPI
    Scheduler -->|"读取"| Cache
    Cache -->|"Informer 监听"| KAPI
    Session -->|"快照"| Cache
    Actions -->|"调用"| Plugins
    Actions -->|"操作"| Statement
    Statement -->|"Commit: Bind/Evict"| Cache
    Cache -->|"写回"| KAPI
    KAPI -->|"调度结果"| KNode
```

### 数据流

```mermaid
sequenceDiagram
    participant User as 用户
    participant API as K8s API Server
    participant JobCtrl as Job Controller
    participant PGCtrl as PodGroup Controller
    participant Webhook as Admission Webhook
    participant SchedCache as Scheduler Cache
    participant Session as Session
    participant Action as Action
    participant Plugin as Plugin

    User->>API: 创建 Volcano Job
    Webhook->>Webhook: Mutate (默认值) + Validate (校验)
    API->>JobCtrl: Job 事件
    JobCtrl->>JobCtrl: initiateJob()
    JobCtrl->>API: 创建 PodGroup
    API->>SchedCache: PodGroup Informer 通知
    SchedCache->>SchedCache: 更新内存状态

    loop 每个调度周期
        SchedCache->>Session: Snapshot() 快照
        Session->>Plugin: OnSessionOpen() 注册回调
        Action->>Session: Execute()
        Action->>Plugin: 调用 JobOrderFn / PredicateFn / NodeOrderFn
        Action->>Session: Allocate / Pipeline
        Session->>SchedCache: Commit: Bind Pod to Node
        Session->>Plugin: OnSessionClose()
        SchedCache->>API: 写回 PodGroup Status
    end

    JobCtrl->>JobCtrl: Watch PodGroup Status
    JobCtrl->>API: PodGroup 不再 Pending → 创建 Pod
    API->>SchedCache: Pod Informer 通知
    SchedCache->>Session: 下一轮调度分配 Pod
```

---

## 2.4 API / CRD 设计

### 2.4.1 PodGroup

**API Group**: `scheduling.volcano.sh/v1beta1`
**Scope**: Namespaced
**源码**: `staging/src/volcano.sh/apis/pkg/apis/scheduling/v1beta1/types.go`

PodGroup 是 Gang Scheduling 的核心抽象，将多个 Pod 组织为一个调度单元。

#### PodGroupSpec 核心字段

| 字段 | 类型 | 说明 |
|------|------|------|
| `minMember` | `int32` | 最少需要运行的 Pod 数量。集群资源不足时，Scheduler 不会调度任何 Pod。 |
| `minTaskMember` | `map[string]int32` | 每个 Task 的最少 Pod 数量（已被 SubGroupPolicy 取代）。 |
| `queue` | `string` | 目标队列名，默认 `"default"`。 |
| `priorityClassName` | `string` | PriorityClass 名称。 |
| `minResources` | `*v1.ResourceList` | 最少资源需求，Scheduler 在 enqueue 阶段检查。 |
| `networkTopology` | `*NetworkTopologySpec` | 网络拓扑约束。 |
| `subGroupPolicy` | `[]SubGroupPolicySpec` | Sub-Group Gang Scheduling 策略。 |

#### PodGroupStatus 核心字段

| 字段 | 类型 | 说明 |
|------|------|------|
| `phase` | `PodGroupPhase` | 当前阶段：`Pending` → `Inqueue` → `Running` → `Completed`/`Unknown` |
| `conditions` | `[]PodGroupCondition` | 条件详情（Scheduled、Unschedulable） |
| `running` | `int32` | 运行中的 Pod 数量 |
| `succeeded` | `int32` | 成功的 Pod 数量 |
| `failed` | `int32` | 失败的 Pod 数量 |

#### PodGroup 生命周期语义

```mermaid
stateDiagram-v2
    Pending --> Inqueue: enqueue Action 允许入队
    Inqueue --> Running: allocate Action 分配资源
    Running --> Completed: 所有 Task 完成
    Running --> Unknown: 部分 Task 异常
    Unknown --> Inqueue: 重新调度
    Inqueue --> Pending: 资源不足退回
```

- **Pending**：初始状态，等待 Scheduler 的 enqueue Action 评估资源。
- **Inqueue**：已入队，等待 allocate Action 分配具体 Node。
- **Running**：已分配资源，Pod 正在运行。
- **Completed**：所有 Task 完成。
- **Unknown**：异常状态。

#### 示例 YAML

```yaml
apiVersion: scheduling.volcano.sh/v1beta1
kind: PodGroup
metadata:
  name: my-training-job
  namespace: default
spec:
  minMember: 4          # 至少需要 4 个 Pod 同时运行
  minResources:         # 最少需要这些资源
    cpu: "16"
    memory: "64Gi"
    nvidia.com/gpu: "4"
  queue: "ai-training"  # 提交到 ai-training 队列
  priorityClassName: "high-priority"
  networkTopology:
    mode: "hard"        # 严格要求在同一拓扑域
    highestTierAllowed: 1  # 最多跨 1 层拓扑（如同机架）
```

---

### 2.4.2 Queue

**API Group**: `scheduling.volcano.sh/v1beta1`
**Scope**: Cluster-scoped
**源码**: `staging/src/volcano.sh/apis/pkg/apis/scheduling/v1beta1/types.go`

Queue 是多租户资源管理的核心抽象。

#### QueueSpec 核心字段

| 字段 | 类型 | 说明 |
|------|------|------|
| `weight` | `int32` | 队列权重，用于 DRF/Proportion 公平调度。默认 1，范围 1-65535。 |
| `capability` | `v1.ResourceList` | 队列最大资源容量。 |
| `reclaimable` | `*bool` | 是否允许其他队列回收此队列的资源。默认 `true`。 |
| `guarantee` | `Guarantee` | 队列保留资源（ResourceList）。 |
| `deserved` | `v1.ResourceList` | 用户配置的可共享资源（可被回收）。 |
| `priority` | `int32` | 队列优先级，越高越先调度、越晚被回收。 |
| `parent` | `string` | 父队列名，用于层级队列。 |
| `dequeueStrategy` | `DequeueStrategy` | 出队策略：`fifo`（严格 FIFO）或 `traverse`（跳过不可调度的 Job）。 |
| `affinity` | `*Affinity` | 节点组亲和/反亲和。 |
| `extendClusters` | `[]Cluster` | 外部集群，用于多集群 Job 分发。 |

#### QueueStatus 核心字段

| 字段 | 类型 | 说明 |
|------|------|------|
| `state` | `QueueState` | 队列状态：`Open`、`Closed`、`Closing`、`Unknown` |
| `allocated` | `v1.ResourceList` | 当前已分配的资源 |
| `pending` | `int32` | Pending PodGroup 数量 |
| `running` | `int32` | Running PodGroup 数量 |
| `inqueue` | `int32` | Inqueue PodGroup 数量 |

#### Queue 资源约束关系

源码中的校验逻辑（`pkg/webhooks/admission/queues/validate/validate_queue.go`）强制要求：
```
guarantee <= deserved <= capability
```

#### 层级队列示例

```yaml
# 父队列
apiVersion: scheduling.volcano.sh/v1beta1
kind: Queue
metadata:
  name: root
spec:
  capability:
    cpu: "1000"
    memory: "4000Gi"
---
# 子队列 - AI 训练
apiVersion: scheduling.volcano.sh/v1beta1
kind: Queue
metadata:
  name: ai-training
  annotations:
    volcano.sh/hierarchy: "root/ai-training"
    volcano.sh/hierarchy-weights: "1/1"
spec:
  parent: root
  weight: 2
  capability:
    cpu: "500"
    memory: "2000Gi"
  deserved:
    cpu: "300"
    memory: "1200Gi"
---
# 子队列 - AI 推理
apiVersion: scheduling.volcano.sh/v1beta1
kind: Queue
metadata:
  name: ai-inference
  annotations:
    volcano.sh/hierarchy: "root/ai-inference"
    volcano.sh/hierarchy-weights: "1/1"
spec:
  parent: root
  weight: 1
  capability:
    cpu: "500"
    memory: "2000Gi"
```

---

### 2.4.3 Job

**API Group**: `batch.volcano.sh/v1alpha1`
**Scope**: Namespaced
**Short Names**: `vcjob`, `vj`
**源码**: `staging/src/volcano.sh/apis/pkg/apis/batch/v1alpha1/job.go`

Job 是 Volcano 的核心作业 CRD，支持多 Task 定义和完整的生命周期管理。

#### JobSpec 核心字段

| 字段 | 类型 | 说明 |
|------|------|------|
| `schedulerName` | `string` | 调度器名称，Mutating Webhook 默认设为 Volcano Scheduler。 |
| `minAvailable` | `int32` | 最少需要运行的 Pod 总数。Mutating Webhook 默认设为所有 Task replicas 之和。 |
| `tasks` | `[]TaskSpec` | Task 定义列表，至少 1 个。 |
| `policies` | `[]LifecyclePolicy` | 默认生命周期策略。 |
| `plugins` | `map[string][]string` | Job 插件（如 `svc`、`ssh`、`pytorch`、`mpi`）。 |
| `queue` | `string` | 目标队列，默认 `"default"`。 |
| `maxRetry` | `int32` | 最大重试次数，默认 3。 |
| `minSuccess` | `*int32` | 最少成功 Pod 数。 |
| `networkTopology` | `*NetworkTopologySpec` | 网络拓扑约束。 |
| `priorityClassName` | `string` | PriorityClass 名称。 |

#### TaskSpec 核心字段

| 字段 | 类型 | 说明 |
|------|------|------|
| `name` | `string` | Task 名称，如 `worker`、`ps`、`master`。 |
| `replicas` | `int32` | Pod 副本数。 |
| `minAvailable` | `*int32` | 此 Task 最少可用 Pod 数。Mutating Webhook 默认设为 replicas。 |
| `template` | `v1.PodTemplateSpec` | Pod 模板。 |
| `policies` | `[]LifecyclePolicy` | Task 级生命周期策略。 |
| `topologyPolicy` | `NumaPolicy` | NUMA 策略：`none`、`best-effort`、`restricted`、`single-numa-node`。 |
| `dependsOn` | `*DependsOn` | Task 依赖（DAG）。 |
| `partitionPolicy` | `*PartitionPolicySpec` | 分区策略。 |

#### LifecyclePolicy

定义了作业的自动故障恢复策略：

| 字段 | 说明 |
|------|------|
| `event` | 触发事件：`PodFailed`、`PodEvicted`、`PodPending`、`PodRunning`、`TaskCompleted`、`*`（通配） |
| `action` | 执行动作：`RestartJob`、`RestartTask`、`RestartPod`、`RestartPartition`、`AbortJob`、`TerminateJob`、`CompleteJob`、`ResumeJob` |
| `exitCode` | 容器退出码触发 |
| `timeout` | 延迟执行的超时时间 |

#### 示例 YAML

```yaml
apiVersion: batch.volcano.sh/v1alpha1
kind: Job
metadata:
  name: pytorch-distributed-training
spec:
  minAvailable: 4
  queue: "ai-training"
  schedulerName: volcano
  plugins:
    svc: []
    ssh: []
    pytorch: ["--master=master-0"]
  policies:
    - event: PodFailed
      action: RestartJob
  tasks:
    - name: master
      replicas: 1
      minAvailable: 1
      template:
        spec:
          containers:
            - name: pytorch
              image: pytorch:latest
              resources:
                requests:
                  cpu: "4"
                  memory: "8Gi"
                  nvidia.com/gpu: "1"
    - name: worker
      replicas: 3
      minAvailable: 3
      template:
        spec:
          containers:
            - name: pytorch
              image: pytorch:latest
              resources:
                requests:
                  cpu: "8"
                  memory: "16Gi"
                  nvidia.com/gpu: "2"
```

---

### 2.4.4 Command

**API Group**: `bus.volcano.sh/v1alpha1`
**源码**: `staging/src/volcano.sh/apis/pkg/apis/bus/v1alpha1/commands.go`

Command 是命令式控制 CRD，用于向 Job 或 Queue 发送指令。

```yaml
apiVersion: bus.volcano.sh/v1alpha1
kind: Command
metadata:
  name: restart-my-job
spec:
  action: RestartJob
  target:
    apiVersion: batch.volcano.sh/v1alpha1
    kind: Job
    name: my-job
    uid: "..."
  reason: "UserRequested"
  message: "User requested job restart"
```

支持的 Action：`AbortJob`、`RestartJob`、`RestartTask`、`RestartPod`、`RestartPartition`、`TerminateJob`、`CompleteJob`、`ResumeJob`、`SyncJob`、`EnqueueJob`、`SyncQueue`、`OpenQueue`、`CloseQueue`。

源码位置：`staging/src/volcano.sh/apis/pkg/apis/bus/v1alpha1/actions.go`

---

### 2.4.5 HyperNode

**API Group**: `topology.volcano.sh/v1alpha1`
**Scope**: Cluster-scoped
**源码**: `staging/src/volcano.sh/apis/pkg/apis/topology/v1alpha1/hypernode_types.go`

HyperNode 用于定义网络拓扑层级结构，支持网络拓扑感知调度。

#### HyperNodeSpec 核心字段

| 字段 | 类型 | 说明 |
|------|------|------|
| `tier` | `int` | 拓扑层级（0=叶子节点/物理节点，1=机架，2=行，3=数据中心...） |
| `tierName` | `string` | 层级名称，如 `rack`、`row`、`dc` |
| `members` | `[]MemberSpec` | 成员列表，支持 Node 或子 HyperNode |

#### MemberSpec

| 字段 | 类型 | 说明 |
|------|------|------|
| `type` | `MemberType` | `Node`（物理节点）或 `HyperNode`（子拓扑节点） |
| `selector` | `MemberSelector` | 成员选择器：`exactMatch`（精确匹配）、`regexMatch`（正则匹配）、`labelMatch`（标签匹配） |

#### 示例 YAML

```yaml
# 定义一个机架级 HyperNode
apiVersion: topology.volcano.sh/v1alpha1
kind: HyperNode
metadata:
  name: rack-01
spec:
  tier: 1
  tierName: rack
  members:
    - type: Node
      selector:
        labelMatch:
          matchLabels:
            topology.kubernetes.io/rack: rack-01
---
# 定义一个行级 HyperNode（包含多个机架）
apiVersion: topology.volcano.sh/v1alpha1
kind: HyperNode
metadata:
  name: row-01
spec:
  tier: 2
  tierName: row
  members:
    - type: HyperNode
      selector:
        exactMatch:
          name: rack-01
    - type: HyperNode
      selector:
        exactMatch:
          name: rack-02
```

---

### 2.4.6 Numatopology

**API Group**: `nodeinfo.volcano.sh/v1alpha1`
**Scope**: Cluster-scoped
**源码**: `staging/src/volcano.sh/apis/pkg/apis/nodeinfo/v1alpha1/numatopo_types.go`

Numatopology 记录节点的 NUMA 拓扑信息，由节点上的 Agent 上报。

#### NumatopoSpec 核心字段

| 字段 | 类型 | 说明 |
|------|------|------|
| `policies` | `map[PolicyName]string` | 管理策略：`CPUManagerPolicy`、`TopologyManagerPolicy` |
| `numares` | `map[string]ResourceInfo` | 每种资源的 NUMA 信息 |
| `cpuDetail` | `map[string]CPUInfo` | CPU 拓扑详情（每个 CPU 的 NUMA Node、Socket、Core） |

---

### 2.4.7 其他 CRD

| CRD | API Group | 说明 |
|------|-----------|------|
| `CronJob` | `batch/v1alpha1` | 定时任务，类似 K8s CronJob 但创建 Volcano Job |
| `JobFlow` | `flow/v1alpha1` | DAG 工作流，管理多个 Job 的依赖关系 |
| `JobTemplate` | `flow/v1alpha1` | Job 模板，被 JobFlow 引用 |
| `HyperJob` | `training/v1alpha1` | 超级任务，包含多个 ReplicatedJob，支持跨集群调度 |
| `NodeShard` | `shard/v1alpha1` | 节点分片，用于控制器水平扩展 |
| `ColocationConfiguration` | `config/v1alpha1` | 混部配置（MemoryQoS 等） |
| `DataSource` / `DataSourceClaim` | `datadependency/v1alpha1` | 数据源管理 |

---

## 2.5 Scheduler 核心流程

### 2.5.1 调度器启动入口

**源码**: `cmd/scheduler/main.go` → `pkg/scheduler/scheduler.go`

启动流程：
1. 解析命令行参数（`--scheduler-conf`、`--schedule-period` 等）
2. 创建 `Scheduler` 对象
3. 初始化 `SchedulerCache`（`schedcache.New()`）
4. 设置配置文件监听（`watchSchedulerConf()`）
5. 启动 Cache（`pc.cache.Run(stopCh)`，启动所有 Informer）
6. 启动调度循环（`go wait.Until(pc.runOnce, pc.schedulePeriod, stopCh)`）

### 2.5.2 默认配置

**源码**: `pkg/scheduler/util.go`

```yaml
actions: "enqueue, allocate, backfill"
tiers:
- plugins:
  - name: priority
  - name: gang
  - name: conformance
- plugins:
  - name: overcommit
  - name: drf
  - name: predicates
  - name: proportion
  - name: nodeorder
```

### 2.5.3 调度周期（runOnce）

**源码**: `pkg/scheduler/scheduler.go` 第 124-153 行

每个调度周期的流程：

```mermaid
flowchart TD
    A["runOnce()"] --> B["加锁，复制当前 actions/plugins/configurations"]
    B --> C["构建 EnabledActionMap"]
    C --> D["OpenSession(cache, plugins, configurations)"]
    D --> E["遍历所有 Action"]
    E --> F["action.Execute(ssn)"]
    F --> G{"还有下一个 Action?"}
    G -->|是| E
    G -->|否| H["CloseSession(ssn)"]
    H --> I["等待下一个调度周期"]
```

### 2.5.4 Session 生命周期

**源码**: `pkg/scheduler/framework/session.go`

#### OpenSession 流程

```mermaid
flowchart TD
    A["OpenSession(cache, plugins, configurations)"] --> B["cache.OnSessionOpen()"]
    B --> C["创建 Session 对象（UID、空函数 map）"]
    C --> D["cache.Snapshot() → ClusterInfo 快照"]
    D --> E["记录旧 PodGroup 状态"]
    E --> F["处理 HyperNodes（添加虚拟顶层节点、解析层级）"]
    F --> G["遍历 Tiers 和 Plugins"]
    G --> H["GetPluginBuilder(name) 获取工厂"]
    H --> I["创建 Plugin 实例"]
    I --> J["plugin.OnSessionOpen(ssn) 注册回调"]
    J --> K{"还有下一个 Plugin?"}
    K -->|是| H
    K -->|否| L["ssn.InitCycleState()"]
    L --> M["返回 Session"]
```

Session 的核心数据结构：

```go
type Session struct {
    UID   uuid.UUID
    // 集群状态快照
    Jobs     map[api.JobID]*api.JobInfo
    Nodes    map[string]*api.NodeInfo
    Queues   map[api.QueueID]*api.QueueInfo
    NodeList []*api.NodeInfo
    TotalResource *api.Resource
    HyperNodes map[string]*api.HyperNodeInfo
    
    // 插件回调函数
    jobOrderFns      map[string]api.CompareFn
    queueOrderFns    map[string]api.CompareFn
    taskOrderFns     map[string]api.CompareFn
    predicateFns     map[string]api.PredicateFn
    nodeOrderFns     map[string]api.NodeOrderFn
    preemptableFns   map[string]api.EvictableFn
    reclaimableFns   map[string]api.EvictableFn
    jobReadyFns      map[string]api.ValidateFn
    overusedFns      map[string]api.ValidateFn
    allocatableFns   map[string]api.AllocatableFn
    // ... 更多回调
}
```

#### CloseSession 流程

**源码**: `pkg/scheduler/framework/session.go` 第 558 行

1. 调用每个 Plugin 的 `OnSessionClose(ssn)`
2. `JobUpdater.UpdateAll()` — 计算最终 PodGroup 状态，写回 Cache
3. `updateQueueStatus()` — 计算队列已分配资源，写回 Cache
4. `cache.OnSessionClose()` — 将 Bind/Evict 请求发送到 API Server

### 2.5.5 Action 执行顺序

**源码**: `pkg/scheduler/actions/factory.go`

内置 Action 注册：

```go
func init() {
    framework.RegisterAction(reclaim.New())
    framework.RegisterAction(allocate.New())
    framework.RegisterAction(backfill.New())
    framework.RegisterAction(preempt.New())
    framework.RegisterAction(gangpreempt.New())
    framework.RegisterAction(gangreclaim.New())
    framework.RegisterAction(enqueue.New())
    framework.RegisterAction(shuffle.New())
}
```

默认执行顺序：`enqueue` → `allocate` → `backfill`

| Action | 职责 |
|--------|------|
| `enqueue` | 将 Pending 的 PodGroup 入队到 Scheduler，检查队列资源是否满足 |
| `allocate` | 为 Inqueue 的 PodGroup 分配具体 Node，执行 Predicate → Score → Allocate |
| `backfill` | 回填调度，将剩余的小任务填充到有碎片资源的 Node |
| `preempt` | 抢占调度，高优先级任务抢占低优先级任务的资源 |
| `reclaim` | 资源回收，当一个队列的资源使用超过 deserved 时，回收其多余资源 |
| `gangpreempt` | Gang 感知的抢占，整体抢占一个 Job 的资源 |
| `gangreclaim` | Gang 感知的回收，整体回收一个 Job 的资源 |
| `shuffle` | 重新排序 Job，用于响应优先级变化 |

### 2.5.6 Allocate Action 核心逻辑

**源码**: `pkg/scheduler/actions/allocate/allocate.go`

```mermaid
flowchart TD
    A["allocate.Execute(ssn)"] --> B["构建 allocateContext"]
    B --> C["获取所有 Queue（按 QueueOrderFn 排序）"]
    C --> D["选择下一个 Queue"]
    D --> E["获取 Queue 中的 Job（按 JobOrderFn 排序）"]
    E --> F["选择下一个 Job"]
    F --> G["获取 Job 的 Task（按 TaskOrderFn 排序）"]
    G --> H["选择下一个 Task"]
    H --> I["遍历 Node 列表"]
    I --> J["PredicateFn(task, node) 过滤"]
    J --> K{"通过过滤?"}
    K -->|否| I
    K -->|是| L["NodeOrderFn(task, node) 打分"]
    L --> M["选择得分最高的 Node"]
    M --> N["Statement.Allocate(task, node)"]
    N --> O{"JobReady?"}
    O -->|是| P["Commit: Bind 所有已分配的 Task"]
    O -->|否| Q{"还有下一个 Task?"}
    Q -->|是| H
    Q -->|否| R{"还有下一个 Job?"}
    R -->|是| E
    R -->|否| S{"还有下一个 Queue?"}
    S -->|是| D
    S -->|否| T["结束"]
```

### 2.5.7 Predicate / Score / Allocate 实现关系

**Predicate（过滤）**：
- `ssn.PredicateFn(task, node)` 遍历所有 Tier 的所有 Plugin，调用注册的 `PredicateFn`。
- 如果任何一个 Predicate 返回 Error，该 Node 被过滤掉。

**Score（打分）**：
- `ssn.NodeOrderFn(task, node)` 遍历所有 Plugin 的 `NodeOrderFn`，累加得分。
- `ssn.BatchNodeOrderFn(task, nodes)` 一次性对所有 Node 打分（更高效）。

**Allocate（分配）**：
- `ssn.Allocate(task, node)` 通过 Statement 对象执行分配。
- 更新 Task 状态为 `Allocated`，记录 NodeName。
- 如果 `JobReady()` 返回 true，立即 Dispatch 所有已分配的 Task（发送 Bind 请求）。

**Statement 事务语义**（`pkg/scheduler/framework/statement.go`）：
- `Commit()`：提交所有操作（Bind、Evict、Pipeline）
- `Discard()`：回滚所有操作（UnAllocate、UnEvict、UnPipeline）
- 支持 `Merge()` 合并多个 Statement

### 2.5.8 调度失败处理

当 Predicate 失败时：
1. 记录 `NodeFitErrors`（`JobInfo.NodesFitErrors`）
2. 更新 PodGroup Condition 为 `Unschedulable`
3. Pod 保持 Pending 状态，等待下一轮调度

当资源不足时：
1. enqueue Action 检查 `minResources` 是否满足，不满足则保持 Pending
2. allocate Action 的 Predicate 全部失败，Task 无法分配
3. 如果设置了 SLA 等待时间，超时后强制入队

---

## 2.6 Action 与 Plugin 机制

### 2.6.1 Action 是什么

Action 是调度流程的**阶段**，代表调度器在一个调度周期中要执行的操作。每个 Action 实现 `framework.Action` 接口：

```go
// 源码: pkg/scheduler/framework/interface.go
type Action interface {
    Name() string
    Initialize()
    Execute(ssn *Session)
    UnInitialize()
}
```

Action 通过调用 Session 上的方法（如 `ssn.QueueOrderFn()`、`ssn.PredicateFn()`、`ssn.Allocate()`）来执行调度决策，这些方法会触发 Plugin 注册的回调。

### 2.6.2 Plugin 是什么

Plugin 是调度策略的**实现**，通过注册回调函数来影响调度决策。每个 Plugin 实现 `framework.Plugin` 接口：

```go
// 源码: pkg/scheduler/framework/interface.go
type Plugin interface {
    Name() string
    OnSessionOpen(ssn *Session)
    OnSessionClose(ssn *Session)
}
```

在 `OnSessionOpen` 中，Plugin 通过 `ssn.AddXxxFn()` 注册回调函数。例如：

```go
// 源码: pkg/scheduler/plugins/gang/gang.go
func (gp *gangPlugin) OnSessionOpen(ssn *framework.Session) {
    ssn.AddJobValidFn(gp.Name(), gp.jobValidFn)
    ssn.AddJobReadyFn(gp.Name(), gp.jobReadyFn)
    ssn.AddPreemptableFn(gp.Name(), gp.preemptableFn)
    ssn.AddJobOrderFn(gp.Name(), gp.jobOrderFn)
    // ...
}
```

### 2.6.3 Action 和 Plugin 的调用关系

```mermaid
graph LR
    subgraph "Action 层"
        Enqueue["enqueue Action"]
        Allocate["allocate Action"]
        Backfill["backfill Action"]
        Preempt["preempt Action"]
    end

    subgraph "Session 方法"
        JO["ssn.JobOrderFn()"]
        QO["ssn.QueueOrderFn()"]
        Pred["ssn.PredicateFn()"]
        NO["ssn.NodeOrderFn()"]
        Alloc["ssn.Allocate()"]
        Ready["ssn.JobReady()"]
        Preem["ssn.Preemptable()"]
        Rec["ssn.Reclaimable()"]
    end

    subgraph "Plugin 层"
        Gang["gang Plugin"]
        Priority["priority Plugin"]
        Proportion["proportion Plugin"]
        DRF["drf Plugin"]
        Predicates["predicates Plugin"]
        NodeOrder["nodeorder Plugin"]
        Binpack["binpack Plugin"]
    end

    Enqueue --> JO
    Enqueue --> QO
    Allocate --> JO
    Allocate --> Pred
    Allocate --> NO
    Allocate --> Alloc
    Allocate --> Ready
    Preempt --> Preem
    Preempt --> Rec

    JO --> Gang
    JO --> Priority
    JO --> DRF
    QO --> Proportion
    QO --> DRF
    Pred --> Predicates
    NO --> NodeOrder
    NO --> Binpack
    Ready --> Gang
    Preem --> Gang
    Preem --> Priority
    Preem --> DRF
```

### 2.6.4 Plugin Tier 系统

Plugin 按 Tier 分组，Tier 0 的 Plugin 优先执行。如果 Tier 0 的 Plugin 已给出确定性结果，Tier 1 的 Plugin 不会被调用。

源码位置：`pkg/scheduler/framework/session_plugins.go`

例如默认配置中的两层 Tier：
```yaml
tiers:
- plugins:           # Tier 0: 高优先级
  - name: priority
  - name: gang
  - name: conformance
- plugins:           # Tier 1: 一般优先级
  - name: drf
  - name: predicates
  - name: proportion
  - name: nodeorder
```

### 2.6.5 各 Plugin 作用详解

| Plugin | 核心作用 | 注册的关键回调 |
|--------|---------|---------------|
| **gang** | Gang Scheduling，保证任务整体调度 | JobValidFn、JobReadyFn、PreemptableFn、JobOrderFn、JobPipelinedFn |
| **priority** | 优先级排序和抢占 | TaskOrderFn、JobOrderFn、PreemptableFn、JobStarvingFn |
| **proportion** | 队列级资源比例分配 | QueueOrderFn、ReclaimableFn、OverusedFn、AllocatableFn、JobEnqueueableFn |
| **capacity** | 层级队列容量管理（proportion 的增强版） | ReclaimableFn、AllocatableFn、QueueOrderFn、JobEnqueueableFn |
| **drf** | DRF 公平调度 | JobOrderFn（按 dominant share 排序）、PreemptableFn、QueueOrderFn（HDRF） |
| **binpack** | 装箱优化，提高资源利用率 | NodeOrderFn（已使用的 Node 得分更高） |
| **nodeorder** | K8s 原生节点打分 | NodeOrderFn、BatchNodeOrderFn |
| **predicates** | K8s 原生节点过滤 | PrePredicateFn、PredicateFn、BatchNodeOrderFn |
| **numa-aware** | NUMA 拓扑感知 | PredicateFn（NUMA 策略检查）、BatchNodeOrderFn（NUMA 节点评分） |
| **task-topology** | 任务内亲和/反亲和 | TaskOrderFn、NodeOrderFn |
| **deviceshare** | GPU/NPU 设备共享 | PredicateFn（设备可用性检查）、NodeOrderFn、BatchNodeOrderFn |
| **network-topology-aware** | 网络拓扑感知（HyperNode） | HyperNodeOrderFn、BatchNodeOrderFn、HyperNodeGradientForJobFn |
| **conformance** | 保护系统关键 Pod | PreemptableFn、ReclaimableFn（过滤 kube-system Pod） |
| **cdp** | 冷却保护 | PreemptableFn、ReclaimableFn（过滤冷却期内的 Pod） |
| **extender** | 外部 HTTP 扩展 | 可配置的所有回调 |
| **nodegroup** | 队列到节点组的亲和 | PredicateFn、NodeOrderFn |
| **overcommit** | 超额提交 | JobEnqueueableFn（允许超过 idle 的 1.2 倍入队） |
| **pdb** | PDB 感知 | VictimTasksFns、ReclaimableFn、PreemptableFn |
| **sla** | SLA 等待时间保障 | JobOrderFn（最早 deadline 优先）、JobEnqueueableFn、JobPipelinedFn |
| **tdm** | 时分复用 | PredicateFn、NodeOrderFn、PreemptableFn、VictimTasksFns |
| **usage** | 实时资源使用率 | PredicateFn（拒绝过载 Node）、NodeOrderFn（偏好空闲 Node） |
| **resource-strategy-fit** | 资源策略打分 | PredicateFn、NodeOrderFn（支持 MostAllocated/LeastAllocated/SRA） |
| **resourcequota** | ResourceQuota 准入 | JobEnqueueableFn |
| **rescheduling** | 定期重调度 | VictimTasksFns |

### 2.6.6 如何扩展一个自定义插件

**方式一：编译时注册**

1. 在 `pkg/scheduler/plugins/` 下创建新目录。
2. 实现 `framework.Plugin` 接口。
3. 在 `pkg/scheduler/plugins/factory.go` 的 `init()` 中注册：

```go
framework.RegisterPluginBuilder("my-plugin", New)
```

**方式二：运行时加载（.so 动态库）**

```go
// 源码: pkg/scheduler/plugins/factory.go
func LoadCustomPlugins(path string) error {
    // 加载 .so 文件中的 "New" 符号
}
```

**方式三：外部扩展（extender 插件）**

通过 HTTP 接口调用外部服务，无需修改 Volcano 代码：

```yaml
tiers:
- plugins:
  - name: extender
    arguments:
      extender.urlPrefix: "http://my-scheduler:8080"
      extender.httpTimeout: 5s
      extender.verbs: "predicate,prioritize,preemptable"
```

示例：`example/custom-plugin/`

---

## 2.7 Controller / Webhook 核心逻辑

### 2.7.1 Job Controller

**源码**: `pkg/controllers/job/`

#### 架构

```mermaid
graph TB
    subgraph "Job Controller"
        Worker1["Worker 1<br/>(hash 分区)"]
        Worker2["Worker 2"]
        WorkerN["Worker N"]
        CmdQueue["Command Queue"]
        ErrTasks["Error Tasks Queue"]
    end

    subgraph "Informer"
        JobInformer["Job Informer"]
        PodInformer["Pod Informer"]
        PGInformer["PodGroup Informer"]
        CmdInformer["Command Informer"]
    end

    subgraph "状态机"
        StateFactory["State Factory"]
        Pending["Pending State"]
        Running["Running State"]
        Restarting["Restarting State"]
        Terminating["Terminating State"]
        Completed["Completed State"]
    end

    JobInformer --> Worker1
    PodInformer --> Worker2
    PGInformer --> WorkerN
    CmdInformer --> CmdQueue
    Worker1 --> StateFactory
    StateFactory --> Pending
    StateFactory --> Running
    StateFactory --> Restarting
    StateFactory --> Terminating
    StateFactory --> Completed
```

#### 核心调谐流程（syncJob）

**源码**: `pkg/controllers/job/job_controller_actions.go`

1. 检查 Job 是否正在删除（`DeletionTimestamp`）
2. 如果未初始化：调用 `initiateJob()`
   - 设置 Status 为 Pending
   - 执行插件 `OnJobAdd` 钩子
   - 创建 PVC
   - **创建 PodGroup**（这是与 Scheduler 交互的关键）
3. 如果已初始化：调用 `initOnJobUpdate()`
4. 检查 PodGroup 状态 —— 如果 PodGroup 不是 Pending，设置 `syncTask = true`
5. 如果 `syncTask = true`：
   - 比较期望副本数和现有 Pod
   - 并发创建缺少的 Pod（尊重 DependsOn 依赖）
   - 并发删除多余的 Pod
6. 更新 Job Status（pending/running/succeeded/failed/terminating/unknown 计数）

#### Job 状态机

**源码**: `pkg/controllers/job/state/`

```mermaid
stateDiagram-v2
    [*] --> Pending: 创建 Job
    
    Pending --> Running: SyncJobAction<br/>(Running+Succeeded+Failed >= MinAvailable)
    Pending --> Restarting: RestartJobAction
    Pending --> Aborting: AbortJobAction
    Pending --> Terminating: TerminateJobAction
    
    Running --> Completed: SyncJobAction<br/>(所有 Task 完成且 Succeeded >= MinAvailable)
    Running --> Failed: SyncJobAction<br/>(所有 Task 完成但 Succeeded < MinAvailable)
    Running --> Pending: SyncJobAction<br/>(太多 Pending Pod)
    Running --> Restarting: RestartJobAction
    Running --> Aborting: AbortJobAction
    Running --> Terminating: TerminateJobAction
    
    Restarting --> Pending: SyncJobAction<br/>(total-Terminating >= MinAvailable)
    Restarting --> Failed: SyncJobAction<br/>(RetryCount >= MaxRetry)
    
    Terminating --> Terminated: KillJob<br/>(无存活 Pod)
    
    Completing --> Completed: KillJob<br/>(无存活 Pod)
    
    Aborting --> Restarting: ResumeJobAction
    Aborting --> Aborted: KillJob<br/>(无存活 Pod)
    
    Aborted --> Restarting: ResumeJobAction
    
    Completed --> [*]
    Failed --> [*]
    Terminated --> [*]
```

#### 策略引擎

**源码**: `pkg/controllers/job/job_controller_util.go` 中的 `applyPolicies`

当一个事件到达时，策略引擎按以下优先级决定执行的 Action：

1. 如果是 Command 指定的 Action → 直接执行
2. 如果是内部事件（OutOfSync、CommandIssued、PodRunning）→ SyncJobAction
3. 如果 JobVersion 不匹配 → SyncJobAction
4. 匹配 Task 级策略 → Task 级 Action
5. 匹配 Job 级策略 → Job 级 Action
6. 默认 → SyncJobAction

#### 插件系统

**源码**: `pkg/controllers/job/job_controller_plugins.go`

Job Controller 有 4 个生命周期钩子：
- `OnPodCreate` — 创建 Pod 前
- `OnJobAdd` — Job 初始化时
- `OnJobDelete` — Job 删除时
- `OnJobUpdate` — Job 更新时

内置插件包括：`svc`（Service）、`ssh`（SSH 配置）、`mpi`、`tensorflow`、`pytorch`、`ray`、`env`（环境变量）等。

源码位置：`pkg/controllers/job/plugins/`

---

### 2.7.2 Queue Controller

**源码**: `pkg/controllers/queue/`

#### 核心逻辑

Queue Controller 监听 Queue、PodGroup、Command 事件，维护队列状态。

核心调谐（`syncQueue`）：
1. 确保每个队列有父队列（默认为 "root"）
2. 遍历队列中的所有 PodGroup，按 Phase 统计
3. 更新队列 Metrics
4. 同步层级队列状态（父队列关闭时关闭子队列）

#### Queue 状态机

```mermaid
stateDiagram-v2
    [*] --> Open: 创建 Queue
    Open --> Closing: CloseQueueAction<br/>(有 PodGroup)
    Open --> Closed: CloseQueueAction<br/>(无 PodGroup)
    Closing --> Closed: 所有 PodGroup 完成
    Closing --> Open: OpenQueueAction
    Closed --> Open: OpenQueueAction
```

---

### 2.7.3 PodGroup Controller

**源码**: `pkg/controllers/podgroup/`

PodGroup Controller 的特殊作用：**为非 Volcano Job 的普通 Pod 自动创建 PodGroup**。

这使得 Deployment、StatefulSet 等 K8s 原生工作负载也能使用 Volcano 的 Gang Scheduling。

流程：
1. 监听 Pod 事件
2. 如果 Pod 的 `schedulerName` 匹配 Volcano Scheduler 且没有 `KubeGroupNameAnnotationKey`
3. 自动创建 PodGroup（`minMember` 从 Pod 的 Owner 注解获取，默认 1）
4. 将 PodGroup 名称写入 Pod 的 `scheduling.k8s.io/group-name` 注解

如果启用了 `WorkLoadSupport` Feature Gate，还会监听 ReplicaSet 和 StatefulSet 事件，自动调整 PodGroup 的 `minMember`。

---

### 2.7.4 Admission Webhooks

**源码**: `pkg/webhooks/admission/`

#### Job Mutating Webhook（CREATE）

**源码**: `pkg/webhooks/admission/jobs/mutate/mutate_job.go`

自动填充：
- `spec.queue` → `"default"`
- `spec.schedulerName` → Volcano Scheduler
- `spec.maxRetry` → `3`
- `spec.minAvailable` → 所有 Task replicas 之和
- Task `minAvailable` → replicas
- 自动添加 `svc` 插件（当使用 tensorflow/mpi/pytorch/ray 插件时）

#### Job Validating Webhook（CREATE + UPDATE）

**源码**: `pkg/webhooks/admission/jobs/validate/admit_job.go`

关键校验：
- Task 列表不能为空
- Task 名称不能重复
- `minAvailable` per task <= replicas
- Job `minAvailable` <= 总 replicas
- Queue 必须存在且 Open
- 不能提交到 root 队列
- 依赖图必须是 DAG
- PartitionPolicy 校验：`TotalPartitions * PartitionSize == Replicas`
- NetworkTopology：`highestTierAllowed` 和 `highestTierName` 互斥

#### Queue Validating Webhook

**源码**: `pkg/webhooks/admission/queues/validate/validate_queue.go`

关键校验：
- 资源约束：`guarantee <= deserved <= capability`
- 不能删除 `default` 和 `root` 队列
- 不能删除有子队列的队列
- 层级队列深度限制
- 子队列 capability 不能超过祖先队列
- 兄弟队列 guarantee/deserved 之和不能超过父队列

---

## 2.8 关键实现细节

### 2.8.1 核心数据结构

#### JobInfo

**源码**: `pkg/scheduler/api/job_info.go` 第 363 行

```go
type JobInfo struct {
    UID           JobID
    Name          string
    Namespace     string
    Queue         QueueID
    Priority      int32
    MinAvailable  int32
    Tasks         TasksMap                           // 所有 Task
    TaskStatusIndex map[TaskStatus]TasksMap           // 按状态分组的 Task
    Allocated     *Resource                          // 已分配的资源
    TotalRequest  *Resource                          // 总资源需求
    PodGroup      *PodGroup
    NetworkTopology *scheduling.NetworkTopologySpec
    SubJobs       map[SubJobID]*SubJobInfo           // Sub-Group
    AllocatedHyperNode string                        // 已分配的 HyperNode
    NodesFitErrors map[api.TaskID]*FitErrors         // 调度失败原因
    Budget        *DisruptionBudget                  // 干扰预算
}
```

#### TaskInfo

**源码**: `pkg/scheduler/api/job_info.go` 第 118 行

```go
type TaskInfo struct {
    UID         TaskID
    Job         JobID
    Name        string
    Namespace   string
    TaskRole    string
    Resreq      *Resource           // 运行时资源需求
    InitResreq  *Resource           // 启动时资源需求
    TransactionContext              // NodeName, Status, EvictionOccurred
    Priority    int32
    Preemptable bool
    BestEffort  bool
    SchGated    bool                // 是否被 SchedulingGate 阻塞
    Pod         *v1.Pod
    NumaInfo    *TopologyInfo       // NUMA 拓扑信息
}
```

#### NodeInfo

**源码**: `pkg/scheduler/api/node_info.go` 第 51 行

```go
type NodeInfo struct {
    Name        string
    Node        *v1.Node
    Idle        *Resource           // 空闲资源
    Used        *Resource           // 已使用资源
    Releasing   *Resource           // 正在释放的资源
    Pipelined   *Resource           // 已 Pipeline 但未 Bind 的资源
    Allocatable *Resource           // 可分配资源
    Capacity    *Resource           // 总容量
    Tasks       map[TaskID]*TaskInfo // 分配到此 Node 的 Task
    NumaInfo    *NumatopoInfo       // NUMA 拓扑信息
    Others      map[string]interface{} // 设备插件信息
    ResourceUsage *NodeUsage        // CPU/MEM 使用率
}
```

#### QueueInfo

**源码**: `pkg/scheduler/api/queue_info.go` 第 36 行

```go
type QueueInfo struct {
    UID       QueueID
    Name      string
    Weight    int32
    Weights   string      // 层级权重
    Hierarchy string      // 从 root 到此队列的路径
    Queue     *scheduling.Queue
}
```

### 2.8.2 PodGroup 状态流转

PodGroup 的 Phase 由 Scheduler 在 `closeSession` 时更新：

**源码**: `pkg/scheduler/framework/session.go` 中的 `JobUpdater`

- `Pending` → `Inqueue`：当 enqueue Action 允许入队时
- `Inqueue` → `Running`：当 allocate Action 分配资源后
- `Running` → `Completed`：当所有 Task 完成
- `Running` → `Unknown`：当出现异常

### 2.8.3 Session 的生命周期

Session 是一个**短期对象**，每个调度周期创建和销毁：

1. `OpenSession`：从 Cache 快照集群状态，初始化 Plugin
2. Action 执行：在 Session 上进行调度决策
3. `CloseSession`：更新 PodGroup/Queue 状态，提交 Bind/Evict 请求

Session 不持有任何持久状态，所有状态都通过 Cache 同步到 API Server。

### 2.8.4 Plugin 回调接口

Plugin 可以注册的回调函数类型（完整列表）：

| 回调类型 | 函数签名 | 用途 |
|---------|---------|------|
| `CompareFn` | `func(interface{}, interface{}) int` | 排序（Job、Task、Queue） |
| `PredicateFn` | `func(*TaskInfo, *NodeInfo) error` | 节点过滤 |
| `NodeOrderFn` | `func(*TaskInfo, *NodeInfo) (float64, error)` | 节点打分 |
| `EvictableFn` | `func(*TaskInfo, []*TaskInfo) ([]*TaskInfo, int)` | 选择被抢占的 Task |
| `ValidateFn` | `func(interface{}) bool` | Job Ready/Starving/Overused 检查 |
| `VoteFn` | `func(interface{}) int` | Pipeline/Enqueueable 投票（-1/0/+1） |
| `AllocatableFn` | `func(*QueueInfo, *TaskInfo) bool` | 队列容量检查 |
| `HyperNodeOrderFn` | 对 HyperNode 打分 | 网络拓扑排序 |

### 2.8.5 调度器如何保证 Gang 语义

通过 gang 插件的多个回调协同实现：

1. **JobValidFn**：检查 Job 是否有足够的 Valid Task（`ValidTaskNum >= MinAvailable`）
2. **JobReadyFn**：检查 Job 是否 Ready（`ReadyTaskNum >= MinAvailable`）
3. **JobPipelinedFn**：检查 Job 是否可以 Pipeline（`PipelinedTaskNum >= MinAvailable`）
4. **Allocate Action**：在分配 Task 时，如果 `JobReady()` 返回 false，Task 被 Pipeline（暂不 Bind）；只有当 `JobReady()` 返回 true 时，才 Commit 所有 Pipeline 的 Task 并发送 Bind 请求。

这意味着：如果集群资源不足以同时运行 `minAvailable` 个 Pod，这些 Pod 会一直保持 Pending 状态，不会出现部分运行的情况。

### 2.8.6 调度器如何处理资源不足

1. **enqueue 阶段**：检查 `minResources` 是否满足，不满足则 PodGroup 保持 Pending
2. **allocate 阶段**：Predicate 失败，Task 无法分配
3. **preempt 阶段**：尝试抢占低优先级任务的资源
4. **reclaim 阶段**：尝试从 overused 的队列回收资源
5. **backfill 阶段**：用小任务填充碎片资源

如果所有 Action 都无法分配资源，Pod 保持 Pending，等待下一轮调度。

### 2.8.7 调度器如何处理抢占和回收

**抢占（Preempt）**：

**源码**: `pkg/scheduler/actions/preempt/preempt.go`

1. 按优先级排序 Job
2. 对于高优先级 Job 的每个 Pending Task：
   - 选择可以被抢占的 Task（通过 `PreemptableFn`）
   - gang 插件：只能抢占 `ReadyTaskNum > MinAvailable` 的 Job 的 Task
   - priority 插件：只能抢占优先级更低的 Task
   - conformance 插件：不能抢占系统关键 Pod
   - pdb 插件：不能违反 PDB 约束
3. 执行抢占（Evict 被抢占的 Task）
4. 分配资源给高优先级 Task

**回收（Reclaim）**：

**源码**: `pkg/scheduler/actions/reclaim/reclaim.go`

1. 当一个队列有 Pending Task 且资源不足
2. 检查其他队列是否 overused（`allocated > deserved`）
3. 从 overused 的队列回收资源（通过 `ReclaimableFn`）
4. 被回收的 Task 被 Evict，资源分配给需要的队列

### 2.8.8 测试用例覆盖的核心场景

**源码**: `test/e2e/`

| 测试目录 | 覆盖场景 |
|---------|---------|
| `schedulingbase/` | 基础调度功能（Gang、Queue、Priority） |
| `schedulingaction/` | Action 测试（enqueue、allocate、preempt、reclaim） |
| `gangevict/` | Gang Evict 测试 |
| `hypernode/` | 网络拓扑感知调度测试 |
| `admission/` | Webhook 准入测试 |
| `cronjob/` | CronJob 测试 |
| `jobp/` | Job 策略测试 |
| `jobseq/` | Job 序列测试 |
| `schedulersharding/` | 调度器分片测试 |
| `shardingcontroller/` | 控制器分片测试 |
| `stress/` | 压力测试 |
| `dra/` | 动态资源分配测试 |

---

## 核心结论

1. Volcano 是一个完整的批调度系统，包含 Scheduler + Controller + Webhook 三个核心组件。
2. Scheduler 通过 Action + Plugin 架构实现高度可扩展的调度策略。
3. Session 是调度周期的核心数据结构，每次调度周期从 Cache 快照创建，调度完成后写回。
4. Gang Scheduling 通过 gang 插件的 JobReadyFn/JobValidFn/JobPipelinedFn 协同实现。
5. Queue 通过 proportion/capacity 插件实现多租户资源管理和公平调度。
6. Job Controller 通过状态机管理作业生命周期，通过 PodGroup 与 Scheduler 交互。
7. 网络拓扑感知通过 HyperNode CRD + network-topology-aware 插件实现。
8. 设备共享通过 deviceshare 插件支持 GPU/NPU 共享和独占。

## 源码证据

- 调度主循环：`pkg/scheduler/scheduler.go:124`
- Session 创建：`pkg/scheduler/framework/session.go:166`
- Plugin 注册：`pkg/scheduler/framework/session_plugins.go`
- Allocate Action：`pkg/scheduler/actions/allocate/allocate.go`
- Gang 插件：`pkg/scheduler/plugins/gang/gang.go`
- Job Controller：`pkg/controllers/job/job_controller.go`
- Job 状态机：`pkg/controllers/job/state/`
- Webhook 默认值：`pkg/webhooks/admission/jobs/mutate/mutate_job.go`
- Webhook 校验：`pkg/webhooks/admission/jobs/validate/admit_job.go`

## 面试可能追问

1. Volcano 的调度周期是怎样的？（runOnce → OpenSession → Action.Execute → CloseSession）
2. Action 和 Plugin 的区别是什么？（Action 是阶段，Plugin 是策略）
3. Session 是怎么来的？（从 Cache 快照，每个调度周期创建一个新的）
4. Gang Scheduling 怎么保证的？（JobReadyFn 检查 ReadyTaskNum >= MinAvailable）
5. 抢占和回收有什么区别？（抢占是跨优先级，回收是跨队列）
6. 为什么需要 Statement？（支持事务性操作，可以 Commit 或 Discard）

## 需要继续深入的位置

1. `pkg/scheduler/actions/allocate/allocate.go` — Allocate 的完整实现细节
2. `pkg/scheduler/plugins/capacity/capacity.go` — 层级队列的完整实现
3. `pkg/scheduler/plugins/network-topology-aware/` — HyperNode 调度的完整实现
4. `pkg/scheduler/cache/cache.go` — Cache 的 Informer 管理和 Snapshot 实现
5. `pkg/controllers/job/state/running.go` — Running 状态的完成逻辑
