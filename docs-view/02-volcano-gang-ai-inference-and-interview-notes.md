# Volcano Gang Scheduling、AI 推理场景与面试高频问题

## 3.1 Gang Scheduling 深入分析

### 3.1.1 什么是 Gang Scheduling

Gang Scheduling（组调度）是一种调度策略，要求一组相关的任务**同时被调度**，要么全部运行，要么一个都不运行。这是分布式计算中的经典问题，源于 HPC 领域的 Bulk Synchronous Parallel（BSP）模型。

在 Kubernetes 语境下，Gang Scheduling 解决的核心问题是：**如何保证一个多 Pod 任务的所有 Pod 同时获得资源并启动**。

### 3.1.2 为什么分布式 AI 任务需要 Gang Scheduling

以 PyTorch 分布式训练为例：
- 训练任务通常需要 4/8/16/64 个 Worker 同时启动
- 每个 Worker 都需要 GPU 资源
- 如果只有 3 个 Worker 启动了，第 4 个在等待，前 3 个会**空转浪费资源**
- 更严重的是，某些分布式训练框架（如 NCCL）会因为等待所有 Worker 就绪而**死锁**

因此，Gang Scheduling 的价值是：
1. **避免资源浪费**：不启动部分 Pod，避免空转
2. **避免死锁**：保证所有 Pod 同时启动
3. **提高调度效率**：减少无效的 Pod 创建和销毁

### 3.1.3 PodGroup 如何表达 Gang 语义

**源码**: `staging/src/volcano.sh/apis/pkg/apis/scheduling/v1beta1/types.go`

PodGroup 的 Gang 语义通过以下字段表达：

1. **`minMember`**：最少需要运行的 Pod 数量。这是 Gang Scheduling 的核心字段。
2. **`minResources`**：最少需要的资源总量。Scheduler 在 enqueue 阶段检查。
3. **`minTaskMember`**（已废弃）/ **`subGroupPolicy`**：每个子组的最少 Pod 数量。

### 3.1.4 minAvailable 的语义

`minAvailable` 存在于两个层面：

**PodGroup 级别**（`PodGroupSpec.MinMember`）：
- 表示整个 PodGroup 至少需要多少个 Pod 同时运行
- Scheduler 的 enqueue Action 检查集群是否有足够资源运行 `minMember` 个 Pod
- Scheduler 的 allocate Action 通过 gang 插件的 `JobReadyFn` 检查已分配的 Pod 数是否 >= `minMember`

**Job 级别**（`JobSpec.MinAvailable`）：
- 表示 Job 至少需要多少个 Pod 同时运行
- Job Controller 将此值写入 PodGroup 的 `minMember`
- Mutating Webhook 默认设为所有 Task `replicas` 之和

**Task 级别**（`TaskSpec.MinAvailable`）：
- 表示单个 Task 至少需要多少个 Pod 运行
- Job Controller 将此值写入 PodGroup 的 `minTaskMember`（或 SubGroupPolicy）
- Mutating Webhook 默认设为 Task 的 `replicas`

### 3.1.5 minResources 的语义

`minResources` 是 PodGroup 的最小资源需求：

**源码**: `staging/src/volcano.sh/apis/pkg/apis/scheduling/v1beta1/types.go`

```go
// MinResources defines the minimal resource of the PodGroup to run.
// +optional
MinResources *v1.ResourceList `json:"minResources,omitempty" protobuf:"bytes,3,opt,name=minResources"`
```

Scheduler 在 enqueue Action 中检查：

```go
// 源码: pkg/scheduler/plugins/proportion/proportion.go
func (pp *proportionPlugin) jobEnqueueableFn(obj interface{}) int {
    ji := obj.(*api.JobInfo)
    // 检查 Job 的 minResources 是否超过队列的 capability
    if ji.MinResources != nil {
        if !pp.queueAllocatable(queue, ji) {
            return util.Reject
        }
    }
    return util.Permit
}
```

`minResources` 的计算方式：
- Volcano Job：Job Controller 在 `initiateJob` 时计算所有 Task 的资源请求总和
- 普通 Pod：PodGroup Controller 在 `buildPodGroupFromPod` 时计算 Pod 的资源请求

### 3.1.6 队列准入和资源配额如何影响 Gang 调度

队列准入发生在 enqueue Action 中，通过 Plugin 的 `JobEnqueueableFn` 回调实现：

1. **proportion 插件**：检查 Job 的 `minResources` 是否超过队列的 `capability`
2. **capacity 插件**：层级检查，从叶子队列到 root 队列，每一层都要检查
3. **overcommit 插件**：允许超过 idle 资源的 1.2 倍入队
4. **resourcequota 插件**：检查是否超过 K8s ResourceQuota
5. **sla 插件**：超过等待时间 SLA 的 Job 强制入队

如果所有 Plugin 都返回 `Permit`，PodGroup 的 Phase 从 `Pending` 变为 `Inqueue`，进入 allocate 阶段。

### 3.1.7 调度器如何判断 PodGroup 是否可以整体调度

通过 gang 插件的多个回调协同判断：

**源码**: `pkg/scheduler/plugins/gang/gang.go`

```go
func (gp *gangPlugin) jobValidFn(obj interface{}) bool {
    ji := obj.(*api.JobInfo)
    // 1. 检查所有 SubJob 是否 Valid
    if !ji.CheckSubJobValid() {
        return false
    }
    // 2. 检查 Valid Task 数量是否 >= MinAvailable
    return ji.ValidTaskNum() >= ji.MinAvailable
}

func (gp *gangPlugin) jobReadyFn(obj interface{}) bool {
    ji := obj.(*api.JobInfo)
    // 1. 检查所有 SubJob 是否 Ready
    if !ji.CheckSubJobReady() {
        return false
    }
    // 2. 检查 Ready Task 数量是否 >= MinAvailable
    return ji.ReadyTaskNum() >= ji.MinAvailable
}
```

`ReadyTaskNum` 的含义是：已经被分配到 Node 的 Task 数量（包括 Allocated 和 Pipelined 状态）。

### 3.1.8 资源不足时 Volcano 如何处理

```mermaid
flowchart TD
    A["Job 提交"] --> B["enqueue Action"]
    B --> C{"minResources 满足?"}
    C -->|否| D["PodGroup 保持 Pending"]
    C -->|是| E["PodGroup → Inqueue"]
    E --> F["allocate Action"]
    F --> G{"所有 Task 都能分配?"}
    G -->|是| H["Commit: Bind 所有 Task"]
    G -->|否| I["Pipeline 部分 Task"]
    I --> J{"ReadyTaskNum >= MinAvailable?"}
    J -->|是| K["Commit: Bind Pipeline 的 Task"]
    J -->|否| L["Discard: 回滚所有 Pipeline"]
    L --> M["preempt Action"]
    M --> N{"可以抢占低优先级任务?"}
    N -->|是| O["Evict 被抢占的 Task → 重新 allocate"]
    N -->|否| P["reclaim Action"]
    P --> Q{"可以从 overused 队列回收?"}
    Q -->|是| R["Evict 被回收的 Task → 重新 allocate"]
    Q -->|否| S["backfill Action"]
    S --> T["尝试用小任务填充碎片"]
    T --> U["PodGroup 保持 Inqueue，等待下一轮"]
    D --> V["等待下一轮调度"]
```

### 3.1.9 Gang Scheduling 和普通 Pod 调度的区别

| 维度 | 普通 Pod 调度 | Gang Scheduling |
|------|-------------|-----------------|
| 调度单元 | 单个 Pod | PodGroup（多个 Pod） |
| 资源检查 | Pod 级别 | PodGroup 级别（minResources） |
| 调度决策 | 独立决策 | 整体决策（all-or-nothing） |
| 资源不足 | Pod Pending | 所有 Pod Pending（不启动任何 Pod） |
| 抢占粒度 | Pod 级别 | PodGroup/Job 级别 |
| 资源回收 | Pod 级别 | 队列级别 |
| 适用场景 | 无状态服务 | 分布式训练、大数据、HPC |

### 3.1.10 Gang Scheduling 在大模型训练和推理中的价值

**训练场景**：
- 保证所有 Worker 同时启动，避免 NCCL 死锁
- 保证资源利用率，避免部分 Worker 空转
- 支持弹性训练（通过调整 minAvailable）

**推理场景（PD 分离）**：
- Prefill Worker 和 Decode Worker 需要同时就绪
- Router 需要在所有 Worker 就绪后才能开始路由
- 多副本推理服务需要保证每个副本的资源

**源码证据**：
- Gang 插件：`pkg/scheduler/plugins/gang/gang.go`
- PodGroup CRD：`staging/src/volcano.sh/apis/pkg/apis/scheduling/v1beta1/types.go`
- enqueue Action：`pkg/scheduler/actions/enqueue/enqueue.go`

---

## 3.2 Queue / Fairness / Preemption / Reclaim

### 3.2.1 Queue 的设计目标

Queue 的设计目标是实现**多租户资源隔离和公平共享**：

1. **资源隔离**：每个队列有独立的资源配额，防止一个租户占用所有资源
2. **公平共享**：通过 DRF/Proportion 插件实现按权重的公平分配
3. **弹性共享**：当一个队列的资源有空闲时，其他队列可以借用
4. **资源回收**：当借用资源的队列需要归还时，可以回收

### 3.2.2 多租户资源隔离

通过 Queue 的三个资源字段实现：

| 字段 | 语义 | 作用 |
|------|------|------|
| `capability` | 最大容量 | 硬上限，队列不能使用超过此值的资源 |
| `deserved` | 应得资源 | 软上限，超过此值的资源可以被其他队列回收 |
| `guarantee` | 保留资源 | 硬下限，此部分资源不会被其他队列回收 |

源码中的约束关系（Webhook 校验）：
```
guarantee <= deserved <= capability
```

### 3.2.3 DRF 公平调度

**源码**: `pkg/scheduler/plugins/drf/drf.go`

DRF（Dominant Resource Fairness）是一种公平调度算法，核心思想是：

1. 计算每个 Job 的 **dominant resource share**：在所有资源维度中，使用比例最高的那个维度
2. 按 dominant share 排序：share 越低，优先级越高
3. 优先调度 dominant share 低的 Job

例如：
- Job A 需要 4 CPU + 8Gi Memory，集群有 100 CPU + 200Gi Memory
  - CPU share = 4/100 = 4%，Memory share = 8/200 = 4%
  - Dominant share = 4%
- Job B 需要 2 CPU + 40Gi Memory
  - CPU share = 2/100 = 2%，Memory share = 40/200 = 20%
  - Dominant share = 20%
- Job A 的 dominant share 更低，优先调度

DRF 还支持 **HDRF（Hierarchical DRF）**，在队列级别也使用 DRF 算法。

### 3.2.4 Proportion 插件

**源码**: `pkg/scheduler/plugins/proportion/proportion.go`

Proportion 插件实现**按权重的比例分配**：

1. 计算每个队列的应得资源：`deserved = totalResource * (weight / sumOfWeights)`
2. 如果队列的 `allocated > deserved`，标记为 overused
3. 从 overused 的队列回收资源
4. 如果队列的 `allocated < deserved`，可以接收新任务

### 3.2.5 Priority 插件

**源码**: `pkg/scheduler/plugins/priority/priority.go`

Priority 插件实现**基于优先级的排序和抢占**：

1. **排序**：Job 和 Task 按 Priority 排序，高优先级先调度
2. **抢占**：高优先级 Job 可以抢占低优先级 Job 的资源
3. **规则**：只能抢占优先级严格低于自己的 Job/Task

### 3.2.6 Preempt 和 Reclaim 的区别

| 维度 | Preempt（抢占） | Reclaim（回收） |
|------|----------------|-----------------|
| 触发条件 | 高优先级 Job 需要资源 | 队列 overused（allocated > deserved） |
| 抢占目标 | 低优先级 Job 的 Task | overused 队列的 Task |
| 粒度 | Task 级别 | Task 级别 |
| 保护机制 | conformance（系统 Pod）、pdb、cdp | conformance、pdb、cdp、guarantee |
| 源码 | `pkg/scheduler/actions/preempt/` | `pkg/scheduler/actions/reclaim/` |

**Gang Preempt 和 Gang Reclaim**（`gangpreempt`/`gangreclaim`）是增强版本，支持整体抢占/回收一个 Job 的所有资源。

### 3.2.7 Backfill（回填）

**源码**: `pkg/scheduler/actions/backfill/backfill.go`

Backfill 的作用是**用小任务填充碎片资源**：

1. 在 allocate 阶段，大任务可能因为资源碎片无法调度
2. Backfill 尝试将小任务（资源需求少的任务）调度到有碎片的 Node
3. 这提高了集群的整体资源利用率

Backfill 通常在 allocate 之后执行，是默认 Action 流程的最后一步。

### 3.2.8 Queue 在 AI 平台中的使用方式

典型场景：

```yaml
# AI 平台的队列规划
# root 队列
├── training          # 训练队列（weight=3, capability=80% GPU）
│   ├── team-a        # 团队 A 训练（weight=2, guarantee=30% GPU）
│   └── team-b        # 团队 B 训练（weight=1, guarantee=20% GPU）
├── inference          # 推理队列（weight=2, capability=50% GPU）
│   ├── online         # 在线推理（weight=3, guarantee=30% GPU）
│   └── offline        # 离线推理（weight=1）
└── debug              # 调试队列（weight=1, capability=10% GPU）
```

通过层级队列和 `guarantee`/`capability`，实现：
- 训练和推理的资源隔离
- 在线推理的资源保障
- 空闲资源的弹性共享
- 高优先级任务的抢占能力

---

## 3.3 Volcano 与大模型训练 / 推理

### 3.3.1 多机多卡训练任务

Volcano 通过 Job CRD 支持多机多卡训练：

```yaml
apiVersion: batch.volcano.sh/v1alpha1
kind: Job
metadata:
  name: llm-training-72b
spec:
  minAvailable: 16      # 16 个 Pod 整体调度
  queue: "training"
  schedulerName: volcano
  plugins:
    svc: []
    ssh: []
    pytorch: ["--master=master-0"]
  tasks:
    - name: master
      replicas: 1
      template:
        spec:
          containers:
            - name: pytorch
              resources:
                requests:
                  cpu: "16"
                  memory: "64Gi"
                  nvidia.com/gpu: "8"
                limits:
                  nvidia.com/gpu: "8"  # 独占 8 卡
    - name: worker
      replicas: 15
      template:
        spec:
          containers:
            - name: pytorch
              resources:
                requests:
                  cpu: "16"
                  memory: "64Gi"
                  nvidia.com/gpu: "8"
```

通过 Gang Scheduling，确保 16 个 Pod 同时获得资源后才启动。

### 3.3.2 PyTorchJob / TensorFlowJob / MPIJob

Kubeflow Training Operator 创建的训练任务也可以使用 Volcano 调度：

```yaml
apiVersion: kubeflow.org/v1
kind: PyTorchJob
metadata:
  name: pytorch-ddp
spec:
  pytorchReplicaSpecs:
    Master:
      replicas: 1
      template:
        spec:
          schedulerName: volcano  # 指定 Volcano 调度器
          containers:
            - name: pytorch
              image: pytorch:latest
    Worker:
      replicas: 8
      template:
        spec:
          schedulerName: volcano
          containers:
            - name: pytorch
              image: pytorch:latest
```

当 Pod 指定 `schedulerName: volcano` 时，PodGroup Controller 会自动为这些 Pod 创建 PodGroup，实现 Gang Scheduling。

### 3.3.3 大模型推理服务多 Pod 协同

大模型推理服务（如 PD 分离）需要多个 Pod 协同工作：

```mermaid
graph TB
    subgraph "推理服务"
        Router["Router<br/>(请求路由)"]
        Prefill1["Prefill Worker 1<br/>(GPU 0-3)"]
        Prefill2["Prefill Worker 2<br/>(GPU 4-7)"]
        Decode1["Decode Worker 1<br/>(GPU 0-3)"]
        Decode2["Decode Worker 2<br/>(GPU 4-7)"]
    end

    Router --> Prefill1
    Router --> Prefill2
    Prefill1 -->|"KVCache Transfer"| Decode1
    Prefill2 -->|"KVCache Transfer"| Decode2
```

Volcano 可以通过以下方式支撑这种场景：

1. **Job 多 Task**：将 Router、Prefill Worker、Decode Worker 定义为不同的 Task
2. **PodGroup Gang Scheduling**：确保所有组件同时获得资源
3. **NetworkTopology**：确保 Prefill 和 Decode Worker 在同一拓扑域（减少 KVCache 传输延迟）
4. **Queue 资源管理**：为推理服务预留资源

### 3.3.4 Router + Worker 模式

通过 Volcano Job 的 DependsOn 实现 Router 等待 Worker 就绪：

```yaml
apiVersion: batch.volcano.sh/v1alpha1
kind: Job
spec:
  tasks:
    - name: worker
      replicas: 4
    - name: router
      replicas: 1
      dependsOn:
        name: ["worker"]
        iteration: "all"  # 所有 worker 就绪后才启动 router
```

### 3.3.5 多副本推理服务

通过 Volcano Job 的 replicas 实现多副本：

```yaml
apiVersion: batch.volcano.sh/v1alpha1
kind: Job
spec:
  minAvailable: 4
  tasks:
    - name: inference-service
      replicas: 4      # 4 个副本
      minAvailable: 4  # 每个副本都需要 GPU
      template:
        spec:
          containers:
            - name: vllm
              resources:
                requests:
                  nvidia.com/gpu: "8"
```

### 3.3.6 Tensor Parallel / Pipeline Parallel / Expert Parallel

这些并行方式对调度器的影响：

| 并行方式 | 调度需求 | Volcano 支持方式 |
|---------|---------|-----------------|
| Tensor Parallel (TP) | 同一节点的多个 GPU | Gang Scheduling + GPU 亲和 |
| Pipeline Parallel (PP) | 跨节点，需要低延迟网络 | NetworkTopology + HyperNode |
| Expert Parallel (EP) | MoE 模型的专家分布在不同节点 | Gang Scheduling + 网络拓扑 |
| Data Parallel (DP) | 多个完整模型副本 | Gang Scheduling + Queue |

### 3.3.7 DeepSeek / Qwen / MoE 模型部署

以 DeepSeek-V3 为例，MoE 架构需要：
- 多机多卡（如 8 机 64 卡）
- Expert 分布在不同节点
- All-to-All 通信模式
- 低延迟网络互联

Volcano 可以支撑的调度能力：
1. **Gang Scheduling**：确保所有 64 卡同时获得资源
2. **NetworkTopology**：通过 HyperNode 确保节点在同一网络拓扑域
3. **Queue 资源管理**：为大模型推理预留专用资源
4. **GPU 独占**：确保每个 Pod 独占物理 GPU

### 3.3.8 vLLM / SGLang / TensorRT-LLM / Ascend-vLLM 与 Volcano 的关系

**源码中未发现 Volcano 与这些推理引擎的直接集成。**

Volcano 与这些推理引擎的关系是**通用调度器与应用**的关系：

| 推理引擎 | Volcano 的价值 |
|---------|---------------|
| vLLM | 通过 PodGroup 确保所有推理 Pod 同时启动；通过 Queue 管理推理资源配额 |
| SGLang | 同上，特别是 PD 分离场景下 Router + Worker 的整体调度 |
| TensorRT-LLM | 同上，多机多卡场景下的 Gang Scheduling 和网络拓扑 |
| Ascend-vLLM | 通过 deviceshare 插件的 Ascend vNPU 支持 |

**源码证据**：
- `pkg/scheduler/plugins/deviceshare/` 中有 Ascend vNPU 支持（MindCluster 和 HAMI 后端）
- `third_party/` 中有 `mindcluster` 和 `hami` 的引用

---

## 3.4 Volcano 与 PD 分离 / Prefill-Decode 分离

### 3.4.1 PD 分离是什么

PD 分离（Prefill-Decode Disaggregation）是大模型推理的一种架构优化：

- **Prefill 阶段**：处理输入 prompt，计算 KVCache，计算密集型
- **Decode 阶段**：逐 token 生成输出，内存密集型
- **分离的好处**：Prefill 和 Decode 可以独立扩缩容，提高 GPU 利用率

### 3.4.2 PD 分离的组件

```mermaid
graph TB
    subgraph "PD 分离架构"
        Router["Router<br/>请求路由 + 负载均衡"]
        Prefill["Prefill Workers<br/>处理 Prompt → 生成 KVCache"]
        Decode["Decode Workers<br/>消费 KVCache → 生成 Token"]
        KVCache["KVCache Transfer<br/>高速传输 KVCache"]
    end

    Client --> Router
    Router --> Prefill
    Prefill -->|"KVCache Transfer<br/>(RoCE/NVLink)"| Decode
    Decode --> Client
```

### 3.4.3 Volcano 可以解决哪些调度问题

1. **整体资源调度**：通过 PodGroup 确保 Prefill Worker、Decode Worker、Router 同时获得资源
2. **资源配额管理**：通过 Queue 为 PD 分离服务预留 GPU/CPU/Memory 资源
3. **网络拓扑亲和**：通过 NetworkTopology/HyperNode 确保 Prefill 和 Decode Worker 在同一网络域（减少 KVCache 传输延迟）
4. **弹性扩缩容**：通过调整 PodGroup 的 minAvailable 实现 Prefill/Decode 独立扩缩容
5. **多租户隔离**：不同团队的 PD 分离服务使用不同的 Queue

### 3.4.4 Volcano 不能直接解决哪些问题

1. **KVCache 传输协议**：Volcano 不处理 KVCache 的序列化和传输，需要 LMCache/Mooncake 等系统
2. **请求路由策略**：Router 的负载均衡和请求分发策略不在 Volcano 调度范围内
3. **Prefill/Decode 选择算法**：哪些请求走 Prefill 哪些走 Decode，由推理引擎决定
4. **GPU 内存管理**：KVCache 的 GPU 内存分配由推理引擎（vLLM/SGLang）管理
5. **故障恢复**：PD 分离服务的故障检测和恢复需要推理引擎和平台层配合

### 3.4.5 Volcano 如何与 LWS、Deployment、StatefulSet 协同

```mermaid
graph TB
    subgraph "Volcano + LWS 支撑 PD 分离"
        subgraph "LWS 层"
            LWS_CRD["LeaderWorkerSet CRD"]
            Leader["Leader Pod<br/>(Router)"]
            WorkerSet1["Worker Set 1<br/>(Prefill Workers)"]
            WorkerSet2["Worker Set 2<br/>(Decode Workers)"]
        end

        subgraph "Volcano 层"
            PG["PodGroup<br/>(Gang Scheduling)"]
            Queue["Queue<br/>(资源配额)"]
            VCS["Volcano Scheduler"]
        end

        subgraph "K8s 层"
            KAPI["K8s API Server"]
            Node1["Node 1 (GPU x8)"]
            Node2["Node 2 (GPU x8)"]
        end

        LWS_CRD --> Leader
        LWS_CRD --> WorkerSet1
        LWS_CRD --> WorkerSet2
        Leader -->|"schedulerName: volcano"| VCS
        WorkerSet1 -->|"schedulerName: volcano"| VCS
        WorkerSet2 -->|"schedulerName: volcano"| VCS
        VCS --> PG
        VCS --> Queue
        VCS -->|"Bind"| KAPI
        KAPI --> Node1
        KAPI --> Node2
    end
```

**协同方式**：

1. **LWS 负责生命周期管理**：
   - 定义 Leader（Router）和 Worker（Prefill/Decode）的角色
   - 管理角色间的启动依赖
   - 处理 Pod 的创建和删除

2. **Volcano 负责调度**：
   - 通过 PodGroup 确保所有 Pod 整体调度
   - 通过 Queue 管理资源配额
   - 通过 NetworkTopology 确保网络亲和

3. **实现方式**：
   - LWS 创建的 Pod 指定 `schedulerName: volcano`
   - PodGroup Controller 自动为这些 Pod 创建 PodGroup
   - Volcano Scheduler 通过 Gang Scheduling 确保整体调度

### 3.4.6 Volcano + LWS 支撑 PD 分离部署架构图

```mermaid
graph TB
    subgraph "用户提交"
        LWS_CRD["LeaderWorkerSet<br/>(定义 PD 分离服务)"]
    end

    subgraph "LWS Controller"
        LWS_Ctrl["LWS Controller<br/>管理 Pod 生命周期"]
    end

    subgraph "Volcano 系统"
        PG_Ctrl["PodGroup Controller<br/>自动创建 PodGroup"]
        Webhook["Admission Webhook<br/>注入注解"]
        Scheduler["Volcano Scheduler"]
        Cache["Scheduler Cache"]
    end

    subgraph "调度决策"
        Enqueue["enqueue Action<br/>检查资源"]
        Allocate["allocate Action<br/>分配 Node"]
        Gang["gang Plugin<br/>Gang Scheduling"]
        NetTopo["network-topology-aware<br/>网络拓扑"]
        DevShare["deviceshare<br/>GPU 管理"]
    end

    subgraph "执行"
        KAPI["K8s API Server"]
        Node1["Node 1<br/>(Prefill Worker)"]
        Node2["Node 2<br/>(Decode Worker)"]
        Node3["Node 3<br/>(Router)"]
    end

    LWS_CRD --> LWS_Ctrl
    LWS_Ctrl -->|"创建 Pod<br/>(schedulerName: volcano)"| KAPI
    KAPI --> PG_Ctrl
    PG_Ctrl -->|"创建 PodGroup"| KAPI
    KAPI --> Cache
    Cache --> Scheduler
    Scheduler --> Enqueue
    Enqueue --> Allocate
    Allocate --> Gang
    Allocate --> NetTopo
    Allocate --> DevShare
    Allocate -->|"Bind"| KAPI
    KAPI --> Node1
    KAPI --> Node2
    KAPI --> Node3
```

### 3.4.7 Volcano 与 LMCache、Mooncake、KVCache、RoCE 的可能协同

| 系统 | 与 Volcano 的关系 |
|------|-------------------|
| LMCache | KVCache 缓存系统，Volcano 通过网络拓扑调度确保节点亲和 |
| Mooncake | KVCache 传输系统，Volcano 通过 HyperNode 确保同拓扑域 |
| KVCache Transfer | 推理引擎内部机制，Volcano 不直接参与 |
| RoCE | 高速网络，Volcano 通过 NetworkTopology 确保 RoCE 网络亲和 |

**源码中未发现 Volcano 与这些系统的直接集成。** Volcano 提供通用的网络拓扑调度能力，需要外部系统配合实现具体的 KVCache 传输优化。

---

## 3.5 Volcano 与昇腾 NPU / Atlas A2/A3 / 超节点场景

### 3.5.1 昇腾多机多卡场景为什么需要 Gang 调度和拓扑感知调度

昇腾 NPU 的多机多卡场景有以下特殊需求：

1. **HCCS 互联**：昇腾 NPU 通过 HCCS（HUAWEI Collective Communication Service）实现高速互联，同一 HCCS 域内的 NPU 通信延迟最低
2. **HCCL 通信**：HCCL（HUAWEI Collective Communication Library）是昇腾的集合通信库，需要 NPU 间低延迟通信
3. **RoCE 网络**：跨节点的 NPU 通信通过 RoCE 网络，需要网络拓扑亲和
4. **超节点**：Atlas A3 超节点内有数百个 NPU，通过 HCCS 互联形成高速域

因此，调度器需要：
- **Gang Scheduling**：确保所有 NPU 同时获得资源
- **拓扑感知**：确保 NPU 在同一 HCCS 域或同一超节点
- **设备亲和**：确保 Pod 分配到有 NPU 的节点

### 3.5.2 HCCS、HCCL、RoCE 和 Volcano 的关系

| 技术 | 与 Volcano 的关系 |
|------|-------------------|
| HCCS | NPU 间高速互联协议，Volcano 通过 NetworkTopology/HyperNode 表达 HCCS 拓扑 |
| HCCL | NPU 集合通信库，Volcano 通过 Gang Scheduling 确保所有 NPU 同时就绪 |
| RoCE | 跨节点高速网络，Volcano 通过 HyperNode 表达 RoCE 网络拓扑 |

### 3.5.3 Volcano 在昇腾场景下可以承担哪些职责

**已实现的能力**：

1. **Gang Scheduling**：通过 PodGroup + gang 插件，确保多机多卡任务整体调度
2. **Ascend vNPU 支持**：`deviceshare` 插件支持 Ascend 310P vNPU（MindCluster 和 HAMI 后端）
3. **网络拓扑调度**：通过 HyperNode CRD + `network-topology-aware` 插件表达网络拓扑
4. **Queue 资源管理**：通过 Queue 实现多租户 NPU 资源隔离

**源码证据**：

```go
// 源码: pkg/scheduler/plugins/deviceshare/deviceshare.go
// deviceshare 插件支持多种设备后端
type DeviceSharePlugin struct {
    // ...
    gpuExclusive *GPUExclusive       // GPU 独占
    gpuShare     *GPUShare           // GPU 共享
    vGPU         *vGPU               // vGPU (HAMI)
    ascendvNPU   *AscendvNPU         // Ascend vNPU
    ascendNPU    *AscendNPU          // Ascend NPU (MindCluster)
}
```

### 3.5.4 哪些能力需要外部配合

| 能力 | 需要的外部组件 | Volcano 的角色 |
|------|---------------|---------------|
| NPU 设备发现 | Ascend Device Plugin | Volcano 通过 deviceshare 插件读取设备信息 |
| HCCS 拓扑上报 | NPU 拓扑感知插件 / Agent | Volcano 通过 HyperNode CRD 表达拓扑 |
| HCCL 通信优化 | HCCL 库 | Volcano 通过 Gang Scheduling 确保 NPU 就绪 |
| RoCE 网络亲和 | RoCE 网络插件 | Volcano 通过 NetworkTopology 确保网络亲和 |
| 超节点调度 | 平台层自定义逻辑 | Volcano 通过 HyperNode 表达超节点拓扑 |

### 3.5.5 源码中是否直接体现 Ascend / NPU / HCCS / RoCE

**部分体现**：

1. **Ascend vNPU**：`pkg/scheduler/plugins/deviceshare/` 中有 `AscendvNPU` 和 `AscendNPU` 实现
2. **MindCluster 集成**：`third_party/mindcluster/` 有引用
3. **HAMI 集成**：`third_party/hami/` 有引用

**未直接体现**：
1. **HCCS 互联协议**：源码中未发现 HCCS 专属逻辑
2. **HCCL 通信库**：源码中未发现 HCCL 专属逻辑
3. **RoCE 网络亲和**：源码中未发现 RoCE 专属逻辑（但 NetworkTopology 可以表达）

### 3.5.6 如何设计面向昇腾 A3 超节点的大模型推理调度方案

```mermaid
graph TB
    subgraph "调度方案设计"
        subgraph "CRD 层"
            HyperNode_Top["HyperNode: atlas-a3-superpod<br/>(tier=3, tierName=superpod)"]
            HyperNode_Row["HyperNode: row-01<br/>(tier=2, tierName=row)"]
            HyperNode_Rack["HyperNode: rack-01<br/>(tier=1, tierName=rack)"]
            Node1["Node 1 (NPU x8)"]
            Node2["Node 2 (NPU x8)"]
        end

        subgraph "Volcano 调度"
            PG["PodGroup<br/>(minMember=16)"]
            NetTopo["NetworkTopology<br/>(mode=hard, highestTier=1)"]
            Queue["Queue: inference<br/>(capability: 128 NPU)"]
        end

        subgraph "推理服务"
            Prefill["Prefill Workers<br/>(8 Pod, 每 Pod 8 NPU)"]
            Decode["Decode Workers<br/>(8 Pod, 每 Pod 8 NPU)"]
        end

        HyperNode_Top --> HyperNode_Row
        HyperNode_Row --> HyperNode_Rack
        HyperNode_Rack --> Node1
        HyperNode_Rack --> Node2
        PG --> NetTopo
        NetTopo --> HyperNode_Rack
        Queue --> PG
        Prefill --> PG
        Decode --> PG
    end
```

**关键设计点**：

1. **定义 HyperNode 层级**：
   - Tier 1：rack（机架级，HCCS 域）
   - Tier 2：row（行级）
   - Tier 3：superpod（超节点级）

2. **PodGroup 配置**：
   ```yaml
   spec:
     minMember: 16
     networkTopology:
       mode: "hard"
       highestTierAllowed: 1  # 最多跨 1 层（同机架）
   ```

3. **Queue 配置**：
   ```yaml
   spec:
     capability:
       huawei.com/npu: "128"
     guarantee:
       huawei.com/npu: "64"
   ```

4. **deviceshare 插件配置**：
   - 使用 MindCluster 或 HAMI 后端
   - 配置 NPU 独占模式

---

## 3.6 关键优化技术总结

### 优化技术一览

| 技术 | 源码位置 | 作用 | AI 场景价值 |
|------|---------|------|------------|
| **Gang Scheduling** | `plugins/gang/` | 整体调度 | 避免分布式训练死锁和资源浪费 |
| **PodGroup 整体调度** | PodGroup CRD | 调度单元抽象 | 表达多 Pod 任务的 Gang 语义 |
| **Queue 多租户** | `plugins/proportion/` + `capacity/` | 资源隔离 | 多团队共享 GPU 集群 |
| **DRF 公平调度** | `plugins/drf/` | 公平分配 | 防止大任务饿死小任务 |
| **Proportion 资源划分** | `plugins/proportion/` | 按权重分配 | 按团队配额分配 GPU |
| **Priority 抢占** | `plugins/preempt/` | 高优先级抢占 | 在线推理抢占离线训练 |
| **Reclaim 回收** | `actions/reclaim/` | 资源回收 | 空闲资源自动归还 |
| **Backfill 回填** | `actions/backfill/` | 填充碎片 | 提高 GPU 利用率 |
| **Binpack 装箱** | `plugins/binpack/` | 紧凑装箱 | 减少 GPU 碎片 |
| **NUMA-aware** | `plugins/numaaware/` | NUMA 亲和 | 降低内存访问延迟 |
| **NetworkTopology** | `plugins/network-topology-aware/` | 网络拓扑 | 减少 NPU 间通信延迟 |
| **deviceshare** | `plugins/deviceshare/` | 设备共享 | GPU/NPU 共享和独占 |
| **HyperNode** | HyperNode CRD | 拓扑抽象 | 表达 HCCS/RoCE 网络拓扑 |
| **SubGroupPolicy** | PodGroup CRD | 子组策略 | TP/PP/EP 并行拓扑 |
| **LWS 集成** | 外部系统 | 生命周期管理 | PD 分离服务管理 |

---

## 3.7 面试高频问题与参考回答

### 基础概念（1-10）

**Q1: Volcano 是什么？**

> Volcano 是 CNCF 孵化的 Kubernetes 原生批调度系统，为 AI 训练、大模型推理、大数据、HPC 等场景提供 Gang Scheduling、Queue 资源管理、公平调度、抢占回收等能力。它弥补了 K8s 默认调度器只调度单个 Pod 的不足，支持多 Pod 任务的整体调度。

**Q2: Volcano 和 Kubernetes 默认 Scheduler 有什么区别？**

> K8s 默认调度器每次只调度一个 Pod，不理解任务级别的概念。Volcano 通过 PodGroup 实现 Gang Scheduling（整体调度），通过 Queue 实现多租户资源隔离和公平调度，通过 Job CRD 实现作业生命周期管理（Restart/Abort/Resume），通过 Plugin 机制支持 NUMA、GPU、网络拓扑等高级调度需求。

**Q3: Volcano 为什么适合 AI workload？**

> AI 训练任务需要多个 Pod 同时启动（Gang Scheduling），需要 GPU/NPU 设备亲和，需要网络拓扑亲和（减少通信延迟），需要资源预留和公平共享。Volcano 通过 PodGroup/Gang、deviceshare、NetworkTopology/Queue 等机制原生支持这些需求。

**Q4: Gang Scheduling 是什么？**

> Gang Scheduling 是一种调度策略，要求一组相关的任务同时被调度，要么全部运行，要么一个都不运行。在 Volcano 中，通过 PodGroup 的 `minAvailable` 字段实现：只有当至少 `minAvailable` 个 Pod 都能被分配资源时，这些 Pod 才会被实际调度。

**Q5: 为什么分布式训练需要 Gang Scheduling？**

> 分布式训练需要所有 Worker 同时启动，否则会出现：(1) 先启动的 Worker 空转浪费 GPU 资源；(2) 某些框架（如 NCCL）会因为等待未就绪的 Worker 而死锁。Gang Scheduling 确保要么所有 Worker 同时启动，要么一个都不启动。

**Q6: PodGroup 是什么？**

> PodGroup 是 Volcano 的核心 CRD，将多个 Pod 组织为一个调度单元。关键字段包括 `minMember`（最少 Pod 数）、`minResources`（最少资源需求）、`queue`（目标队列）。PodGroup 的 Phase 流转为 Pending → Inqueue → Running → Completed。

**Q7: minAvailable 是什么？**

> `minAvailable` 存在于 Job 级别和 Task 级别。Job 级别的 `minAvailable` 表示整个 Job 至少需要多少个 Pod 同时运行。Task 级别的 `minAvailable` 表示单个 Task 至少需要多少个 Pod。Mutating Webhook 默认设为 replicas。在 PodGroup 中，这个值体现为 `minMember`。

**Q8: minResources 是什么？**

> `minResources` 是 PodGroup 的最小资源需求。Scheduler 在 enqueue 阶段检查集群是否有足够的资源满足 `minResources`。如果不足，PodGroup 保持 Pending 状态，不会进入调度流程。这避免了在资源不足时创建 Pod 导致的浪费。

**Q9: Volcano 如何保证一个任务整体调度？**

> 通过 gang 插件的 `JobReadyFn` 实现：在 allocate 阶段，每个 Task 被分配到 Node 后，检查 `ReadyTaskNum >= MinAvailable`。如果未达到，Task 被 Pipeline（暂不 Bind）；如果达到，Commit 所有 Pipeline 的 Task 并发送 Bind 请求。如果始终达不到 `MinAvailable`，所有 Task 保持 Pending。

**Q10: Volcano Queue 是什么？**

> Queue 是多租户资源管理的核心 CRD。关键字段包括 `weight`（权重）、`capability`（最大容量）、`deserved`（应得资源）、`guarantee`（保留资源）、`reclaimable`（是否可回收）、`parent`（父队列）。Queue 支持层级结构，通过 `capacity` 插件实现层级资源管理。

### 调度机制（11-22）

**Q11: Queue 如何实现多租户资源隔离？**

> 通过三个资源字段：`capability`（硬上限，不能超过）、`deserved`（软上限，超过可被回收）、`guarantee`（硬下限，不会被回收）。proportion/capacity 插件确保每个队列的资源使用在合理范围内，DRF 插件确保公平分配。

**Q12: DRF 是什么？**

> DRF（Dominant Resource Fairness）是一种公平调度算法。核心思想：计算每个 Job 在所有资源维度中使用比例最高的那个维度（dominant share），优先调度 dominant share 低的 Job。这确保了无论 Job 的资源需求形态如何，都能获得公平的资源份额。

**Q13: Proportion 插件做什么？**

> Proportion 插件实现按权重的比例分配：`deserved = totalResource * (weight / sumOfWeights)`。它还负责检查队列是否 overused（allocated > deserved）、是否可以入队（minResources 不超过 capability）、以及触发资源回收。

**Q14: Priority 插件做什么？**

> Priority 插件实现基于优先级的排序和抢占：(1) Job 和 Task 按 Priority 排序，高优先级先调度；(2) 高优先级 Job 可以抢占低优先级 Job 的资源；(3) 只能抢占优先级严格低于自己的 Job/Task。

**Q15: Preempt 和 Reclaim 有什么区别？**

> Preempt（抢占）是高优先级任务抢占低优先级任务的资源，基于优先级差异。Reclaim（回收）是当一个队列的资源使用超过 deserved 时，其他队列回收其多余资源，基于队列配额。两者都受 conformance/pdb/cdp 插件保护。

**Q16: Backfill 是什么？**

> Backfill（回填）是在 allocate 之后执行的 Action，用小任务填充集群中的碎片资源。当大任务因为资源碎片无法调度时，Backfill 尝试将小任务调度到有碎片的 Node，提高整体资源利用率。

**Q17: Binpack 为什么能提高资源利用率？**

> Binpack 插件通过给已使用的 Node 更高的分数，使新任务优先调度到已部分使用的 Node 上。这导致任务紧凑排列（像装箱一样），减少了 Node 级别的资源碎片。与 Spread（分散）策略相反，Binpack 更适合 GPU 集群，因为 GPU 是昂贵资源。

**Q18: Volcano Scheduler 的调度周期是什么？**

> 调度周期（runOnce）：(1) 加锁，复制当前配置；(2) OpenSession — 从 Cache 快照集群状态，初始化 Plugin；(3) 按顺序执行 Action（默认 enqueue → allocate → backfill）；(4) CloseSession — 更新 PodGroup/Queue 状态，提交 Bind/Evict 请求。每个周期由 `schedulePeriod` 控制。

**Q19: Session 是什么？**

> Session 是一个调度周期的核心数据结构，包含集群状态快照（Jobs/Nodes/Queues）、Plugin 回调函数集合、以及调度决策的 Statement。Session 在每个调度周期开始时从 Cache 创建，结束时销毁，不持有持久状态。

**Q20: Action 是什么？**

> Action 是调度流程的阶段，代表调度器在一个周期中要执行的操作。内置 Action 包括 enqueue（入队）、allocate（分配）、backfill（回填）、preempt（抢占）、reclaim（回收）、gangpreempt/gangreclaim、shuffle。Action 通过调用 Session 方法触发 Plugin 回调。

**Q21: Plugin 是什么？**

> Plugin 是调度策略的实现，通过注册回调函数来影响调度决策。内置 24 个 Plugin，如 gang（Gang Scheduling）、priority（优先级）、drf（公平调度）、binpack（装箱）、predicates（过滤）、nodeorder（打分）等。Plugin 在 Session 创建时注册回调，在 Action 执行时被调用。

**Q22: Action 和 Plugin 有什么关系？**

> Action 是调度阶段，Plugin 是调度策略。Action 通过调用 Session 的方法（如 `ssn.JobOrderFn()`、`ssn.PredicateFn()`）触发 Plugin 注册的回调。例如，allocate Action 调用 `ssn.PredicateFn()` 时，predicates Plugin 的过滤逻辑会被执行。Action 决定"做什么"，Plugin 决定"怎么做"。

### 扩展和集成（23-32）

**Q23: Volcano 如何扩展一个自定义调度插件？**

> 三种方式：(1) 编译时注册 — 在 `pkg/scheduler/plugins/` 下创建目录，实现 `Plugin` 接口，在 `factory.go` 中注册；(2) 运行时加载 — 通过 `LoadCustomPlugins()` 加载 .so 动态库；(3) 外部扩展 — 使用 extender 插件，通过 HTTP 接口调用外部服务。

**Q24: Volcano 如何和 LWS 结合？**

> LWS（LeaderWorkerSet）管理多 Pod 服务的角色依赖（Leader/Worker），Volcano 管理这些 Pod 的调度。LWS 创建的 Pod 指定 `schedulerName: volcano`，PodGroup Controller 自动创建 PodGroup，Volcano 通过 Gang Scheduling 确保整体调度。LWS 负责"什么角色先启动"，Volcano 负责"放在哪个 Node"。

**Q25: Volcano 如何支撑大模型推理服务？**

> 通过以下机制：(1) PodGroup + Gang Scheduling 确保所有推理 Pod 同时启动；(2) Queue 管理推理资源配额；(3) NetworkTopology 确保网络亲和；(4) deviceshare 管理 GPU/NPU 设备；(5) Job 多 Task 表达 Router + Prefill + Decode 角色。

**Q26: Volcano 如何支撑 PD 分离？**

> PD 分离通过 Job 多 Task 或 LWS 表达 Prefill Worker、Decode Worker、Router 的角色。Volcano 通过 PodGroup Gang Scheduling 确保所有组件同时获得资源，通过 NetworkTopology 确保 Prefill 和 Decode 在同一网络域（减少 KVCache 传输延迟）。但 KVCache 传输协议、请求路由策略等需要推理引擎和外部系统处理。

**Q27: Volcano 能不能直接解决 KVCache 传输？**

> 不能。KVCache 传输是推理引擎（vLLM/SGLang）和传输系统（LMCache/Mooncake）的职责。Volcano 的价值是通过网络拓扑调度确保 Prefill 和 Decode Worker 在同一网络域，减少传输延迟。KVCache 的序列化、传输、缓存管理不在 Volcano 的调度范围内。

**Q28: Volcano 与 vLLM / SGLang / Ascend-vLLM 的边界是什么？**

> Volcano 是通用调度器，负责"Pod 放在哪个 Node"。vLLM/SGLang/Ascend-vLLM 是推理引擎，负责"如何高效推理"。两者通过标准的 K8s 接口交互：推理引擎创建 Pod（指定 schedulerName），Volcano 决定调度到哪个 Node。

**Q29: Volcano 在昇腾 NPU 场景下有什么价值？**

> (1) Gang Scheduling 确保多机多卡 NPU 任务整体调度；(2) deviceshare 插件支持 Ascend vNPU（MindCluster/HAMI）；(3) NetworkTopology/HyperNode 可以表达 HCCS/RoCE 网络拓扑；(4) Queue 实现 NPU 资源的多租户管理。但 HCCS/HCCL 的具体实现需要设备插件和平台层配合。

**Q30: HCCS、HCCL、RoCE 和 Volcano 的关系是什么？**

> HCCS（NPU 间互联协议）和 RoCE（跨节点高速网络）的拓扑结构可以通过 HyperNode CRD 表达，network-topology-aware 插件根据拓扑进行调度。HCCL（集合通信库）的调度需求通过 Gang Scheduling 满足。但这些协议的具体实现不在 Volcano 中，需要设备插件和平台层配合。

### 场景分析（31-40）

**Q31: Volcano 如何支持多机多卡推理？**

> 通过 Job CRD 定义多 Task（如 master + worker），设置 `minAvailable` 为总 Pod 数。Gang Scheduling 确保所有 Pod 同时获得资源。NetworkTopology 确保 Pod 在同一网络拓扑域。deviceshare 确保 GPU/NPU 独占或共享。

**Q32: Volcano 如何支持 DeepSeek / Qwen / MoE 推理部署？**

> MoE 模型需要多机多卡（如 8 机 64 卡），Expert 分布在不同节点，需要 All-to-All 通信。Volcano 通过：(1) Gang Scheduling 确保 64 卡同时获得资源；(2) NetworkTopology/HyperNode 确保节点在同一 HCCS/RoCE 域；(3) SubGroupPolicy 表达 TP/PP/EP 拓扑约束。

**Q33: EP / TP / PP 这些并行方式和调度器有什么关系？**

> Tensor Parallel (TP) 需要同节点多卡，Pipeline Parallel (PP) 需要跨节点低延迟网络，Expert Parallel (EP) 需要 All-to-All 通信。调度器通过 Gang Scheduling 确保所有并行单元同时启动，通过 NetworkTopology 确保网络亲和，通过 SubGroupPolicy 表达不同并行组的拓扑约束。

**Q34: 如果一个 PodGroup 资源不足，Volcano 会怎么处理？**

> (1) enqueue 阶段：检查 minResources，不满足则保持 Pending；(2) allocate 阶段：Predicate 失败，无法分配；(3) preempt 阶段：尝试抢占低优先级任务；(4) reclaim 阶段：尝试从 overused 队列回收资源；(5) backfill 阶段：尝试用小任务填充碎片。如果都无法满足，PodGroup 保持 Inqueue，等待下一轮调度。

**Q35: 如果某个任务优先级高，Volcano 如何抢占资源？**

> preempt Action 执行抢占：(1) 按优先级排序 Job；(2) 对高优先级 Job 的 Pending Task，查找可被抢占的 Task（通过 PreemptableFn）；(3) gang 插件：只能抢占 ReadyTaskNum > MinAvailable 的 Job；(4) priority 插件：只能抢占优先级更低的 Task；(5) conformance 插件：不能抢占系统关键 Pod；(6) 执行 Evict，释放资源给高优先级 Task。

**Q36: 如果集群资源碎片严重，Volcano 如何优化？**

> (1) Binpack 插件：紧凑装箱，减少 Node 级碎片；(2) Backfill Action：用小任务填充碎片；(3) Reclaim 回收：回收 overused 队列的资源；(4) NetworkTopology：通过 HyperNode 引导任务集中到特定拓扑域。

**Q37: Volcano 的局限性是什么？**

> (1) 不是推理引擎，不处理模型推理逻辑；(2) 不处理 KVCache 传输；(3) 不处理请求路由和负载均衡；(4) GPU/NPU 拓扑感知依赖外部设备插件；(5) HCCS/HCCL 等硬件级优化需要平台层配合；(6) 调度延迟可能不适合毫秒级推理场景。

**Q38: Volcano 和 Kueue 有什么区别？**

> Kueue 只管理 PodGroup 和 Queue 的准入（"允不允许运行"），不自带调度器，依赖 K8s 默认调度器做实际调度。Volcano 是完整的调度器 + 控制器系统，自己决定"放在哪个 Node"。Volcano 支持更丰富的调度策略（DRF、Binpack、NetworkTopology 等），Kueue 更轻量。

**Q39: Volcano 和 Kubeflow Training Operator 是什么关系？**

> 两者互补。Kubeflow Training Operator 管理训练任务的生命周期（创建 Pod、监控状态、处理故障），Volcano 管理这些 Pod 的调度（决定放在哪个 Node、Gang Scheduling、资源管理）。Training Operator 创建的 Pod 可以指定 `schedulerName: volcano` 使用 Volcano 调度。

**Q40: 如果让你基于 Volcano 设计一个大模型推理调度系统，你会怎么设计？**

> 分层设计：
> 1. **服务层**：定义推理服务 CRD（包含 Router、Prefill Workers、Decode Workers 的角色和资源需求）
> 2. **调度层**：使用 Volcano 的 PodGroup + Gang Scheduling 确保整体调度，NetworkTopology 确保网络亲和，Queue 管理资源配额
> 3. **设备层**：通过 deviceshare 管理 GPU/NPU，通过 HyperNode 表达硬件拓扑
> 4. **传输层**：通过 LMCache/Mooncake 处理 KVCache 传输，Volcano 通过拓扑调度优化传输路径
> 5. **监控层**：通过 Volcano 的 Metrics + 自定义指标实现推理服务质量监控

### 补充问题（41-45）

**Q41: Volcano 的 Statement 是什么？**

> Statement 是调度决策的事务对象，支持 Commit（提交所有操作）和 Discard（回滚所有操作）。在 allocate 阶段，每个 Task 的分配被记录到 Statement 中。如果 JobReady() 返回 true，Commit 所有操作（发送 Bind 请求）；否则 Discard（回滚 Pipeline 的 Task）。

**Q42: Volcano 的 Plugin Tier 是什么？**

> Plugin 按 Tier 分组，Tier 0 的 Plugin 优先执行。如果 Tier 0 的 Plugin 已给出确定性结果，Tier 1 的 Plugin 不会被调用。默认配置中，priority/gang/conformance 在 Tier 0，drf/predicates/proportion/nodeorder 在 Tier 1。

**Q43: Volcano 如何处理 Job 故障恢复？**

> 通过 LifecyclePolicy 实现：定义事件（如 PodFailed、PodEvicted）和对应的动作（如 RestartJob、RestartTask、RestartPod）。Job Controller 在收到事件时匹配策略并执行动作。支持延迟执行（Timeout）和按退出码匹配（ExitCode）。

**Q44: Volcano 的 HyperNode 和 Node 有什么区别？**

> HyperNode 是网络拓扑的抽象节点，可以包含物理 Node 或子 HyperNode。通过层级结构（如 rack → row → datacenter）表达网络拓扑。Scheduler 的 network-topology-aware 插件根据 HyperNode 进行拓扑感知调度，优先将任务放在同一 HyperNode 内。

**Q45: Volcano 的 SubGroupPolicy 是什么？**

> SubGroupPolicy 是 PodGroup 的子组调度策略，用于表达 TP/PP 等并行方式的拓扑约束。每个 SubGroupPolicy 定义 `subGroupSize`（每组 Pod 数）、`minSubGroups`（最少组数）、`networkTopology`（拓扑约束）。例如，TP=8 时，每个 SubGroup 8 个 Pod 在同一节点。

---

## 核心结论

1. Gang Scheduling 是 Volcano 的核心差异化能力，通过 PodGroup + gang 插件实现。
2. Queue 是多租户资源管理的核心，通过 proportion/capacity/drf 插件实现公平调度。
3. Preempt 和 Reclaim 是资源管理的重要机制，分别处理跨优先级和跨队列的资源竞争。
4. Volcano 与 LWS 是互补关系，LWS 管理生命周期，Volcano 管理调度。
5. Volcano 源码中没有直接实现 PD 分离和 KVCache 传输，但可以通过通用调度能力支撑。
6. 昇腾 NPU 场景下，Volcano 已有 deviceshare 插件的 vNPU 支持，但 HCCS/HCCL 需要外部配合。
7. 面试中需要区分"Volcano 已实现的能力"和"需要外部系统配合的能力"。

## 源码证据

- Gang 插件：`pkg/scheduler/plugins/gang/gang.go`
- proportion 插件：`pkg/scheduler/plugins/proportion/proportion.go`
- DRF 插件：`pkg/scheduler/plugins/drf/drf.go`
- deviceshare 插件：`pkg/scheduler/plugins/deviceshare/deviceshare.go`
- network-topology-aware 插件：`pkg/scheduler/plugins/network-topology-aware/`
- enqueue Action：`pkg/scheduler/actions/enqueue/enqueue.go`
- allocate Action：`pkg/scheduler/actions/allocate/allocate.go`
- preempt Action：`pkg/scheduler/actions/preempt/preempt.go`
- reclaim Action：`pkg/scheduler/actions/reclaim/reclaim.go`
- backfill Action：`pkg/scheduler/actions/backfill/backfill.go`

## 面试可能追问

1. Gang Scheduling 的实现细节是什么？（JobReadyFn + Pipeline + Commit）
2. DRF 的 dominant share 怎么计算？（每个资源维度的使用比例，取最大值）
3. Preempt 和 Reclaim 的保护机制是什么？（conformance + pdb + cdp + guarantee）
4. Volcano 怎么和 LWS 配合？（Pod 指定 schedulerName，PodGroup Controller 自动创建 PodGroup）
5. PD 分离场景下 Volcano 的价值是什么？（Gang Scheduling + NetworkTopology + Queue）
6. 昇腾场景下 Volcano 已有什么能力？（deviceshare vNPU + NetworkTopology + Gang）

## 需要继续深入的位置

1. `pkg/scheduler/plugins/drf/drf.go` — DRF 算法的完整实现
2. `pkg/scheduler/plugins/capacity/capacity.go` — 层级队列的完整实现
3. `pkg/scheduler/plugins/deviceshare/` — Ascend vNPU 的具体实现
4. `pkg/scheduler/plugins/network-topology-aware/` — HyperNode 调度的完整实现
5. `docs/design/` — 设计文档中关于 Gang Scheduling、DRF、Capacity 的详细设计
