# Volcano 拓扑感知、亲和调度、PD 分离与大模型推理面试专题

> 本文档聚焦面试中最高频、最有深度的 Volcano 问题，涵盖拓扑感知调度、亲和调度（整体/分组）、PD 分离、LWS 集成、昇腾 A3 超节点等场景。每个回答均附源码路径，可直接复述。

---

## 目录

1. [拓扑感知调度（HyperNode / NetworkTopology）](#1-拓扑感知调度)
2. [亲和调度：整体亲和与分组亲和](#2-亲和调度)
3. [Gang Scheduling 内部机制](#3-gang-scheduling-内部机制)
4. [PD 分离与大模型推理](#4-pd-分离与大模型推理)
5. [LWS 集成与 Volcano 亲和调度](#5-lws-集成与-volcano-亲和调度)
6. [昇腾 NPU / Atlas A3 超节点场景](#6-昇腾-npu--atlas-a3-超节点场景)
7. [设备共享与 GPU/NPU 调度](#7-设备共享与-gpunpu-调度)
8. [综合设计题](#8-综合设计题)

---

## 1. 拓扑感知调度

### Q1: Volcano 的 HyperNode 是什么？它的层级结构是怎样的？

**答：** HyperNode 是 Volcano 用于表达**网络拓扑层级**的 CRD（`topology.volcano.sh/v1alpha1`），它将物理节点组织为一棵树。

- **叶子节点**（Tier=0）：对应一个物理 K8s Node。
- **中间节点**（Tier=1,2,...）：对应机架（rack）、行（row）、数据中心（dc）等拓扑域。
- **虚拟顶层**：Session 创建时自动添加一个 `ClusterTopHyperNode`（Tier=最大实际Tier+1），作为所有根节点的父节点。

**核心字段**（源码：`staging/src/volcano.sh/apis/pkg/apis/topology/v1alpha1/hypernode_types.go`）：
- `Spec.Tier`：层级编号，越低表示网络距离越近。
- `Spec.TierName`：层级名称，如 `rack`、`row`、`dc`。
- `Spec.Members`：成员列表，每个成员的 `Type` 可以是 `Node`（物理节点）或 `HyperNode`（子拓扑节点）。

**树的构建**（源码：`pkg/scheduler/api/hyper_node_info.go`，`BuildHyperNodeCache()`）：
- 递归遍历 Members，如果 Type 是 HyperNode，则建立父子关系。
- 叶子 HyperNode 聚合其包含的真实 Node 到 `realNodesSet`。

**面试追问：** 为什么需要虚拟 ClusterTopHyperNode？→ 为了确保所有 HyperNode 有共同祖先，简化 LCA（最近公共祖先）计算和 BFS 搜索。

---

### Q2: 什么是 LCA（最近公共祖先）？在 Volcano 调度中有什么作用？

**答：** LCA（Least Common Ancestor）是两个 HyperNode 在树中的最近公共祖先。

**源码**：`pkg/scheduler/api/hyper_node_info.go`，`GetLCAHyperNode()` 函数（line 787）。
- 算法：从两个 HyperNode 向上遍历祖先链，找到第一个交集节点。

**在调度中的作用**：

1. **AllocatedHyperNode 追踪**：当一个 Job 的 Task 被分配到不同 HyperNode 时，`AllocatedHyperNode` 被设为这些 HyperNode 的 LCA。随着分配进行，LCA 可能向上移动。

2. **节点打分**：`network-topology-aware` 插件的 `BatchNodeOrderFn`（源码：`pkg/scheduler/plugins/network-topology-aware/network_topology_aware.go` line 559）计算候选节点所在 HyperNode 与 `AllocatedHyperNode` 的 LCA，LCA 的 Tier 越低（越近），得分越高：
   ```
   score = (maxTier - LCA.tier) / (maxTier - minTier)
   ```

3. **HyperNode 恢复**：调度器重启时，通过已分配 Task 所在 Node 的 HyperNode 的 LCA 恢复 `AllocatedHyperNode`。

---

### Q3: NetworkTopology 的 hard 和 soft 模式有什么区别？

**答：**

| 维度 | hard 模式 | soft 模式 |
|------|----------|----------|
| 约束强度 | 强制：Job 的所有 Task 必须在同一 HyperNode 内（Tier ≤ HighestTierAllowed） | 软性：优先在同一 HyperNode，但可以跨域 |
| 实现方式 | BFS 搜索时过滤掉超过 HighestTierAllowed 的 HyperNode | Session 创建时转换为 hard 模式，但 maxTier 设为 ClusterTopHyperNode 的 Tier |
| 适用场景 | 多机多卡训练、NPU 互联（HCCS 域内） | 推理服务、对延迟不敏感的批处理 |

**源码证据**（`pkg/scheduler/framework/session.go` line 286-314）：
```go
// soft 模式转换为 hard 模式
if topology.Mode == scheduling.NetworkTopologyModeSoft {
    highestTierAllowed = ssn.HyperNodesTiers[len(ssn.HyperNodesTiers)-1] // ClusterTopHyperNode tier
    topology.Mode = scheduling.NetworkTopologyModeHard
}
```

---

### Q4: BFS 梯度搜索算法是怎么工作的？

**答：** 梯度搜索是 Volcano 找到满足拓扑约束的候选 HyperNode 的核心算法。

**源码**：`pkg/scheduler/plugins/network-topology-aware/network_topology_aware.go`，`hyperNodeGradientFn()`（line 602-647）。

**算法步骤**：

1. **确定搜索起点**（`GetSearchRoot`，line 677）：
   - 首次调度：从 `ClusterTopHyperNode` 开始。
   - 已有部分分配：从 `AllocatedHyperNode` 与 `HighestTierAllowed` 的交集开始。

2. **BFS 遍历**（line 615-632）：
   - 从搜索起点开始，逐层向下遍历子 HyperNode。
   - 对每个 HyperNode 检查**资格**（`isEligibleHyperNode`）：
     - Tier 不能超过 `HighestTierAllowed`。
     - idle 或 futureIdle 资源要满足 `minResource`。
   - 合格的 HyperNode 按 Tier 分组。

3. **按 Tier 排序返回**（line 634-646）：返回 `[][]*HyperNodeInfo`，外层按 Tier 从低到高排序（最低 Tier = 最近网络距离优先）。

**调度流程**：Allocate Action 遍历梯度，从最低 Tier（最紧密）开始尝试，找到可行解就 Commit。这保证了**尽量将任务放在最近的拓扑域**。

**面试追问：** 抢占场景下梯度搜索有什么不同？→ 抢占时梯度顺序被反转（`reverseAndCapEvictionGradients`，line 732-754），从最高 Tier（最宽域）开始搜索，因为抢占需要更大的资源空间。返回的 HyperNode 数量被 `maxHyperNodesForEviction`（默认 8）限制。

---

### Q5: Allocate Action 如何做多 HyperNode 的 Dry-run 选择？

**答：** 对于有拓扑约束的 Job，Allocate Action 不会直接分配，而是先在多个 HyperNode 上做 Dry-run（试运行），选出最佳方案后再 Commit。

**源码**：`pkg/scheduler/actions/allocate/allocate.go`，`allocateForJob()`（line 350-443）。

**流程**：

1. 获取 Job 的梯度搜索结果：`HyperNodeGradientForJobFn(job, ClusterTopHyperNode, PurposeAllocate)`
2. 对每个梯度（Tier），对每个该 Tier 的 HyperNode：
   - 克隆当前 Worksheet（保存操作上下文的快照）
   - 尝试将所有 SubJob 分配到这个 HyperNode（Dry-run）
   - 如果 Job 变为 Ready 或 Pipelined，保存这个方案
   - **Discard** 这个 Dry-run 的 Statement（回滚）
3. 在当前梯度的所有可行 HyperNode 中，通过 `HyperNodeOrderFn` 打分选出最佳
4. **RecoverOperations** 恢复最佳方案的 Statement
5. **Commit** 最佳方案

**核心设计模式**：Dry-run + Select-best → 先试所有可能，选最优解。

---

### Q6: SubGroupPolicy 是什么？和 PartitionPolicy 有什么区别？

**答：** 两者都是将 PodGroup/Job 的 Pod 分成多个子组（SubGroup），每个子组有独立的拓扑约束和 Gang 语义。

| 维度 | SubGroupPolicy | PartitionPolicy |
|------|---------------|----------------|
| 定义位置 | PodGroup Spec | Job TaskSpec |
| 作用层级 | PodGroup 级别 | Task 级别 |
| 分组方式 | 通过 `LabelSelector` + `MatchLabelKeys` 按标签值分组 | 通过 `TotalPartitions` * `PartitionSize` = Replicas 固定分组 |
| 每组大小 | `SubGroupSize` | `PartitionSize` |
| 最少组数 | `MinSubGroups` | `MinPartitions` |
| 拓扑约束 | 每组独立的 `NetworkTopology` | 每组独立的 `NetworkTopology` |

**源码**：
- SubGroupPolicySpec：`staging/src/volcano.sh/apis/pkg/apis/scheduling/v1beta1/types.go` line 228-266
- PartitionPolicySpec：`staging/src/volcano.sh/apis/pkg/apis/batch/v1alpha1/job.go` line 284-303

**SubJob 数据模型**（`pkg/scheduler/api/sub_job_info.go`）：
- `GID`：同策略的所有 SubJob 共享的组 ID。
- `UID`：单个 SubJob 的唯一 ID。
- `AllocatedHyperNode`：此 SubJob 被分配到的 HyperNode。
- `NominatedHyperNode`：Gang Preempt/Reclaim 设置的提名 HyperNode（快速路径）。
- `MinAvailable`：此 SubJob 的 Gang 最小值（= SubGroupSize）。

**面试追问：** SubGroupPolicy 在 TP/PP 场景下怎么用？→ TP=8 时，设置 `SubGroupSize=8`，每个 SubGroup 的 8 个 Pod 会被分配到同一节点（同 HyperNode Tier 0），实现 Tensor Parallel。PP 的不同阶段可以用不同的 SubGroupPolicy 表达。

---

## 2. 亲和调度

### Q7: Volcano 提供了几种亲和调度机制？

**答：** Volcano 提供**四种**亲和机制，作用于不同层级：

| 机制 | 作用层级 | 源码位置 | 配置方式 |
|------|---------|---------|---------|
| **NodeGroup 亲和** | Queue → NodeGroup | `plugins/nodegroup/nodegroup.go` | Queue Spec.Affinity |
| **TaskTopology 亲和** | Job 内 Task 间 | `plugins/task-topology/topology.go` | PodGroup 注解 |
| **NetworkTopology 亲和** | Job → HyperNode | `plugins/network-topology-aware/` | PodGroup/Job Spec.NetworkTopology |
| **K8s 原生亲和** | Pod → Node | `plugins/predicates/predicates.go` | Pod Spec.Affinity |

---

### Q8: 什么是整体亲和（Job-Level Affinity）？

**答：** 整体亲和是指**一个 Job 的所有 Task 被调度到同一拓扑域**。

**实现方式**：通过 Job/PodGroup 的 `NetworkTopology` 字段：

```yaml
apiVersion: batch.volcano.sh/v1alpha1
kind: Job
spec:
  networkTopology:
    mode: "hard"
    highestTierAllowed: 1   # 所有 Task 必须在同一 Tier 1 的 HyperNode 内（如同机架）
  tasks:
    - name: worker
      replicas: 8
```

**调度流程**（源码：`pkg/scheduler/actions/allocate/allocate.go`，`allocateForJob()`）：
1. BFS 搜索 Tier ≤ 1 的所有 HyperNode。
2. 对每个 HyperNode Dry-run 分配所有 8 个 Task。
3. 如果 8 个 Task 都能分配到这个 HyperNode 内的 Node，选最佳 HyperNode Commit。

**面试追问：** 如果 highestTierAllowed=0 会怎样？→ 所有 Task 必须在同一叶子 HyperNode 内，即同一物理节点。这在昇腾场景下等价于要求所有 NPU 在同一 HCCS 域。

---

### Q9: 什么是分组亲和（SubGroup-Level Affinity）？

**答：** 分组亲和是指将 Job 的 Pod 分成多个 SubGroup，**每个 SubGroup 内部有亲和约束，但不同 SubGroup 之间可以分散**。

**实现方式**：通过 PodGroup 的 `SubGroupPolicy`：

```yaml
apiVersion: scheduling.volcano.sh/v1beta1
kind: PodGroup
spec:
  subGroupPolicy:
    - name: tp-group
      subGroupSize: 8          # 每组 8 个 Pod（TP=8）
      minSubGroups: 4          # 至少需要 4 组
      networkTopology:
        mode: "hard"
        highestTierAllowed: 0  # 每组内 8 个 Pod 必须在同一节点
      matchLabelKeys:
        - "tp-group-id"        # 按此标签值分组
```

**调度流程**（源码：`pkg/scheduler/api/sub_job_info.go`，`addTaskToSubJob()`）：
1. 根据 `MatchLabelKeys` 的标签值将 Pod 分到不同 SubJob。
2. 每个 SubJob 独立进行 Gang Scheduling（`SubJobInfo.IsReady()` 检查 `ReadyTaskNum >= MinAvailable`）。
3. 每个 SubJob 独立进行拓扑搜索（`HyperNodeGradientForSubJobFn`）。
4. 不同 SubJob 可以被分配到不同的 HyperNode。

**实际场景**：
- DeepSeek-V3 需要 64 卡推理，TP=8，PP=4。
- 可以用 SubGroupPolicy：`SubGroupSize=8`（同一 TP 组的 8 卡在同一节点），`MinSubGroups=4`（至少 4 个 PP 阶段）。
- 每个 TP 组亲和在同一节点（Tier 0），PP 组之间可以跨节点但需要在同一机架（Tier 1）。

---

### Q10: Queue 的 NodeGroup 亲和是怎么工作的？

**答：** NodeGroup 亲和是**Queue 级别**的亲和，将 Queue 绑定到特定的节点组。

**源码**：`pkg/scheduler/plugins/nodegroup/nodegroup.go`

**配置方式**：

```yaml
apiVersion: scheduling.volcano.sh/v1beta1
kind: Queue
spec:
  affinity:
    nodeGroupAffinity:
      requiredDuringSchedulingIgnoredDuringExecution:
        - "gpu-node-pool"       # 必须在 gpu-node-pool 节点组
      preferredDuringSchedulingIgnoredDuringExecution:
        - "gpu-a100-pool"       # 优先在 gpu-a100-pool
    nodeGroupAntiAffinity:
      requiredDuringSchedulingIgnoredDuringExecution:
        - "cpu-node-pool"       # 不能在 cpu-node-pool
```

节点通过 `volcano.sh/nodegroup-name` 标签标识所属节点组。

**调度行为**（源码 `nodeorder.go` line 295-338）：
- **PredicateFn**：Required 的 anti-affinity 最先检查 → Required 的 affinity 检查 → 严格模式下拒绝没有 nodegroup 标签的节点。
- **NodeOrderFn**：Required affinity +100 分，Preferred affinity +50 分（或按位置排序），Anti-affinity preferred -1 分。
- **层级继承**（`enableHierarchy: true`）：子 Queue 如果没有自己的 affinity 配置，继承最近祖先 Queue 的 affinity。

**面试追问：** NodeGroup 亲和和 NetworkTopology 亲和有什么区别？→ NodeGroup 亲和是静态的节点分组（通过标签），不感知网络拓扑层级；NetworkTopology 亲和是动态的拓扑搜索（通过 HyperNode 树），感知网络距离。两者可以组合使用：先通过 NodeGroup 亲和限定节点池，再在节点池内通过 NetworkTopology 亲和选择最优拓扑。

---

### Q11: TaskTopology 亲和是怎么工作的？适合什么场景？

**答：** TaskTopology 是**Job 内部 Task 间的亲和/反亲和**，控制同一 Job 的不同 Task 如何共置。

**源码**：`pkg/scheduler/plugins/task-topology/topology.go`

**配置方式**（通过 PodGroup 注解）：

```yaml
apiVersion: scheduling.volcano.sh/v1beta1
kind: PodGroup
metadata:
  annotations:
    volcano.sh/task-topology-affinity: "ps,worker"        # ps 和 worker 应该共置
    volcano.sh/task-topology-anti-affinity: "ps;evaluator" # ps 和 evaluator 应该分开
    volcano.sh/task-topology-task-order: "ps,worker"       # ps 先调度，worker 后调度
```

**调度行为**：
1. **TaskOrderFn**（line 68-136）：将 Task 分入 Bucket，大的 Bucket 先调度；Bucket 内按亲和顺序调度。
2. **NodeOrderFn**（line 193-205）：如果一个 Node 上已经有同 Bucket 的 Task，该 Node 得分更高（亲和加分）；如果已经有反亲和的 Task，得分更低（反亲和减分）。
3. **AllocateFunc**（line 207-215）：Task 分配后更新 Bucket 状态。

**适合场景**：TensorFlow PS + Worker 架构（PS 和 Worker 共置减少通信延迟）、MPI Master + Worker。

---

## 3. Gang Scheduling 内部机制

### Q12: Pipeline（管道化）机制是什么？和 Allocate 有什么区别？

**答：** Pipeline 是 Volcano 处理"资源正在释放中"的机制。

| 维度 | Allocate | Pipeline |
|------|----------|----------|
| 资源状态 | Node 当前有空闲资源（Idle） | Node 当前资源正在释放（Releasing），但 FutureIdle 足够 |
| Task 状态 | Allocated | Pipelined |
| 是否 Bind | 是（Commit 后发送 Bind 请求） | 否（仅在 Session 中记录，不发送 Bind） |
| 何时生效 | 立即 | 等被驱逐的 Task 实际终止后 |

**源码**：`pkg/scheduler/framework/statement.go`

- **Statement.Allocate**（line 246）：`task.Pod.Spec.NodeName = hostname`，状态 → Allocated，Node.Idle 减少。
- **Statement.Pipeline**（line 140）：状态 → Pipelined，`task.NodeName = hostname`，但 Node.Idle 不减少（因为资源还在 Releasing 中）。
- **Node.FutureIdle()**（`pkg/scheduler/api/node_info.go`）：`Idle + Releasing`，表示"如果所有正在释放的 Task 都终止后，有多少空闲资源"。

**在 Allocate Action 中**（源码：`pkg/scheduler/actions/allocate/allocate.go` line 931）：
```go
if task.InitResreq.LessEqual(node.Idle) {
    stmt.Allocate(task, node)      // 当前有空闲 → Allocate
} else if task.InitResreq.LessEqual(node.FutureIdle()) {
    stmt.Pipeline(task, node.Name, false)  // 未来有空闲 → Pipeline
}
```

**面试追问：** Pipeline 的 Task 会被 Commit 吗？→ 在 Allocate Action 中，只有 `JobReady` 为 true 时才 Commit。如果 Job 只是 Pipelined（`ReadyTaskNum < MinAvailable` 但 `ReadyTaskNum + WaitingTaskNum >= MinAvailable`），Statement 会被 Discard。但在 GangPreempt/GangReclaim 中，`JobPipelined` 就足以 Commit。

---

### Q13: 为什么 Allocate 用 JobReady Commit，而 GangPreempt 用 JobPipelined Commit？

**答：** 这是两种不同场景下的最优设计选择。

**Allocate 用 JobReady**（源码：`pkg/scheduler/actions/allocate/allocate.go` line 330）：
```go
if stmt != nil && ssn.JobReady(job) {  // Ready 才 Commit
    stmt.Commit()
}
```
- Allocate 操作的是"空闲资源"，成本低。
- 如果只 Pipelined 不 Ready，说明资源还在释放中，Commit 浪费 Bind 操作。
- Discard 后下一轮再试，如果资源真的释放了就能 Allocate。

**GangPreempt 用 JobPipelined**（源码：`pkg/scheduler/actions/gangpreempt/gangpreempt.go` line 128）：
```go
if ssn.JobPipelined(job) {  // Pipelined 就 Commit
    stmt.Commit()
}
```
- GangPreempt 已经付出了 Evict 受害者的代价。
- 如果 Discard，受害者的 Evict 已经执行了（不可回滚），但抢占者的 Task 没有被分配，**两败俱伤**。
- Pipelined 虽然资源还在释放，但已经"预留"了，等受害者终止后就 Ready 了。
- 所以 GangPreempt 的 Commit 阈值更低，尽量避免"白抢"。

**核心逻辑**：`JobReady` = 真正有资源；`JobPipelined` = 资源已预留。Allocate 不需要预留（成本低），GangPreempt 需要预留（成本高）。

---

### Q14: GangPreempt 的 Bundle（捆绑）模型是怎么工作的？

**答：** Bundle 模型是 Gang Preemption 的核心，它将一个 Job 的所有可被抢占的 Task 打包为一个"Bundle"，整体评估是否可以抢占。

**源码**：`pkg/scheduler/actions/gangpreempt/gangpreempt.go`，`selectDomainBundles()`（line 184）。

**流程**：
1. 收集同一 HyperNode 域内所有候选受害者 Task。
2. 按 Job 分组，形成 Bundle：`CreateJobBundles()` → 每个 Bundle 包含一个 Job 的所有可抢占 Task。
3. 对 Bundle 排序：`SortBundlesForPreempt` → 按 Job 优先级排序（低优先级先被抢）。
4. 通过 `UnifiedEvictable` 让 Plugin 审批（gang plugin 检查受害者的 ReadyTaskNum > MinAvailable）。
5. 逐个 Bundle 累加资源，直到 `idle + victim_resources >= jobNeed`。

**BundleWhole**：如果一个 Bundle 包含了 Job 的所有 Task（可以完全抢占），标记为 `BundleWhole`。在某些策略下，不允许整体抢占一个 Job，只允许部分抢占。

**面试追问：** 为什么用 Bundle 而不是逐个 Task 抢占？→ 因为 Gang Scheduling 要求"要么整体有效，要么不做"。如果逐个 Task 抢占，可能抢占了半个 Job 的资源，但剩下的半个 Job 因为不够 MinAvailable 而无法运行，导致资源浪费。

---

## 4. PD 分离与大模型推理

### Q15: PD 分离是什么？Volcano 在 PD 分离中承担什么角色？

**答：** PD 分离（Prefill-Decode Disaggregation）是大模型推理的架构优化，将推理过程分为两个独立阶段：

- **Prefill 阶段**：处理输入 Prompt，生成 KVCache。计算密集型，需要高算力 GPU。
- **Decode 阶段**：逐 Token 生成输出，消费 KVCache。内存密集型，需要大显存 GPU。

**Volcano 的角色**：

| 职责 | Volcano 是否承担 | 说明 |
|------|----------------|------|
| Pod 整体调度 | ✅ | 通过 PodGroup Gang Scheduling 确保 Prefill/Decode/Router 同时获得资源 |
| 资源配额管理 | ✅ | 通过 Queue 为推理服务预留 GPU 资源 |
| 网络拓扑亲和 | ✅ | 通过 NetworkTopology/HyperNode 确保 Prefill 和 Decode 在同一网络域 |
| KVCache 传输 | ❌ | 由 LMCache/Mooncake 等系统处理 |
| 请求路由 | ❌ | 由 Router 组件（如 Envoy/nginx）处理 |
| 推理引擎 | ❌ | 由 vLLM/SGLang/Ascend-vLLM 处理 |

**Volcano 如何表达 PD 分离服务**：

```yaml
apiVersion: batch.volcano.sh/v1alpha1
kind: Job
spec:
  minAvailable: 9        # 1 Router + 4 Prefill + 4 Decode
  schedulerName: volcano
  networkTopology:
    mode: "hard"
    highestTierAllowed: 1  # 所有组件在同一机架（减少 KVCache 传输延迟）
  tasks:
    - name: router
      replicas: 1
    - name: prefill-worker
      replicas: 4
    - name: decode-worker
      replicas: 4
      dependsOn:
        name: ["prefill-worker"]
        iteration: "all"   # Prefill 就绪后才启动 Decode
```

**源码中未发现 PD 分离的直接实现**。Volcano 通过通用的 Job/Task/NetworkTopology 机制支撑，不需要特殊代码。

---

### Q16: KVCache 传输和 Volcano 的关系是什么？Volcano 能优化 KVCache 传输吗？

**答：** Volcano **不直接处理** KVCache 传输，但可以通过拓扑调度**间接优化**。

**KVCache 传输的挑战**：
- Prefill Worker 生成的 KVCache 需要传输给 Decode Worker。
- 传输量可能很大（每请求数百 MB 到数 GB）。
- 传输延迟直接影响推理 TTFT（Time To First Token）和 TPS（Tokens Per Second）。

**Volcano 的优化手段**：
1. **NetworkTopology**：确保 Prefill 和 Decode Worker 在同一机架（Tier 1）或同一行（Tier 2），减少网络跳数。
2. **HyperNode 打分**：`network-topology-aware` 插件通过 LCA Tier 打分，优先选择网络距离近的节点。
3. **NodeGroup 亲和**：通过 Queue.Affinity 将推理服务绑定到有 RoCE/高速网络的节点组。

**Volcano 不能做的**：
- 不管理 KVCache 的序列化/反序列化。
- 不管理 KVCache 的缓存策略（LMCache 的职责）。
- 不处理 KVCache 的传输协议（Mooncake/NVLink/RoCE 的职责）。

---

### Q17: Volcano 如何支撑 vLLM / SGLang 推理服务？

**答：** Volcano 与 vLLM/SGLang 的关系是**通用调度器与应用**的关系，没有直接集成。

**接入方式**：

1. **Deployment/StatefulSet + schedulerName**：
   ```yaml
   apiVersion: apps/v1
   kind: StatefulSet
   spec:
     template:
       spec:
         schedulerName: volcano  # 指定 Volcano 调度器
         containers:
           - name: vllm
             resources:
               requests:
                 nvidia.com/gpu: "8"
   ```
   PodGroup Controller 自动为这些 Pod 创建 PodGroup。

2. **Volcano Job + 多 Task**：
   ```yaml
   apiVersion: batch.volcano.sh/v1alpha1
   kind: Job
   spec:
     plugins:
       svc: []   # 创建 Headless Service
     tasks:
       - name: vllm-server
         replicas: 4
         template:
           spec:
             containers:
               - name: vllm
                 args: ["--model", "Qwen-72B", "--tensor-parallel-size", "8"]
   ```

3. **Volcano Job + 依赖**：Router Task 依赖 Worker Task 通过 `dependsOn` 实现。

**源码中未发现 vLLM/SGLang 的直接集成代码。**

---

## 5. LWS 集成与 Volcano 亲和调度

### Q18: LWS（LeaderWorkerSet）是什么？它和 Volcano 是什么关系？

**答：** LWS 是 Kubernetes 的一个多 Pod 服务管理 CRD，专门管理 Leader-Worker 架构的服务（如推理服务的 Router + Workers）。

**LWS 和 Volcano 的关系**：

| 维度 | LWS | Volcano |
|------|-----|---------|
| 核心职责 | 管理 Pod 的角色和生命周期（Leader/Worker 的创建顺序、角色依赖） | 管理 Pod 的调度（放在哪个 Node、Gang Scheduling、拓扑亲和） |
| 是否自带调度器 | 否，依赖 K8s 原生调度器或自定义调度器 | 是，自带完整调度器 |
| CRD | LeaderWorkerSet | Job, PodGroup, Queue |

**两者互补**：LWS 决定"谁先启动、角色是什么"，Volcano 决定"放在哪个 Node"。

---

### Q19: LWS 如何使用 Volcano 的亲和调度？

**答：** LWS 通过以下机制与 Volcano 集成：

**方式一：Pod 注解传递（源码支持）**

Volcano 的 PodGroup Controller 在处理 StatefulSet 时，会检查 Pod 是否已有 `scheduling.k8s.io/group-name` 注解。如果有，跳过自动创建 PodGroup。

**源码**：`pkg/controllers/podgroup/pg_controller_handler.go` line 170-175：
```go
// If the pod is already associated with a podgroup, skip creating a new one.
// This scenario is applicable to LeaderWorkerSet, which will create podgroups by itself.
if pgName := pod.Annotations[scheduling.KubeGroupNameAnnotationKey]; pgName != "" {
    return
}
```

这说明 **LWS 预期自己创建 PodGroup**（设置 `scheduling.k8s.io/group-name` 注解），Volcano 的 PodGroup Controller 会尊重这个注解。

**方式二：LWS Pod 指定 schedulerName**

```yaml
apiVersion: lws.x-k8s.io/v1
kind: LeaderWorkerSet
spec:
  leaderTemplate:
    spec:
      schedulerName: volcano  # Leader 使用 Volcano
      containers:
        - name: router
  workerTemplate:
    spec:
      schedulerName: volcano  # Worker 使用 Volcano
      containers:
        - name: vllm-worker
          resources:
            requests:
              nvidia.com/gpu: "8"
  networkTopology:           # LWS 可以传递拓扑约束
    mode: "hard"
    highestTierAllowed: 1
```

**方式三：LWS 创建的 PodGroup 携带 NetworkTopology**

LWS 在创建 PodGroup 时，可以设置 `NetworkTopology` 和 `SubGroupPolicy`，让 Volcano 的 `network-topology-aware` 插件进行拓扑感知调度。

**完整的集成流程**：

```mermaid
sequenceDiagram
    participant User as 用户
    participant LWS as LWS Controller
    participant API as K8s API Server
    participant VPGC as Volcano PodGroup Controller
    participant VS as Volcano Scheduler

    User->>API: 创建 LeaderWorkerSet
    LWS->>LWS: 创建 PodGroup<br/>(设置 NetworkTopology, MinMember)
    LWS->>API: 创建 Pod<br/>(schedulerName: volcano, 注解 group-name)
    API->>VPGC: Pod 事件
    VPGC->>VPGC: 检查 group-name 注解 → 已存在，跳过
    API->>VS: PodGroup + Pod 事件
    VS->>VS: enqueue → 检查 minResources
    VS->>VS: allocate → BFS 搜索 HyperNode<br/>→ Gang Scheduling
    VS->>API: Bind Pod to Node
```

---

### Q20: 如何在 LWS 中实现 Volcano 的整体亲和（所有 Pod 在同一机架）？

**答：** 有三种方式，从简到繁：

**方式一：LWS 级别的 NetworkTopology**

如果 LWS 支持直接在 Spec 中设置 NetworkTopology：

```yaml
apiVersion: lws.x-k8s.io/v1
kind: LeaderWorkerSet
spec:
  networkTopology:
    mode: "hard"
    highestTierAllowed: 1   # 所有 Pod 在同一机架
  leaderTemplate:
    spec:
      schedulerName: volcano
  workerTemplate:
    spec:
      schedulerName: volcano
      replicas: 8
```

LWS Controller 创建 PodGroup 时会将 NetworkTopology 写入 PodGroup Spec，Volcano Scheduler 执行拓扑调度。

**方式二：Pod 注解传递**

在 LWS 的 Pod 模板中添加注解，PodGroup Controller 会读取并传递到 PodGroup：

```yaml
spec:
  workerTemplate:
    metadata:
      annotations:
        volcano.sh/network-topology-mode: "hard"
        volcano.sh/network-topology-highest-tier: "1"
    spec:
      schedulerName: volcano
```

**源码**：`pkg/controllers/podgroup/pg_controller_handler.go` line 430-437：
```go
// 解析 NetworkTopology 注解
ntMode := pod.Annotations[topology.NetworkTopologyModeAnnotationKey]
ntHighestTier := pod.Annotations[topology.NetworkTopologyHighestTierAnnotationKey]
```

**方式三：LWS 自建 PodGroup + 注解传递**

如果 LWS 自己创建 PodGroup（如源码注释所述），可以直接在 PodGroup Spec 中设置 NetworkTopology，Volcano 读取 PodGroup Spec 进行调度。

---

### Q21: 如何在 LWS 中实现分组亲和（每组 8 卡在同一节点，组间在同一机架）？

**答：** 通过 LWS + Volcano 的 SubGroupPolicy 组合实现：

**方案设计**：

```yaml
apiVersion: lws.x-k8s.io/v1
kind: LeaderWorkerSet
spec:
  networkTopology:
    mode: "hard"
    highestTierAllowed: 1       # 组间在同一机架
  workerTemplate:
    metadata:
      annotations:
        # SubGroupPolicy 注解（假设 LWS 支持）
        volcano.sh/sub-group-policy: |
          name: tp-group
          subGroupSize: 8
          minSubGroups: 4
          networkTopology:
            mode: "hard"
            highestTierAllowed: 0  # 每组内 8 卡在同一节点
    spec:
      schedulerName: volcano
      containers:
        - name: vllm
          resources:
            requests:
              nvidia.com/gpu: "8"
```

**Volcano 调度行为**：
1. PodGroup Controller 创建 PodGroup 时设置 SubGroupPolicy。
2. Scheduler 将 32 个 Pod（4组×8卡）分成 4 个 SubJob，每个 SubJob 的 MinAvailable=8。
3. 每个 SubJob 通过 BFS 搜索 Tier=0 的 HyperNode（同一节点），找到有 8 卡空闲的节点。
4. 4 个 SubJob 之间通过 Job 级别的 NetworkTopology（Tier=1）确保在同一机架。

**源码证据**：
- SubGroupPolicy 解析：`pkg/scheduler/api/sub_job_info.go`，`addTaskToSubJob()`
- SubJob 独立 Gang：`SubJobInfo.IsReady()` 检查 `ReadyTaskNum >= MinAvailable`
- SubJob 独立拓扑搜索：`allocateForSubJob()` 调用 `HyperNodeGradientForSubJobFn()`

---

## 6. 昇腾 NPU / Atlas A3 超节点场景

### Q22: Volcano 在昇腾 NPU 场景下有哪些已实现的能力？

**答：**

| 能力 | 实现状态 | 源码位置 |
|------|---------|---------|
| Ascend 310P vNPU（MindCluster 后端） | ✅ 已实现 | `pkg/scheduler/api/devices/ascend/mindcluster/ascend310p/vnpu/` |
| Ascend vNPU（HAMI 后端） | ✅ 已实现 | `pkg/scheduler/api/devices/ascend/hami/device_info.go` |
| HCCL Rank 分配 | ✅ 已实现 | `pkg/controllers/job/plugins/distributed-framework/hcclrank/hcclrank.go` |
| vNPU 模板（vir01/vir02/vir04 等） | ✅ 已实现 | MindCluster 和 HAMI 均支持 |
| GPU 独占模式 | ✅ 已实现 | `pkg/scheduler/plugins/deviceshare/gpuexclusive.go` |
| HCCS 互联拓扑 | ❌ 未直接实现 | HAMI 后端通过 `NetworkID` 间接表达 |
| HCCL 通信优化 | ❌ 未实现 | 仅做 Rank 分配，通信优化在 HCCL 库 |
| RoCE 网络亲和 | ❌ 未实现 | 通过 HyperNode 可以表达 |

---

### Q23: 昇腾 A3 超节点场景下，如何设计 Volcano 的调度方案？

**答：** Atlas A3 超节点包含数百个 NPU，通过 HCCS 互联形成高速域。调度方案设计如下：

**第一步：定义 HyperNode 层级**

```yaml
# Tier 0: 物理节点（8 NPU/节点）
apiVersion: topology.volcano.sh/v1alpha1
kind: HyperNode
metadata:
  name: node-01
spec:
  tier: 0
  tierName: node
  members:
    - type: Node
      selector:
        labelMatch:
          matchLabels:
            kubernetes.io/hostname: node-01

---
# Tier 1: HCCS 域（同一机架，通常 8-16 节点）
apiVersion: topology.volcano.sh/v1alpha1
kind: HyperNode
metadata:
  name: hccs-domain-01
spec:
  tier: 1
  tierName: hccs-domain
  members:
    - type: HyperNode
      selector:
        regexMatch:
          pattern: "node-0[1-8]"

---
# Tier 2: 超节点（包含多个 HCCS 域）
apiVersion: topology.volcano.sh/v1alpha1
kind: HyperNode
metadata:
  name: atlas-a3-superpod-01
spec:
  tier: 2
  tierName: superpod
  members:
    - type: HyperNode
      selector:
        regexMatch:
          pattern: "hccs-domain-.*"
```

**第二步：定义 Queue**

```yaml
apiVersion: scheduling.volcano.sh/v1beta1
kind: Queue
metadata:
  name: inference
spec:
  weight: 2
  capability:
    huawei.com/npu: "512"     # 超节点内最多 512 NPU
  guarantee:
    huawei.com/npu: "128"     # 保证 128 NPU
  affinity:
    nodeGroupAffinity:
      requiredDuringSchedulingIgnoredDuringExecution:
        - "atlas-a3-pool"      # 必须在 A3 超节点节点池
```

**第三步：定义推理服务 Job**

```yaml
apiVersion: batch.volcano.sh/v1alpha1
kind: Job
metadata:
  name: deepseek-v3-inference
spec:
  minAvailable: 16           # 16 个 Pod 整体调度
  queue: "inference"
  schedulerName: volcano
  networkTopology:
    mode: "hard"
    highestTierAllowed: 1    # 所有 Pod 在同一 HCCS 域（Tier 1）
  tasks:
    - name: prefill-worker
      replicas: 8
      minAvailable: 8
      template:
        spec:
          containers:
            - name: vllm
              resources:
                requests:
                  huawei.com/npu: "8"  # 每 Pod 8 NPU
    - name: decode-worker
      replicas: 8
      minAvailable: 8
      template:
        spec:
          containers:
            - name: vllm
              resources:
                requests:
                  huawei.com/npu: "8"
```

**调度行为**：
1. enqueue 检查：Queue 的 `huawei.com/npu` 剩余 ≥ 128（16 Pod × 8 NPU）。
2. allocate 梯度搜索：从 Tier 1（HCCS 域）开始，找到有 128 NPU 空闲的 HCCS 域。
3. Gang Scheduling：16 个 Pod 同时分配到同一 HCCS 域内的节点。
4. 拓扑打分：优先选择 NPU 使用率最高的节点（binpack），减少碎片。

---

### Q24: HCCS 和 RoCE 在 Volcano 中如何表达？

**答：**

**HCCS**（HUAWEI Collective Communication Service）：
- 源码中**无直接 "HCCS" 引用**。
- 通过 HyperNode 层级间接表达：同一 HCCS 域的节点属于同一个 Tier=1 的 HyperNode。
- HAMI 后端通过 `NetworkID` 字段（`CustomInfo` 中）对 Ascend 910 设备按网络域分组，选择同一 NetworkID 的设备。
- MindCluster 后端通过 ToR（Top of Rack）亲和和 NSLB 版本表达网络拓扑。

**RoCE**：
- 源码中**无直接 "RoCE" 引用**。
- 通过 HyperNode 层级表达：同一 RoCE 网络的节点属于同一个 HyperNode。
- 调度器通过 `network-topology-aware` 插件的 BFS 搜索和 LCA 打分，优先选择同一 RoCE 域的节点。

**HCCL**：
- 源码中有 `hcclrank` 插件（`pkg/controllers/job/plugins/distributed-framework/hcclrank/hcclrank.go`）。
- 该插件为 Pod 设置 `hccl/rankIndex` 注解，用于 HCCL Rank Table 生成。
- Rank 分配逻辑：master Task 的 rank 从 0 开始，worker Task 的 rank 依次递增。
- **HCCL 的实际通信优化不在 Volcano 中**，在 HCCL 库和 NPU 驱动中。

---

### Q25: Ascend vNPU 的 MindCluster 后端和 HAMI 后端有什么区别？

**答：**

| 维度 | MindCluster 后端 | HAMI 后端 |
|------|-----------------|----------|
| 设备名 | `ascend310p-vNPU` | 通过 ConfigMap 配置 |
| 启用标志 | `AscendMindClusterVNPUEnable` | `AscendHAMiVNPUEnable` |
| 设备状态管理 | 通过 K8s ConfigMap（NodeD/DeviceInfo） | 通过 Pod 注解（hami.io/*） |
| 拓扑感知 | 通过 ToR 亲和和 NSLB 版本 | 通过 NetworkID（Ascend 910） |
| vNPU 模板 | vir01/vir02/vir02_1c/vir04/vir04_3c 等 | 通过 ConfigMap 配置（默认 vir01/vir02/vir04） |
| 降级机制 | AI-CPU 可降级（如 vir04: 4aicpu→3aicpu） | 无降级机制 |
| 打分方式 | BatchNodeOrderFn（binpack：空闲资源最少的节点得分最高） | NodeOrderFn（binpack：使用率最高的设备得分高） |
| 芯片支持 | 310P / 910 / B1 / B2 / B2C / B3 / B4 | 通过 ConfigMap 配置 |

**两者不能同时启用**（源码：`deviceshare.go` 有互斥检查）。

**源码位置**：
- MindCluster：`pkg/scheduler/api/devices/ascend/mindcluster/ascend310p/vnpu/`
- HAMI：`pkg/scheduler/api/devices/ascend/hami/device_info.go`

---

## 7. 设备共享与 GPU/NPU 调度

### Q26: deviceshare 插件支持哪些设备后端？

**答：** deviceshare 插件是一个统一的设备调度框架，支持 4 种后端：

| 后端 | 设备类型 | 特性 | 启用配置 |
|------|---------|------|---------|
| GPU Share | NVIDIA GPU | 多 Pod 共享一块 GPU | `GPUSharingEnable=true` |
| vGPU (HAMI) | NVIDIA GPU | 软件 vGPU，内存/核心可分 | `VGPUEnable=true` |
| Ascend vNPU (MindCluster) | 昇腾 NPU | MindCluster 管理的 vNPU | `AscendMindClusterVNPUEnable=true` |
| Ascend vNPU (HAMI) | 昇腾 NPU | HAMI 管理的 vNPU | `AscendHAMiVNPUEnable=true` |

**互斥规则**：
- GPU Share 和 vGPU 不能同时启用。
- GPU Share 和 GPU Number 不能同时启用。
- MindCluster 和 HAMI 可以同时启用（针对不同芯片类型）。

**源码**：`pkg/scheduler/plugins/deviceshare/deviceshare.go`，`enablePredicate()`。

---

### Q27: GPU 独占模式（GPUExclusive）是怎么工作的？

**答：** GPU 独占模式是 vGPU 的扩展，确保匹配特定规则的 Pod 独占物理 GPU（不与其他同规则 Pod 共享）。

**源码**：`pkg/scheduler/plugins/deviceshare/gpuexclusive.go`

**配置**：
```yaml
tiers:
- plugins:
  - name: deviceshare
    arguments:
      deviceshare.VGPUEnable: true
      deviceshare.GPUExclusiveRules:
        - "volcano.sh/gpu-exclusive: training"   # 规则 0
        - "volcano.sh/gpu-exclusive: inference"   # 规则 1
```

**工作机制**：
1. Pod 携带 `volcano.sh/gpu-exclusive: training` 标签 → 匹配规则 0。
2. `exclusiveGPUDevices` 包装了 `vgpu.GPUDevices`，在 `FilterNode` 和 `Allocate` 时：
   - 临时将规则 0 已使用的 GPU 的 `Number` 设为 `UsedNum`（标记为"已满"）。
   - vGPU 分配器跳过这些 GPU，只能选择未被规则 0 使用的 GPU。
   - 分配完成后恢复 `Number` 原值。
3. **不同规则的 Pod 可以共享 GPU**：规则 0 的 Pod 和规则 1 的 Pod 可以在同一块 GPU 上。
4. **同一规则的 Pod 不能共享 GPU**：规则 0 的两个 Pod 不能在同一块 GPU 上。

**跨 Session 持久化**：通过 `persistedGPUs` 和 `persistedPodRules` 在 Session 间保持状态。

---

### Q28: deviceshare 插件的 Predicate、Score、Allocate 流程是怎样的？

**答：**

**Predicate（过滤）**（源码：`deviceshare.go` line 120-140）：
1. 遍历所有注册的设备类型（`api.RegisteredDevices`）。
2. 调用 `device.HasDeviceRequest(pod)` 检查 Pod 是否需要该设备。
3. 调用 `device.FilterNode(pod, node)` 检查节点的设备资源是否满足需求。
4. 如果任何设备类型过滤失败，该 Node 被排除。

**Score（打分）**（源码：`deviceshare.go` line 150-170）：
1. 对每个设备类型调用 `device.ScoreNode(pod, node)`。
2. MindCluster vNPU 不走 NodeOrderFn，走 BatchNodeOrderFn。
3. 打分逻辑：binpack 模式下，设备使用率越高得分越高。

**Allocate（分配）**（在 predicates 插件中触发）：
1. Pod 通过所有 Predicate 后，predicates 插件调用 `device.Allocate(pod, node)`。
2. 设备分配器选择具体的物理设备（如哪块 GPU、哪个 NPU 芯片）。
3. 分配结果记录在 Pod 注解中（如 `huawei.com/npu-core: 0-vir04`）。
4. 如果 Predicate 失败，调用 `device.Release(pod, node)` 回滚。

---

## 8. 综合设计题

### Q29: 如果让你基于 Volcano + LWS 设计一个昇腾 A3 超节点上的 DeepSeek-V3 推理系统，你怎么设计？

**答：** 分层设计如下：

**架构图**：

```mermaid
graph TB
    subgraph "用户层"
        Client["推理请求"]
    end

    subgraph "服务管理层 (LWS)"
        LWS_CRD["LeaderWorkerSet<br/>管理 Router + Worker 角色"]
        Router["Router Pod<br/>请求路由 + 负载均衡"]
        Prefill["Prefill Workers<br/>NPU x64"]
        Decode["Decode Workers<br/>NPU x64"]
    end

    subgraph "调度层 (Volcano)"
        PG["PodGroup<br/>minMember=129<br/>NetworkTopology: hard, Tier=1"]
        Queue["Queue: deepseek-inference<br/>guarantee: 1024 NPU"]
        Scheduler["Volcano Scheduler<br/>Gang + NetworkTopology + deviceshare"]
    end

    subgraph "拓扑层 (HyperNode)"
        HN_Rack["Tier 1: HCCS 域<br/>(16 节点 × 8 NPU = 128 NPU)"]
        HN_Node["Tier 0: 物理节点<br/>(8 NPU/节点)"]
    end

    subgraph "硬件层"
        NPU["昇腾 NPU 910C<br/>Atlas A3 超节点"]
        HCCS["HCCS 互联"]
    end

    Client --> Router
    Router --> Prefill
    Router --> Decode
    Prefill -->|"KVCache Transfer"| Decode
    LWS_CRD --> Router
    LWS_CRD --> Prefill
    LWS_CRD --> Decode
    Prefill -->|"schedulerName: volcano"| Scheduler
    Decode -->|"schedulerName: volcano"| Scheduler
    Scheduler --> PG
    Scheduler --> Queue
    Scheduler -->|"BFS 搜索"| HN_Rack
    HN_Rack --> HN_Node
    HN_Node --> NPU
    NPU --> HCCS
```

**关键配置**：

1. **HyperNode 层级**：
   - Tier 0：每个物理节点（8 NPU）
   - Tier 1：HCCS 域（16 节点 = 128 NPU）
   - Tier 2：Atlas A3 超节点（多个 HCCS 域）

2. **LWS 配置**：
   - LeaderWorkerSet 定义 Router（Leader）和 Prefill/Decode（Workers）
   - Pod 模板指定 `schedulerName: volcano`
   - 设置 `networkTopology.highestTierAllowed: 1`（同一 HCCS 域）

3. **PodGroup 配置**：
   - `minMember: 129`（1 Router + 64 Prefill + 64 Decode）
   - `networkTopology.mode: hard`，`highestTierAllowed: 1`
   - SubGroupPolicy：`SubGroupSize: 8`（每 8 NPU 在同一节点）

4. **Queue 配置**：
   - `guarantee: huawei.com/npu: 1024`（保证 1024 NPU）
   - `capability: huawei.com/npu: 2048`（最大 2048 NPU）
   - NodeGroupAffinity：绑定到 Atlas A3 节点池

5. **deviceshare 配置**：
   - 启用 Ascend vNPU（MindCluster 或 HAMI）
   - 配置 GPU 独占规则（确保推理 Pod 独占 NPU）

6. **hcclrank 插件**：
   - 自动为 Pod 设置 `hccl/rankIndex`，支持 HCCL 通信

**调度流程**：
1. LWS 创建 PodGroup（设置 NetworkTopology 和 SubGroupPolicy）。
2. Volcano enqueue 检查 Queue 的 NPU 资源是否足够。
3. Volcano allocate 通过 BFS 搜索 Tier=1 的 HyperNode（HCCS 域），找到有 128 NPU 空闲的域。
4. 对每个 SubGroup（8 NPU），在 Tier=0 的 HyperNode（物理节点）内分配。
5. Gang Scheduling 确保 129 个 Pod 同时获得资源。
6. Bind Pod 到 Node，设备注解由 deviceshare 插件写入。

---

### Q30: Volcano 的局限性是什么？在什么场景下不应该使用 Volcano？

**答：**

**Volcano 的局限性**：

| 局限性 | 说明 |
|--------|------|
| 调度延迟 | 每个调度周期需要 Snapshot + Plugin 初始化 + Action 执行，不适合毫秒级延迟要求的实时调度 |
| 不是推理引擎 | 不处理模型推理逻辑、KVCache 管理、请求路由 |
| 设备拓扑有限 | 对 HCCS/HCCL/RoCE 等硬件级拓扑的支持依赖外部设备插件 |
| 不支持弹性伸缩 | 不自带 HPA/VPA，需要外部系统（如 KEDA）配合 |
| 不支持模型并行调度 | TP/PP/EP 的具体并行策略由推理引擎决定，Volcano 只提供资源分配 |

**不应该使用 Volcano 的场景**：

1. **简单的无状态服务**：Deployment + K8s 默认调度器足够。
2. **单 Pod 任务**：不需要 Gang Scheduling。
3. **毫秒级实时调度**：调度周期延迟不适合。
4. **已有 Kueue 的场景**：如果只需要 PodGroup 准入管理，Kueue 更轻量。
5. **纯 GPU 共享场景**：如果只需要 GPU 共享，NVIDIA Device Plugin + GPU Operator 足够。

---

## 源码证据索引

| 问题 | 核心源码路径 |
|------|-------------|
| Q1-Q4 HyperNode/拓扑 | `pkg/scheduler/api/hyper_node_info.go`，`plugins/network-topology-aware/network_topology_aware.go` |
| Q5 Dry-run | `pkg/scheduler/actions/allocate/allocate.go` line 350-443 |
| Q6 SubGroupPolicy | `pkg/scheduler/api/sub_job_info.go`，`staging/.../scheduling/v1beta1/types.go` line 228-266 |
| Q7-Q11 亲和调度 | `plugins/nodegroup/nodegroup.go`，`plugins/task-topology/topology.go`，`plugins/network-topology-aware/` |
| Q12-Q14 Gang 内部 | `pkg/scheduler/framework/statement.go`，`actions/gangpreempt/gangpreempt.go` |
| Q15-Q17 PD 分离 | 源码中未发现直接实现，通过通用 Job/Task/NetworkTopology 支撑 |
| Q18-Q21 LWS 集成 | `pkg/controllers/podgroup/pg_controller_handler.go` line 170-175 |
| Q22-Q25 昇腾 NPU | `plugins/deviceshare/deviceshare.go`，`devices/ascend/mindcluster/`，`devices/ascend/hami/` |
| Q26-Q28 设备共享 | `plugins/deviceshare/gpuexclusive.go`，`plugins/deviceshare/deviceshare.go` |
| Q29-Q30 综合设计 | 整合以上所有模块 |

---

## 面试复述要点

1. **拓扑感知**：HyperNode 树 + BFS 梯度搜索 + LCA 打分 → 从最近拓扑域开始尝试分配。
2. **亲和调度**：四种机制（NodeGroup/TaskTopology/NetworkTopology/K8s 原生），分别作用于 Queue/Job/PodGroup/Pod 层级。
3. **Gang 机制**：Pipeline 处理释放中资源，Allocate 用 JobReady Commit，GangPreempt 用 JobPipelined Commit。
4. **PD 分离**：Volcano 通过 Job 多 Task + NetworkTopology 支撑，KVCache/路由不在 Volcano 范围。
5. **LWS 集成**：LWS 自建 PodGroup（设置 group-name 注解），Volcano 尊重已有注解，不重复创建。
6. **昇腾场景**：deviceshare 支持 Ascend vNPU（MindCluster/HAMI），HCCS 通过 HyperNode 间接表达，HCCL 仅做 Rank 分配。
7. **设计题**：LWS（角色管理）+ Volcano（调度）+ HyperNode（拓扑）+ deviceshare（设备）+ Queue（资源隔离）五层架构。
