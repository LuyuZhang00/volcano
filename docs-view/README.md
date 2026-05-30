# Volcano 源码深度分析文档

## 文档说明

本文档基于 Volcano 仓库 `view20260530` 分支的源码进行系统级深度分析，面向大模型推理 Infra 岗位面试复习和架构理解。

### 阅读顺序

1. **先读本文件** (`README.md`)：了解全局结论和文档索引。
2. **再读** `01-volcano-architecture-and-source-analysis.md`：理解 Volcano 的整体架构、核心 API、调度流程、Action/Plugin 机制、Controller/Webhook 实现。
3. **最后读** `02-volcano-gang-ai-inference-and-interview-notes.md`：理解 Gang Scheduling 原理、Queue/Fairness/Preemption 机制、AI/大模型推理场景应用、面试高频问题。

---

## Volcano 一句话定位

> **Volcano 是 Kubernetes 原生的批调度系统，通过 Gang Scheduling、Queue 资源管理、公平调度、抢占回收等机制，为 AI 训练、大模型推理、大数据、HPC 等场景提供"任务级"整体调度能力，弥补了 Kubernetes 默认调度器只调度单个 Pod 的不足。**

---

## 源码分析范围

| 分析维度 | 覆盖范围 |
|---------|---------|
| 仓库结构 | `cmd/`、`pkg/`、`staging/`、`config/`、`installer/`、`docs/`、`example/`、`test/` |
| CRD / API | PodGroup、Queue、Job、CronJob、Command、Numatopology、HyperNode、HyperJob、NodeShard、JobFlow、JobTemplate、DataSource、ColocationConfiguration |
| Scheduler | `pkg/scheduler/` — 核心调度循环、Session、Action、Plugin、Cache、Statement |
| Actions | enqueue、allocate、backfill、preempt、reclaim、gangpreempt、gangreclaim、shuffle |
| Plugins | gang、priority、proportion、capacity、drf、binpack、nodeorder、predicates、numa-aware、task-topology、deviceshare、network-topology-aware、conformance、cdp、extender、nodegroup、overcommit、pdb、rescheduling、resource-strategy-fit、resourcequota、sla、tdm、usage |
| Controllers | job、queue、podgroup、jobflow、jobtemplate、cronjob、hypernode、sharding、garbagecollector、colocationconfig |
| Webhooks | jobs（mutate+validate）、queues（mutate+validate）、podgroups（mutate+validate）、pods（mutate+validate）、cronjobs（validate）、hypernodes（validate）、jobflows（validate） |
| 测试 | `test/e2e/` — schedulingbase、schedulingaction、gangevict、hypernode、admission 等 |

---

## 生成的文档列表

| 文件 | 说明 |
|------|------|
| `README.md` | 总览入口，包含关键结论索引 |
| `01-volcano-architecture-and-source-analysis.md` | 主文档：项目定位、目录结构、系统架构、CRD/API、Scheduler 流程、Action/Plugin 机制、Controller/Webhook、关键实现细节 |
| `02-volcano-gang-ai-inference-and-interview-notes.md` | 场景文档：Gang Scheduling 深入分析、Queue/Fairness/Preemption、AI 训练/推理、PD 分离、昇腾 NPU 场景、关键优化技术总结、40+ 面试题 |
| `03-volcano-topology-affinity-pd-inference-interview.md` | 专题文档：拓扑感知调度（HyperNode/LCA/BFS梯度）、亲和调度（整体/分组/NodeGroup/TaskTopology）、Gang 内部机制（Pipeline/Bundle）、PD 分离、LWS 集成、昇腾 A3 超节点设计、30 道深度面试题 |

---

## 最重要的 10 条结论

1. **Volcano 是 Kubernetes 批调度的事实标准**：CNCF 孵化项目，已被字节、腾讯、阿里、华为等广泛用于 AI 训练和大数据场景。

2. **Gang Scheduling 是 Volcano 的核心差异化能力**：通过 PodGroup + minAvailable 实现"要么全部调度，要么一个都不调度"，这是分布式 AI 任务的刚需。

3. **Action + Plugin 架构高度可扩展**：9 个内置 Action（enqueue→allocate→backfill 为默认流程）+ 24 个内置 Plugin，通过 Session 回调解耦。

4. **Queue 是多租户资源管理的核心**：支持层级队列、资源配额（capability/deserved/guarantee）、DRF 公平调度、抢占回收。

5. **HyperNode + NetworkTopology 是网络拓扑感知调度的关键**：通过 HyperNode CRD 定义节点拓扑层级（如机架→行→数据中心），调度器优先将任务放在同一拓扑域内。

6. **deviceshare 插件支持 GPU/NPU 共享和独占**：支持 GPU sharing、vGPU（HAMI）、Ascend NPU vNPU（MindCluster/HAMI）、GPU 独占模式。

7. **Job Controller 实现了完整的作业生命周期状态机**：Pending→Running→Completed/Failed，支持 Restart、Abort、Terminate、Resume 等操作，配合 LifecyclePolicy 实现自动故障恢复。

8. **Volcano 与 LWS 是互补关系**：Volcano 负责调度（决定 Pod 放在哪里），LWS 负责生命周期管理（管理多 Pod 推理服务的 Pod 角色和角色依赖）。

9. **Volcano 源码中没有直接实现 PD 分离、KVCache 传输、vLLM/SGLang 集成**：这些需要通过通用调度能力（PodGroup/Gang/Queue）配合外部系统实现。

10. **Volcano 在昇腾 NPU 场景的直接支持主要在 deviceshare 插件**：支持 Ascend 310P vNPU，但 HCCS/HCCL/RoCE 等硬件级拓扑调度需要外部设备插件和自定义调度插件配合。

---

## 源码中已确认的能力

| 能力 | 实现位置 | 状态 |
|------|---------|------|
| Gang Scheduling（minAvailable） | `pkg/scheduler/plugins/gang/` + PodGroup CRD | ✅ 已实现 |
| Queue 多租户资源管理 | `pkg/scheduler/plugins/proportion/` + `capacity/` + Queue CRD | ✅ 已实现 |
| DRF 公平调度 | `pkg/scheduler/plugins/drf/` | ✅ 已实现 |
| Priority 抢占 | `pkg/scheduler/plugins/priority/` + `pkg/scheduler/actions/preempt/` | ✅ 已实现 |
| 资源回收 Reclaim | `pkg/scheduler/actions/reclaim/` + `gangreclaim/` | ✅ 已实现 |
| Backfill 回填 | `pkg/scheduler/actions/backfill/` | ✅ 已实现 |
| Binpack 装箱优化 | `pkg/scheduler/plugins/binpack/` | ✅ 已实现 |
| NUMA-aware 调度 | `pkg/scheduler/plugins/numaaware/` + Numatopology CRD | ✅ 已实现 |
| 网络拓扑感知调度 | `pkg/scheduler/plugins/network-topology-aware/` + HyperNode CRD | ✅ 已实现 |
| GPU/NPU 设备共享 | `pkg/scheduler/plugins/deviceshare/`（含 HAMI/MindCluster） | ✅ 已实现 |
| GPU 独占模式 | `pkg/scheduler/plugins/deviceshare/gpuexclusive.go` | ✅ 已实现 |
| 层级队列 | Queue CRD `parent` 字段 + `capacity` 插件 | ✅ 已实现 |
| Job 生命周期管理 | `pkg/controllers/job/` 状态机 | ✅ 已实现 |
| JobFlow DAG 工作流 | `pkg/controllers/jobflow/` + JobFlow/JobTemplate CRD | ✅ 已实现 |
| CronJob 定时任务 | `pkg/controllers/cronjob/` + CronJob CRD | ✅ 已实现 |
| 网络拓扑 SubGroup 策略 | PodGroup `SubGroupPolicy` + `PartitionPolicy` | ✅ 已实现 |
| SchedulingGates 准入控制 | Pod Webhook + `SchedulingGatesQueueAdmission` Feature Gate | ✅ 已实现 |
| 超额提交 Overcommit | `pkg/scheduler/plugins/overcommit/` | ✅ 已实现 |
| SLA 等待时间保障 | `pkg/scheduler/plugins/sla/` | ✅ 已实现 |
| 时分复用 TDM | `pkg/scheduler/plugins/tdm/` | ✅ 已实现 |
| 调度器分片 | `pkg/controllers/sharding/` + `pkg/scheduler/` Sharding | ✅ 已实现 |
| DRA 动态资源分配 | `pkg/scheduler/plugins/capacity/` + predicates 插件 | ✅ 已实现 |
| HyperJob 超级任务 | `training.volcano.sh/v1alpha1.HyperJob` CRD | ✅ 已实现 |
| DataSource 数据依赖 | `datadependency.volcano.sh/v1alpha1.DataSource/DataSourceClaim` CRD | ✅ 已实现 |

---

## 源码中未直接发现、但可扩展支撑的能力

| 能力 | 当前状态 | 扩展方式 |
|------|---------|---------|
| PD 分离（Prefill/Decode） | ❌ 未发现直接实现 | 通过 PodGroup + Job 多 Task 表达 Prefill/Decode Worker，配合 LWS 管理角色生命周期 |
| KVCache 传输调度 | ❌ 未发现直接实现 | 需要外部系统（LMCache/Mooncake）处理，Volcano 通过网络拓扑调度保证节点亲和 |
| vLLM / SGLang 集成 | ❌ 未发现直接实现 | 通过 Job Plugin 或 PodGroup Controller 自动为推理服务创建 PodGroup |
| HCCS / HCCL 专属调度 | ❌ 未发现直接实现 | 通过 deviceshare 插件扩展或自定义 Plugin 实现 NPU 间互联拓扑感知 |
| RoCE 网络亲和调度 | ❌ 未发现直接实现 | 通过 HyperNode + network-topology-aware 插件表达 RoCE 网络拓扑 |
| 昇腾 A3 超节点调度 | ❌ 未发现直接实现 | 通过 HyperNode CRD 定义超节点拓扑，配合 deviceshare 插件的 Ascend vNPU 支持 |
| Tensor Parallel / Pipeline Parallel 专属调度 | ❌ 未发现直接实现 | 通过 SubGroupPolicy + NetworkTopology 表达 TP/PP 拓扑约束 |
| 多机多卡推理 Topology-aware Gang | 部分实现 | HyperNode + Gang + SubGroupPolicy 可组合实现，但无专用推理调度 Action |

---

## Volcano 与相关系统的关系概览

```mermaid
graph TB
    subgraph "用户层"
        User["用户/平台"]
    end

    subgraph "任务管理层"
        KF["Kubeflow Training Operator<br/>(PyTorchJob/TensorFlowJob)"]
        LWS["LWS<br/>(LeaderWorkerSet)"]
        VCJob["Volcano Job CRD"]
    end

    subgraph "调度层"
        VCS["Volcano Scheduler"]
        K8S["Kubernetes 默认 Scheduler"]
        Kueue["Kueue"]
    end

    subgraph "资源管理层"
        VCCtrl["Volcano Controllers<br/>(Job/Queue/PodGroup)"]
        VCAdm["Volcano Admission<br/>(Webhooks)"]
        PG["PodGroup CRD"]
        Queue["Queue CRD"]
    end

    subgraph "Kubernetes 层"
        KAPI["Kubernetes API Server"]
        Kubelet["Kubelet"]
        Node["Node / Pod"]
    end

    User --> VCJob
    User --> KF
    User --> LWS
    KF -->|"创建 Pod<br/>指定 volcano scheduler"| VCS
    LWS -->|"创建 Pod<br/>指定 volcano scheduler"| VCS
    VCJob --> VCCtrl
    VCCtrl -->|"创建 PodGroup"| PG
    VCCtrl -->|"创建 Pod"| VCS
    VCS -->|"读取 PodGroup/Queue"| PG
    VCS -->|"读取队列状态"| Queue
    VCS -->|"Bind Pod to Node"| KAPI
    VCAdm -->|"校验/默认值"| KAPI
    K8S -->|"单 Pod 调度"| Kubelet
    Kueue -->|"管理 PodGroup<br/>(不自带 Scheduler)"| PG
```

**关键区别：**
- **Volcano vs K8s 默认 Scheduler**：Volcano 支持 Gang Scheduling、Queue、抢占回收；K8s 默认调度器只调度单个 Pod。
- **Volcano vs Kueue**：Kueue 只管理 PodGroup 和 Queue 的准入，不自带调度器；Volcano 是完整的调度器 + 控制器系统。
- **Volcano vs Kubeflow**：Kubeflow Training Operator 管理训练任务的生命周期（创建 Pod），Volcano 管理这些 Pod 的调度（决定放在哪个 Node）。两者互补。
- **Volcano vs LWS**：LWS 管理多 Pod 服务的角色依赖（Leader/Worker），Volcano 管理这些 Pod 的整体调度。两者互补。

---

## 后续深入源码的建议路径

### 第一优先级：调度核心

1. `pkg/scheduler/scheduler.go` — 调度主循环，理解 `runOnce` 流程
2. `pkg/scheduler/framework/session.go` — Session 数据结构和生命周期
3. `pkg/scheduler/framework/statement.go` — Statement 事务语义
4. `pkg/scheduler/actions/allocate/allocate.go` — 核心分配逻辑
5. `pkg/scheduler/plugins/gang/gang.go` — Gang Scheduling 实现
6. `pkg/scheduler/plugins/capacity/capacity.go` — 层级队列资源管理

### 第二优先级：Controller 和 Webhook

7. `pkg/controllers/job/job_controller.go` — Job Controller 主逻辑
8. `pkg/controllers/job/job_controller_actions.go` — syncJob / killJob 核心
9. `pkg/controllers/job/state/` — Job 状态机
10. `pkg/webhooks/admission/jobs/validate/admit_job.go` — Job 校验逻辑

### 第三优先级：高级特性

11. `pkg/scheduler/plugins/network-topology-aware/` — 网络拓扑感知调度
12. `pkg/scheduler/plugins/deviceshare/` — GPU/NPU 设备共享
13. `pkg/scheduler/plugins/drf/drf.go` — DRF 公平调度
14. `pkg/scheduler/plugins/numaaware/` — NUMA-aware 调度

### 第四优先级：扩展和集成

15. `pkg/scheduler/plugins/extender/` — 外部调度扩展
16. `example/custom-plugin/` — 自定义插件示例
17. `docs/design/` — 设计文档（gang scheduling、DRF、capacity 等）
