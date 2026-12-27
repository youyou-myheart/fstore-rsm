# `fstore-rsm` 特性说明文档

## 一、核心特性概要矩阵

| 特性 | 默认状态 | 适用后端 | 关键价值 |
| :--- | :---: | :--- | :--- |
| 双后端统一抽象（Memory / Real FStore） | 默认启用 | Memory / Linux FStore | macOS 零依赖快速研发 + Linux 生产一键切换 |
| Greedy Zero-Linger Group Commit | 默认启用 | 全部 | 单写者微秒级延迟 + 高并发自动合批降 RPC 放大 |
| 零反射 `RSM2` 二进制帧 + Castagnoli CRC32C | 默认启用 | 全部 | 紧凑存储、硬件加速校验、崩溃尾帧安全截断 |
| `KVAuthority` 本地安全读租约窗 | 默认启用 | Memory / FStore | 读与提交热路径 **0 次 `KeepAlive` 网络 RPC** |
| 原生 5 副本 `FHAAuthority` | `-tags="fstore fha"` | Linux FStore | 无盘 Paxos 共识选主与 500ms 读租约 |
| Hot + Cold (RS EC) 双池分层 | 按配置启用 | Memory / FStore | Checkpoint 与归档段直落 EC Space 降本 50% |
| 有界 `request_id` 幂等去重 | 默认 `65,536` 条 | 全部 | 网络超时重试零重复 Apply，且内存严格有界 |
| `FaultBackend` 确定性故障注入器 | 内置工具 | 任意 `Backend` | 支持错误计数、延迟注入、分区模拟与 RPC 审计 |

## 二、关键配置参数详解（`rsm.Options`）

| 参数 | 类型 | 默认值 | 说明与调优建议 |
| :--- | :--- | :--- | :--- |
| `Domain` | `string` | 必填 | 状态机唯一域标识（如 `fstream-orders-p0`） |
| `MaxBatchOps` | `int` | `256` | 单次 Group Commit 最大合批命令数；高并发小包场景可调至 `512` |
| `MaxBatchBytes` | `int` | `4 MiB` | 单批最大字节数（需小于 FStore 单次 `Append` 8 MiB 上限） |
| `BatchLinger` | `time.Duration` | `0` | `0` 表示零延迟贪婪合批；极度追求减少 FServer IOPS 时可设 `500µs–2ms` |
| `SegmentMaxBytes` | `uint64` | `32 MiB` | 单个 WAL Blob 滚动阈值，建议与 FStore Space `chunk_size` 对齐 |
| `CheckpointOps` | `uint64` | `0` | 每提交 N 条命令自动触发 Checkpoint + 旧 WAL GC（`0` 为手动触发） |
| `ColdCheckpoints` | `bool` | `false` | 开启且后端配置 Cold Pool 时，快照直写 Cold EC Space |
| `MaxDedupEntries` | `int` | `65536` | 内存去重表最大容量，超限按 FIFO 淘汰最老记录 |

## 三、一致性与安全边界
- **写线性一致**：`Submit` 仅在 `BlobWriter.Append` 确认持久化并 `Apply` 完成后返回。
- **读线性一致**：`Engine.Read` 执行读前/读后双租约与任期复核（`VerifyLease(term)`），任期变化立即拒绝发布陈旧结果。
- **单域原子性**：每个 `rsm.Engine` 内部严格串行 `Apply`，跨 Domain 不提供 2PC 全局事务。
