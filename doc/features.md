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


---

## v2 生产化增强特性（2026-12）

- **非阻塞异步 Checkpoint（无 STW 写停顿）**：`Checkpoint()` 采用四阶段协议（短暂持锁抓快照 -> 锁外编码并上传 Hot/Cold EC Blob -> 短暂持锁原子切 `HeadBlobID` 并写入 `PendingDeletes` -> 锁外物理删除旧 Blob）；自动 Checkpoint 由独立后台 goroutine 异步触发，并发 `Submit`/`Read` 全程零阻塞。
- **崩溃安全孤儿 Blob GC**：`RootRecord.PendingDeletes` 记录待清理的旧 WAL / Snapshot Blob；即使旧主在 `PublishRoot` 后、`DeleteBlob` 前宕机，新主恢复时自动清理孤儿 Blob（`Stats().OrphansReclaimed`）。
- **持久化去重环（`RSM1` Snapshot Envelope + Ring Buffer）**：将去重表从头删切片改为 O(1) 环形缓冲区，并将近期 `requestID` 去重记录封装进 `RSM1` 快照信封（向下兼容旧裸快照），确保跨 Checkpoint 与重启后幂等语义不失效。
- **Fencing 快速降级回调与 Warm Standby**：`writer.Append` 遇到被封禁错误自动触发 `StepDown` 与 `OnRoleChange(isLeader, term, leaderAddr)` 回调；提供 `LeaderInfo()` 支持上层返回 HTTP `307 Temporary Redirect`，提供 `CatchUpStandby()` 支持热备节点预回放。
- **流式 `BlobReader` & Chunk 列表 LRU 缓存**：新增 `storage.OpenBlobReader`（实现 `io.Reader` / `io.ReaderAt` / `io.Seeker` 并按 4 MiB 安全分片），`FStoreBackend` 对已 Finalized 不可变 Blob 缓存 `ListBlobChunks`。
- **FHA 后台日志压缩**：`FHAAuthority` 支持 `AutoCheckpointInterval` 定期压缩 Paxos 日志。
- **共享基础库**：新增泛型 O(1) 计数+字节预算 `pkg/lru` 与共享 HTTP 中间件 `pkg/httpx`（W3C `traceparent`/`X-Trace-ID` 透传、Bearer/API-Key 鉴权、按租户 Token-Bucket 限流、Prometheus HTTP 延迟直方图、TLS 与优雅关停）。


---

## v0.3.0 集群热备与监控特性

- **连续热备追赶器（`StandbyRunner` + 秒级 `Promote`）**：新增 `pkg/rsm/standby.go`，在同 Head WAL 段上通过 `ReadBlobRange` 仅拉取增量尾字节追赶状态机（O(delta bytes)），并在主节点故障时一键 `Promote` 切换为主节点。
- **原生 Prometheus 指标导出**：新增 `Engine.WritePrometheusMetrics(w)`，按 `domain` 标签输出提交批次数、应用指令数、去重命中、段轮转、Checkpoint、孤儿回收、已应用 LSN 与当前 Term。
