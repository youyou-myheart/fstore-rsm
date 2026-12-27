# `fstore-rsm` 架构与详细设计文档

## 一、概要架构

`fstore-rsm` 采用**控制面与数据面彻底解耦、计算节点完全无盘化**的存算分离架构：

```mermaid
flowchart TD
    App["上层业务引擎 (FStream / FTSDB / Custom RSM)"] --> Eng["rsm.Engine<br/>Group Commit + Bounded Dedup + Rollover + Checkpoint"]
    Eng --> WAL["pkg/wal (RSM2 Binary + Castagnoli CRC32C)"]
    Eng --> Auth["pkg/authority<br/>KVAuthority (FMeta Lease+CAS) / FHAAuthority (5-Voter Paxos)"]
    Eng --> Store["pkg/storage.Backend"]
    Store --> Hot[("FStore Hot Pool<br/>3-Replica NVMe WAL & Live Blobs")]
    Store --> Cold[("FStore Cold Pool<br/>RS EC Space Checkpoints & Archived Segments")]
    Auth --> FMeta[("FStore FMeta / Metaspace (5-Replica Paxos)")]
```

---

## 二、详细设计

### 1. 存储分层契约（`pkg/storage`）
- **单 `route_key` 原子域**：遵循 FStore 底座不跨 Shard 事务原则，所有控制面 CAS（`ConditionalWrite`）、范围扫描（`Scan`，自动钳制单页 `<= 1024` 约束并透明分页）与 `Watch`/`Lease` 均限定在独立 `Group(route)` 内。
- **Hot/Cold 双池路由**：`FStoreBackend` 可同时持有 `hot`（3 副本低延迟）与 `cold`（RS 4+2 / 6+3 纠删码）两个 `fsdk.Client`，`PutImmutableBlob` / `ReadBlob` / `TierBlobToCold` 按 `storage.Tier` 透明寻址。

### 2. `RSM2` 二进制 WAL 帧协议（`pkg/wal`）
每条持久化帧格式如下（小端字节序）：

| 偏移 | 长度 | 字段 | 说明 |
| :--- | :--- | :--- | :--- |
| `0` | `4 B` | `Magic` | 固定 `"RSM2"` |
| `4` | `4 B` | `BodyLen` | Body 字节长度（上限 `16 MiB`） |
| `8` | `4 B` | `CRC32C` | 对整个 Body 计算的 Castagnoli CRC32C 校验和 |
| `12` | `1 B` | `Kind` | `1=Header`, `2=Batch`, `3=NextSegment`, `4=Checkpoint` |
| `13` | `56 B` | 元数据头 | `Term`, `BaseLSN`, `PreviousBlob`, `SnapshotBlob`, `SnapshotLSN`, `NextBlob`, `WrittenUnixMS` |
| `69+` | 变长 | `SnapshotTier` / `Commands[]` / `GarbageBlobs[]` | 按长度前缀紧凑排布，解码时 `Payload` 零拷贝切分原缓冲区 |

- **崩溃截断语义**：`DecodeStream` 遇到尾部不完整帧（`rem < HeaderSize + BodyLen`）安全停止返回已确认帧；遇到任意完整帧 Magic 不符或 CRC32C 不匹配则立即返回 `wal.ErrCorrupt` 阻断静默数据损坏。

### 3. 双模选主与本地安全租约窗（`pkg/authority`）
- **`KVAuthority`（通用模式）**：
  1. `Campaign` 申请 FMeta `Lease`，以带 `lease_guard` 的 `ConditionalWrite` 原子递增 `RootRecord.Term` 并写入 `OwnerID/Address`，彻底 Fence 旧主后续 `PublishRoot`。
  2. 后台 `keepAliveLoop` 每 `TTL/3` 续租一次，成功确认后原子刷新本地安全租约截止时间 `leaseUntilNS = sentAt + 0.75 * TTL`（保留 25% 安全余量）。
  3. `VerifyLease` 在 `now < leaseUntilNS` 内直接返回 `nil`（**0 网络 RPC**），超时或 `StepDown` 立即清零回退同步校验。
- **`FHAAuthority`（原生 5 副本 Paxos 模式，`-tags="fstore fha"`）**：
  1. 内部持有确定性排序的 `fhaDirFSM` 存储各 Domain 的 `RootRecord`。
  2. 写入通过 `ReadTerm` + `ProposeInTermAsync(ctx, term, raw)` 强校验任期；读取通过 `Group.Read` 校验 500ms 原生 FHA 读租约。

### 4. 分组提交、滚段、快照与崩溃恢复（`pkg/rsm`）
1. **Greedy Zero-Linger Group Commit**：`commitLoop` 收到首个请求后，非阻塞贪婪排空 `submitCh` 中所有并发积压请求（最多 `MaxBatchOps` 条或 `MaxBatchBytes` 字节），统一编码为单个 `RSM2` Batch 帧执行**单次 `BlobWriter.Append`**，随后顺序 `Apply` 并扇出响应。
2. **有界去重表**：按 `request_id` 缓存 `(lsn, reply)`，通过 FIFO 环形队列 `dedupOrder` 严格限制上限（默认 `65,536` 条），防长稳运行内存泄漏。
3. **自动滚段（Rollover）**：当活跃 WAL Blob 字节数达到 `SegmentMaxBytes` 时，创建新 Blob 并写 `KindHeader{PreviousBlob: oldSeq}`，在旧 Blob 尾部写 `KindNextSeg` 后执行 `Close + FinalizeBlob(oldSeq)`，最后通过 `Authority.PublishRoot` 原子切换头指针。
4. **冷热快照与物理 GC（Checkpoint）**：序列化 `StateMachine.Snapshot()` 写入不可变快照 Blob（开启 `ColdCheckpoints` 时直接落 Cold EC Pool），切换新 WAL 段并更新 `RootRecord`，随后异步/同步 `DeleteBlob` 物理回收所有被取代的旧 WAL 段与旧快照 Blob。
5. **崩溃恢复协议**：新主 `Campaign` 成功后，首先调用 `FinalizeBlob(oldHead)` 强制多数派封存定长并阻断僵尸旧主在途追加；随后沿 `PreviousBlob` 链回溯至最新 `SnapshotBlob`，先 `Restore(snapLSN, snapBytes)` 再按 LSN 正序重放所有大于 `snapLSN` 的 `KindBatch` 命令。


---

## v2 架构与并发模型补充

### 非阻塞四阶段 Checkpoint 状态流转

```mermaid
sequenceDiagram
    participant W as Concurrent Submit/Read
    participant E as Engine (ckptMu)
    participant FS as FStore Hot/Cold EC
    participant A as Authority (KV/FHA)

    E->>E: Phase 1 (brief e.mu): capture SM Snapshot + Dedup Ring at snapLSN
    par Lock-Free Upload & Live Traffic
        E->>FS: Phase 2 (NO e.mu): PutImmutableBlob(RSM1 Envelope)
        W->>E: Submit() / Read() continue uninterrupted
    end
    E->>E: Phase 3 (brief e.mu): openSegment(prevBlob if LSN>snapLSN)
    E->>A: PublishRoot(HeadBlobID, SnapshotBlob, PendingDeletes)
    E->>FS: Phase 4 (NO e.mu): DeleteBlob(superseded WAL & old Snapshot)
```

- 当 Phase 2 期间存在并发写入（`appliedLSN > snapLSN`），新段头 `PreviousBlob` 仍链向含增量 LSN 的活跃段，恢复时从新到旧回放并在 `BaseLSN <= snapLSN` 处终止，严格保证线性一致与零丢失。
