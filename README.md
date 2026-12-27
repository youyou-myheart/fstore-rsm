# `fstore-rsm` — Reusable Replicated State Machine, Group-Commit WAL & Tiering SDK for FStore

`fstore-rsm` 将 [`FStore`](https://github.com/youyou-myheart/FStore) 与 [`vecdb`](https://github.com/youyou-myheart/vecdb) 中经过真实集群验证的存算分离持久化模式抽离为**通用、零外部依赖的 Go 框架库**，供上层分布式系统（如 `FStream`、`FTSDB` 或任意有状态微服务）直接复用。

## 核心能力

- **双后端存储抽象 (`pkg/storage`)**：
  - 完整封装 FStore `FMeta` 路由组 KV（`Get`/`Put`/`Delete`/`WriteBatch`/`ConditionalWrite` CAS/`Scan`/`Watch`/`Lease`）与 `FServer` 分段 `BlobWriter`（`CreateBlob`/`Append`/`Close`/`FinalizeBlob`/`ListBlobChunks`/`ReadChunk`/`DeleteBlob`）。
  - 支持 **Hot (3-Replica) + Cold (RS EC Space)** 双存储池热冷分层迁移 (`TierBlobToCold`)。
  - `-tags=fstore` 对接真实 Linux FStore (`libfstore_c.so`)；默认纯 Go 内存后端开箱即用，支持跨平台 `-race` 测试。
- **紧凑二进制 WAL 帧协议 (`pkg/wal`)**：
  - 零反射 `RSM2` 二进制格式 + Castagnoli CRC32C 校验；支持安全截断崩溃尾部未写完帧并严格拦截完整帧静默损坏。
- **可插拔主节点选举与根目录 (`pkg/authority`)**：
  - `KVAuthority`：基于 FMeta `GrantLease` + `ConditionalWrite` fencing epoch 实现高可用主备选主与根 Blob 目录。
  - `FHAAuthority` (`-tags="fstore fha"`)：直接封装 FStore 原生 5 副本 `fha.Group` + `fha.WorkerPool` 实现无盘 Paxos 选主与 `ReadTerm` 强一致读租约保护。
- **高吞吐分组提交状态机引擎 (`pkg/rsm`)**：
  - 微批合组（Group Commit）、`request_id` 幂等去重、自动分段滚动（Segment Rollover）、不可变快照（Checkpoint）与旧段物理 GC、冷启动崩溃精确回放恢复。

## 快速验证

```bash
# 纯 Go 内存后端 + 竞态检测
go test -race -v ./...

# Linux 真实 FStore + FHA 编译与测试
CGO_ENABLED=1 go test -race -tags="fstore fha" -v ./...
```
