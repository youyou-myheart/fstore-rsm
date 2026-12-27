# `fstore-rsm` 文档导航与概要总览

## 1. 概要介绍（Executive Summary）

`fstore-rsm` 是一个面向 **FStore 存算分离架构**的通用 Go 复制状态机框架。传统有状态中间件（消息队列、时序库、向量库）往往需要各自维护本地 WAL、Raft 状态机、快照与冷归档系统；接入 `fstore-rsm` 后，业务只需实现 3 个确定性方法（`Apply`、`Snapshot`、`Restore`），即可直接获得：

1. **零本地盘高可用**：日志与快照直接落 FStore 3 副本 Hot Space 与 1.5× Cold RS EC Space。
2. **双模强一致选主**：支持基于 FMeta `Lease + ConditionalWrite` 的 `KVAuthority`，以及基于 5 副本 Paxos 的原生 `FHAAuthority`（`-tags="fstore fha"`）。
3. **极速分组提交与零 RPC 本地读租约**：自适应 Zero-Linger Group Commit 合并并发写请求，本地安全租约窗消除热路径 `KeepAlive` 网络开销。
4. **内置混沌测试底座**：提供 `storage.FaultBackend` 故障注入包装器，全生态所有上层仓库共享统一的故障演练与 RPC 计数能力。

## 2. 模块结构一览

| 包路径 | 定位 | 核心文件 |
| :--- | :--- | :--- |
| `pkg/storage` | FStore/Memory 双后端抽象、Hot/Cold 分层与故障注入 | `storage.go`, `memory.go`, `fstore.go`, `fault.go` |
| `pkg/wal` | 零反射 `RSM2` 二进制日志帧编码与 CRC32C 校验 | `frame.go`, `frame_test.go` |
| `pkg/authority` | 主备选举、Fencing Term、本地安全读租约与根目录发布 | `authority.go`, `fha.go`, `authority_test.go` |
| `pkg/rsm` | 分组提交状态机引擎、自动滚段、冷热快照与崩溃恢复 | `engine.go`, `engine_test.go`, `fstore_live_test.go` |
| `tests` | E2E、混沌故障注入与性能准入测试门禁 | `e2e_fault_gate_test.go` |

## 3. 文档地图

- 架构与协议细则 → [architecture.md](architecture.md)
- 核心特性与配置 → [features.md](features.md)
- 五层测试与 CI 体系 → [testing.md](testing.md)
- 性能剖析与优化报告 → [performance.md](performance.md)
- SDK 接入与运维手册 → [usage.md](usage.md)
