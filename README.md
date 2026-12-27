# `fstore-rsm` — Reusable Replicated State Machine, Group-Commit WAL & Tiering SDK for FStore

`fstore-rsm` 将 [`FStore`](https://github.com/youyou-myheart/FStore)（分布式强一致 KV `FMeta` + 高吞吐 Append-Only Blob `FServer` + 原生 5 副本 Paxos `FHA` + RS EC Space）的存算分离持久化与选主范式抽离为**零外部依赖的通用 Go 状态机底座**，直接支撑 [`fstream`](https://github.com/youyou-myheart/fstream)、[`ftsdb`](https://github.com/youyou-myheart/ftsdb) 与 [`fstore-bridge`](https://github.com/youyou-myheart/fstore-bridge)。

## 文档目录（`doc/`）

| 文档 | 内容说明（概要 + 详细） |
| :--- | :--- |
| [doc/README.md](doc/README.md) | 项目概要总览、模块地图与文档导航 |
| [doc/architecture.md](doc/architecture.md) | 存算分离总体架构、RSM2 二进制帧协议、Group Commit 流水线、Checkpoint/GC 与故障恢复详细设计 |
| [doc/features.md](doc/features.md) | 特性总览矩阵、双后端抽象、KV/FHA 双模 Authority、冷热分层与有界去重详细说明 |
| [doc/testing.md](doc/testing.md) | UT / CI 流水线 / 准入测试门禁 / 端到端 / `FaultBackend` 故障注入与真实 9 节点 FStore 联调手册 |
| [doc/performance.md](doc/performance.md) | 性能基线、瓶颈根因剖析与优化前后实测对比（并发提交 **33.7×** 提速、读租约 **0 RPC**） |
| [doc/usage.md](doc/usage.md) | 快速上手、完整 Go SDK 接口参考、Linux CGO/FStore 编译部署与排障指南 |

## 快速开始

```bash
# 运行完整本地 CI 流水线（go vet + UT + E2E + Fault + Acceptance Gate + Bench）
make pipeline

# Linux 真实 FStore + 5 副本 FHA 联调
CGO_ENABLED=1 make test-fstore
```
