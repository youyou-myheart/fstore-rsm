# `fstore-rsm` 测试体系文档

## 一、五层测试架构概要

| 测试层级 | 目标位置 / 命令 | 覆盖范围 | 验收标准 |
| :--- | :--- | :--- | :--- |
| **1. 单元测试 (UT)** | `make ut` (`./pkg/...`) | `wal` 编解码边界、`storage` CAS/Lease/Watch、`authority` 零 RPC 租约与防脑裂、`rsm` 并发合批/滚段/恢复 | 全量 `-race` 零竞态通过 |
| **2. 端到端测试 (E2E)** | `make e2e` (`./tests/...`) | 多 Domain 并发写入、自动 Rollover、自动 Cold Checkpoint、正常关闭与冷重启全量恢复 | 数据 100% 一致，无泄漏 |
| **3. 故障与混沌测试 (Fault)** | `make fault` (`./tests/...`) | `FaultBackend` 注入瞬态 `Append` 失败+幂等重试、Checkpoint 写冷池失败保护、网络分区隔离与切主恢复 | 零数据丢失、零脏状态、旧主成功 Fence |
| **4. 准入测试门禁 (Gate)** | `make gate` (`./tests/...`) | 合批收敛率（500 并发 → `< 500` WAL Append）、热路径 `KeepAlive RPC <= 1`、吞吐下限 `>= 5,000 ops/s` | 任一指标不达标直接阻断合入 |
| **5. 流水线 & 真实集群联调** | `make pipeline` / `.github/workflows/ci.yml` / `TestLiveFStoreAndFHAEndToEnd` | CI 自动化 `vet -> ut -> e2e/fault/gate -> bench` + Linux 真实 9 节点 FStore（KVAuthority + 5 副本原生 FHA） | CI 全绿 + 真实 FStore 全项 PASS |

## 二、核心故障演练场景清单

1. **瞬态 WAL 追加失败 (`Append` 注入错误)**：确认 `Submit` 明确报错且不推进 `AppliedLSN`；客户端携带相同 `request_id` 重试后正常提交且无重复 Apply。
2. **Checkpoint 中途失败 (`PutImmutableBlob` 注入错误)**：确认不会误删活跃 WAL 段，状态机继续正常服务。
3. **全链路网络分区 + 崩溃切主 (`SetPartitioned(true)` + `SimulateCrash`)**：旧主写入被拦截；分区恢复后新主接管，自动 `FinalizeBlob` 封存旧段并恢复分区前已提交的全部数据。
4. **双主脑裂 Fencing**：Node-2 `Campaign` 推进 `Term` 后，Node-1 的延迟 `PublishRoot` 立即返回 `ErrStaleTerm` 并主动降级。
5. **WAL 损坏与崩溃尾帧**：截断尾帧自动安全忽略；完整帧翻转任意 1 bit 触发 CRC32C `ErrCorrupt`。

## 三、常用执行命令

```bash
# 本地完整流水线（推荐提 PR 前必跑）
make pipeline

# 分层执行
make vet
make ut
make e2e
make fault
make gate
make bench

# Linux 真实 9 节点 FStore + 5 副本 FHA 联调
FSTORE_MASTER=127.0.0.1:8090 FSTORE_HOT_POOL=eco-hot FSTORE_COLD_POOL=eco-cold \
FSTORE_FHA_VOTERS=127.0.0.1:8080,127.0.0.1:8081,127.0.0.1:8082,127.0.0.1:8083,127.0.0.1:8084 \
CGO_ENABLED=1 go test -race -count=1 -v -tags="fstore fha" -run TestLiveFStoreAndFHAEndToEnd ./pkg/rsm
```
