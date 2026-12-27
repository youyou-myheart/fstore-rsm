# `fstore-rsm` 性能测试、瓶颈分析与优化报告

## 一、测试环境
- **CPU / OS**：Apple M1 (8 核 arm64) / macOS Darwin（内存后端微基准）；Ubuntu 24.04 ARM64 Lima VM 6 vCPU / 8 GiB RAM（真实 9 节点 FStore 联调）。
- **Go 版本**：Go 1.24.4 (`go test -run=^$ -bench=. -benchmem -benchtime=500ms ./pkg/rsm`)。

## 二、瓶颈分析与针对性优化

### 瓶颈 1：每批次与每次读同步调用 `KeepAlive` RPC
- **现象**：优化前 `KVAuthority.VerifyLease` 每次调用都同步发起 `Backend.KeepAlive`；一次 `Engine.Read` 触发 2 次 RPC，每批 `processBatch` 触发 1 次 RPC，在真实网络下导致毫秒级尾延迟并打满 FMeta。
- **优化**：引入基于 `sentAt + 0.75 * leaseTTL` 的**本地安全读租约缓存窗 (`leaseUntilNS`)**，由后台 `keepAliveLoop` 周期刷新；`StepDown` / 续租失败立即清零。热路径 `VerifyLease` 降为单次原子读 + 时间比较（**0 次网络 RPC**）。

### 瓶颈 2：固定 `BatchLinger` 拖垮低并发延迟并产生堆分配 Timer
- **现象**：优化前 `commitLoop` 对每个批次无条件创建 `time.NewTimer(BatchLinger)` 等待凑批，导致单写者/低并发写延迟飙升至 `75 µs – 2.3 ms`。
- **优化**：改为 **Greedy Zero-Linger Coalescing** —— 收到首请求先非阻塞排空 `submitCh` 全部积压项，默认 `BatchLinger=0` 不创建 Timer；高并发突发自动合批（500 并发仅产生 14 次 WAL Append），低并发立等即写。

### 瓶颈 3：`wal.DecodeStream` 逐条拷贝 Payload & `dedup` 表无界增长
- **现象**：解码 64 条命令的帧产生 131 次堆分配（38.6 KB/op）；长期运行 `dedup` map 持续膨胀。
- **优化**：`DecodeStream` 直接对只读帧字节切片零拷贝切片；引入 FIFO 有界 `MaxDedupEntries` 淘汰机制。

## 三、优化前后实测性能对比

| Benchmark | 优化前 (Before) | 优化后 (After) | 提升幅度 |
| :--- | ---: | ---: | :--- |
| `BenchmarkWALEncodeDecode-8` (64 cmd/frame) | `9,192 ns/op` / `38,656 B/op` / `131 allocs` | **`6,934 ns/op`** / **`22,272 B/op`** / **`67 allocs`** | **1.33× 提速**，内存 `-42%`，分配 `-49%` |
| `BenchmarkEngineSubmitParallel-8` | `75,697 ns/op` / `1,588 B/op` / `19 allocs` | **`2,247 ns/op`** (~**445,000 ops/s**) | **33.7× 提速** |
| `BenchmarkEngineReadVerified-8` | `264.9 ns/op` (**2 KeepAlive RPC/op**) | **`132.2 ns/op`** (**0 KeepAlive RPC/op**) | **2.0× 本地提速**，网络 RPC 降为 **0** |
| `TestAcceptanceGateRSM` (500 并发 `-race`) | — | `16.25 ms` (**30,775 ops/s**, 14 次合批 Append, **0 KeepAlive RPC**) | 远超 5,000 ops/s 准入门槛 |

## 四、真实 9 节点 FStore 集群验收基线
- **拓扑**：5 `chunk_server` + 3 `fmeta` + 1 `fmaster`（Hot + Cold 双 Pool，ext4 真实 `fdatasync`/`O_TMPFILE`）。
- **`KVAuthority` + Cold Checkpoint + 崩溃切主（25 ops）** + **5 副本原生 `FHAAuthority` 建组/选主/Checkpoint/切主恢复（10 ops）**：端到端全流程合计仅 **1.34 秒** 全部通过。


---

## v2 实测结果与新增验证（Apple M1, Go 1.24.4）

| 基准项 | v2 实测 | 内存/分配 | 说明 |
| :--- | :--- | :--- | :--- |
| `BenchmarkWALEncodeDecode-8` | `7,005 ns/op` | `22,272 B / 67 allocs` | 零拷贝载荷切片 |
| `BenchmarkEngineSubmitParallel-8` | `2,307 ns/op` | `1,702 B / 20 allocs` | 并发 Group Commit + 环形去重 |
| `BenchmarkEngineReadVerified-8` | `132.6 ns/op` | `0 B / 0 allocs` | 本地租约窗口 0 KeepAlive RPC |
| `TestNonBlockingAsyncCheckpointWithConcurrentWrites` | **PASS** | — | 80ms 慢上传期间并发写 `<50ms` 无停顿，崩后零丢失 |
| `TestDurableDedupAcrossCheckpointAndRestart` | **PASS** | — | 跨 Checkpoint + 重启后 `requestID` 幂等保持 |
