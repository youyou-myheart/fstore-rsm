# `fstore-rsm` 使用介绍与运维指南

## 一、5 分钟快速上手（概要）

### 1. 实现业务状态机（`rsm.StateMachine`）
```go
type MyFSM struct {
    mu   sync.RWMutex
    data map[string]string
}

func (f *MyFSM) Apply(lsn uint64, payload []byte) ([]byte, error) {
    // 确定性修改内存状态
    return nil, nil
}
func (f *MyFSM) Snapshot() ([]byte, error) { /* 返回确定性快照字节 */ }
func (f *MyFSM) Restore(lsn uint64, snap []byte) error { /* 全量替换状态 */ }
```

### 2. 启动引擎（内存后端开发模式）
```go
backend := storage.NewMemory(storage.MemoryOptions{EnableCold: true})
auth := authority.NewKV(authority.KVOptions{Backend: backend, Domain: "my-shard-0", OwnerID: "node-1"})
eng, err := rsm.Open(ctx, rsm.Options{
    Domain:          "my-shard-0",
    Backend:         backend,
    Authority:       auth,
    StateMachine:    myFSM,
    ColdCheckpoints: true,
})
defer eng.Close(ctx)

lsn, reply, err := eng.Submit(ctx, "req-unique-001", cmdBytes)
```

---

## 二、生产接入真实 FStore（详细指南）

### 1. 编译环境要求（Linux）
需提前在 Linux 环境编译安装 Apache bRPC 与 FStore C ABI（`libfstore_c.so`、`fstore.h`、`fstore_fha.h`）：
```bash
export CGO_ENABLED=1
export CGO_CFLAGS="-I/opt/fstore/include/fstore"
export CGO_LDFLAGS="-L/opt/fstore/lib -Wl,-rpath,/opt/fstore/lib -L/opt/brpc/lib -Wl,-rpath,/opt/brpc/lib"
go build -tags="fstore fha" ./...
```

### 2. 对接 Hot + Cold RS EC 双存储池
```go
backend, err := storage.OpenFStore(storage.FStoreOptions{
    Master:   "10.0.0.10:8090",
    HotPool:  "app-hot",   // 绑定 3 副本 NVMe Space
    ColdPool: "app-cold",  // 绑定 RS 4+2 / 6+3 EC Space
    Timeout:  10 * time.Second,
})
```

### 3. 切换原生 5 副本 FHA 选主模式
```go
fhaAuth, err := authority.NewFHA(ctx, authority.FHAOptions{
    Master:    "10.0.0.10:8090",
    Provision: isFirstBootstrap, // 仅首次建组时为 true
    Bootstrap: isFirstBootstrap,
    Group:     "my-service-dir",
    NodeID:    "node-1",
    Address:   "10.0.1.11:9000",
    Voters:    [5]string{"10.0.0.1:8080", "10.0.0.2:8080", "10.0.0.3:8080", "10.0.0.4:8080", "10.0.0.5:8080"},
})
```

## 三、常见问题排查
- **`ErrStaleTerm` / `ErrNotLeader`**：说明本节点租约过期或已有新主接管，业务应向上游返回重定向或重建引擎重新 `Campaign`。
- **`fstore-rsm: built without -tags=fstore`**：编译时遗漏 `-tags="fstore"` 或未开启 `CGO_ENABLED=1`。
- **单页 Scan 报错**：`FStoreBackend.Scan` 已自动钳制 `pageLimit <= 1024` 并循环翻页，确保使用最新版本即可。
