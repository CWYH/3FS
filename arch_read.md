# 3FS (Fire-Flyer File System) 架构设计分析

## 一、系统概述

3FS 是 DeepSeek 开发的**高性能分布式文件系统**，专为大规模 AI 训练和推理集群设计。其核心思路是**存算分离（disaggregated storage）**——将数千块 NVMe SSD 和 RDMA 高速网络的吞吐能力聚合为一个共享存储池，为上层 AI 工作负载提供统一的、强一致的 POSIX 文件接口。

**关键性能指标：**
- 180 节点集群峰值吞吐：**6.6 TiB/s**
- GraySort 归并排序：**3.66 TiB/min**（110.5 TiB 数据集）
- KVCache 读吞吐峰值：**40 GiB/s**

---

## 二、整体架构

```mermaid
%%{init: {'theme': 'default', 'themeVariables': {'primaryColor': '#E8F4FD', 'primaryTextColor': '#1a1a2e', 'primaryBorderColor': '#4A90D9', 'lineColor': '#4A90D9', 'secondaryColor': '#F0F8E8', 'tertiaryColor': '#FFF8E1', 'background': '#FAFCFF'}}}%%
graph TB
    subgraph UserSpace ["🖥️ 用户空间应用层"]
        style UserSpace fill:#E8F4FD,stroke:#4A90D9,stroke-width:2px
        APP["AI 训练 / 推理应用"]
        FUSE_CLIENT["FUSE 客户端<br/>(POSIX 兼容)"]
        NATIVE_CLIENT["Native 客户端<br/>(零拷贝异步 API)"]
    end

    subgraph ClientLib ["📦 客户端库"]
        style ClientLib fill:#F0F8E8,stroke:#66BB6A,stroke-width:2px
        META_CLIENT["MetaClient<br/>元数据操作"]
        STORAGE_CLIENT["StorageClient<br/>数据读写"]
        MGMTD_CLIENT["MgmtdClient<br/>集群信息"]
    end

    subgraph ServerLayer ["🔧 服务层"]
        style ServerLayer fill:#FFF8E1,stroke:#FFA726,stroke-width:2px
        MGMTD["Management Daemon<br/>(集群管理器)"]
        META_SERVER["Metadata Server<br/>(元数据服务 × N)"]
        STORAGE_SERVER["Storage Server<br/>(存储服务 × M)"]
    end

    subgraph StorageBackend ["💾 持久化层"]
        style StorageBackend fill:#FCE4EC,stroke:#EF5350,stroke-width:2px
        FDB["FoundationDB<br/>(元数据存储)"]
        CHUNK_ENGINE["Chunk Engine (Rust)<br/>(数据块引擎)"]
        NVME["NVMe SSD 集群"]
        ROCKSDB["RocksDB<br/>(块元数据)"]
    end

    subgraph Network ["🌐 网络传输层"]
        style Network fill:#F3E5F5,stroke:#AB47BC,stroke-width:2px
        RDMA["RDMA (InfiniBand / RoCE)<br/>200Gbps"]
    end

    APP --> FUSE_CLIENT
    APP --> NATIVE_CLIENT
    FUSE_CLIENT --> META_CLIENT
    FUSE_CLIENT --> STORAGE_CLIENT
    NATIVE_CLIENT --> STORAGE_CLIENT
    META_CLIENT --> MGMTD_CLIENT
    STORAGE_CLIENT --> MGMTD_CLIENT

    META_CLIENT -.->|Serde RPC over RDMA| META_SERVER
    STORAGE_CLIENT -.->|RDMA 零拷贝读写| STORAGE_SERVER
    MGMTD_CLIENT -.->|心跳 + 配置同步| MGMTD

    MGMTD --> FDB
    META_SERVER --> FDB
    STORAGE_SERVER --> CHUNK_ENGINE
    CHUNK_ENGINE --> ROCKSDB
    CHUNK_ENGINE --> NVME

    META_CLIENT ~~~ RDMA
    STORAGE_CLIENT ~~~ RDMA
```

### 四大核心组件

| 组件 | 角色 | 实现语言 | 关键技术 |
|------|------|----------|----------|
| **Management Daemon** | 集群成员管理、链路表维护、心跳检测 | C++ | FoundationDB, Lease |
| **Metadata Service** | 文件/目录元数据、inode 管理、会话跟踪 | C++ | FoundationDB ACID 事务 |
| **Storage Service** | 数据块存储、CRAQ 链复制、异步 IO | C++/Rust | io_uring, RDMA, ChunkEngine |
| **Client** | FUSE 挂载或原生零拷贝 API | C++/Python | IoRing, IovTable |

---

## 三、CRAQ 链式复制协议

3FS 采用 **CRAQ（Chain Replication with Apportioned Queries）** 协议，在保证强一致性的同时实现读负载分散。

```mermaid
%%{init: {'theme': 'default', 'themeVariables': {'primaryColor': '#E8F4FD', 'primaryTextColor': '#1a1a2e', 'primaryBorderColor': '#4A90D9', 'lineColor': '#4A90D9', 'background': '#FAFCFF'}}}%%
sequenceDiagram
    participant C as Client
    participant H as Head (Target A)
    participant M as Middle (Target B)
    participant T as Tail (Target C)

    Note over C,T: ✍️  写入路径 (Write Path)
    C->>H: 1. 写请求 (RDMA 传输数据)
    H->>H: 2. 加锁 → COW 写入 pending 版本
    H->>M: 3. 转发写请求
    M->>M: 4. 写入 pending 版本
    M->>T: 5. 转发写请求
    T->>T: 6. 原子提交：pending → committed
    T-->>M: 7. ACK (提交确认)
    M->>M: 8. pending → committed
    M-->>H: 9. ACK (提交确认)
    H->>H: 10. pending → committed, 释放锁
    H-->>C: 11. 写入完成

    Note over C,T: 📖  读取路径 (Read Path)
    C->>M: 12. 读请求 (可读任意副本)
    alt 仅有 committed 版本
        M-->>C: 13a. 直接返回数据 (RDMA)
    else 存在 pending 版本
        M-->>C: 13b. 返回重试状态码
        C->>H: 14. 重试读 Head
        H-->>C: 15. 返回最新数据
    end
```

### CRAQ 关键设计要点

1. **写入串行化**：所有写入在 Head 节点串行加锁，保证强一致性
2. **读取分散**：任意副本可服务读请求（Read-Any），将读负载分散到所有 SSD
3. **COW 语义**：写入采用 Copy-on-Write，已提交数据不被修改
4. **版本管理**：每个 Chunk 维护 committed + pending 两个版本
5. **可靠转发**：链式转发失败时使用指数退避重试（100ms → 1000ms，最长 60s）
6. **幂等写入**：通过 ClientId + RequestId 实现 Exactly-Once 语义

---

## 四、数据存储引擎

### 4.1 Chunk 组织结构

```mermaid
%%{init: {'theme': 'default', 'themeVariables': {'primaryColor': '#E8F4FD', 'primaryTextColor': '#1a1a2e', 'primaryBorderColor': '#4A90D9', 'lineColor': '#4A90D9', 'background': '#FAFCFF'}}}%%
graph LR
    subgraph FileLayout ["📄 文件逻辑视图"]
        style FileLayout fill:#E8F4FD,stroke:#4A90D9,stroke-width:2px
        FILE["文件 (InodeId=0x1234)"]
        C0["Chunk 0"]
        C1["Chunk 1"]
        C2["Chunk 2"]
        CN["Chunk N"]
        FILE --> C0
        FILE --> C1
        FILE --> C2
        FILE --> CN
    end

    subgraph ChainMapping ["🔗 链映射"]
        style ChainMapping fill:#F0F8E8,stroke:#66BB6A,stroke-width:2px
        CHAIN0["Chain 0<br/>[Target A1, B1, C1]"]
        CHAIN1["Chain 1<br/>[Target D1, E1, F1]"]
        CHAIN2["Chain 2<br/>[Target A2, B2, D2]"]
    end

    subgraph PhysicalStorage ["💿 物理存储"]
        style PhysicalStorage fill:#FFF8E1,stroke:#FFA726,stroke-width:2px
        DISK_A["SSD-A<br/>PhysFile × 256<br/>(per size class)"]
        DISK_B["SSD-B"]
        DISK_C["SSD-C"]
    end

    C0 -->|"round-robin<br/>+ shuffle"| CHAIN0
    C1 --> CHAIN1
    C2 --> CHAIN2

    CHAIN0 --> DISK_A
    CHAIN0 --> DISK_B
    CHAIN0 --> DISK_C
```

### 4.2 Chunk Engine（Rust 实现）

Chunk Engine 是存储节点的核心数据引擎，使用 Rust 实现以保证内存安全和高性能：

```mermaid
%%{init: {'theme': 'default', 'themeVariables': {'primaryColor': '#E8F4FD', 'primaryTextColor': '#1a1a2e', 'primaryBorderColor': '#4A90D9', 'lineColor': '#4A90D9', 'background': '#FAFCFF'}}}%%
graph TB
    subgraph ChunkEngine ["⚙️ Chunk Engine (Rust)"]
        style ChunkEngine fill:#E8F4FD,stroke:#4A90D9,stroke-width:2px
        ENGINE["Engine 核心"]
        META_CACHE["MetaCache<br/>(LockMap 2^20 容量, 256 分片)"]
        ALLOCATOR["块分配器<br/>(ResourcePool)"]
        META_STORE["MetaStore<br/>(RocksDB)"]
    end

    subgraph PhysicalBlocks ["📦 物理块管理"]
        style PhysicalBlocks fill:#F0F8E8,stroke:#66BB6A,stroke-width:2px
        S64K["64 KiB 块"]
        S128K["128 KiB 块"]
        S256K["256 KiB 块"]
        S1M["1 MiB 块"]
        S64M["64 MiB 块"]
        NOTE["每个尺寸 256 个物理文件<br/>Bitmap 管理空闲块<br/>fallocate() 减少碎片"]
    end

    subgraph Operations ["🔧 核心操作"]
        style Operations fill:#FFF8E1,stroke:#FFA726,stroke-width:2px
        GET["get(): O(1) 缓存查找"]
        UPDATE["update(): COW 分配新块"]
        COMMIT["commit(): RocksDB 原子 WriteBatch"]
        ALLOC["allocate(): 从 ResourcePool 分配"]
    end

    ENGINE --> META_CACHE
    ENGINE --> ALLOCATOR
    ENGINE --> META_STORE

    META_STORE --> S64K
    META_STORE --> S128K
    META_STORE --> S256K
    META_STORE --> S1M
    META_STORE --> S64M
    S64M ~~~ NOTE

    ENGINE --> GET
    ENGINE --> UPDATE
    ENGINE --> COMMIT
    ENGINE --> ALLOC
```

**ChunkMeta 结构体**（每个数据块的元数据）：
```rust
struct ChunkMeta {
    pos: u64,           // 物理文件中的位置
    chain_ver: u32,     // 链版本号
    chunk_ver: u32,     // 块版本号
    len: u32,           // 数据长度
    checksum: u32,      // CRC32 校验
    timestamp: u64,     // 时间戳
}
```

---

## 五、元数据服务架构

```mermaid
%%{init: {'theme': 'default', 'themeVariables': {'primaryColor': '#E8F4FD', 'primaryTextColor': '#1a1a2e', 'primaryBorderColor': '#4A90D9', 'lineColor': '#4A90D9', 'background': '#FAFCFF'}}}%%
graph TB
    subgraph MetaService ["📋 元数据服务"]
        style MetaService fill:#E8F4FD,stroke:#4A90D9,stroke-width:2px
        OPERATOR["MetaOperator<br/>(核心协调器)"]

        subgraph Components ["组件"]
            style Components fill:#F0F8E8,stroke:#66BB6A,stroke-width:1px
            DIST["Distributor<br/>一致性哈希路由"]
            IDA["InodeIdAllocator<br/>inode ID 分配"]
            CA["ChainAllocator<br/>链分配(Round-Robin)"]
            SM["SessionManager<br/>文件会话跟踪"]
            GC["GcManager<br/>垃圾回收"]
            FH["FileHelper<br/>文件元数据操作"]
        end

        subgraph MetaStore ["MetaStore 存储层"]
            style MetaStore fill:#FFF8E1,stroke:#FFA726,stroke-width:1px
            KV_IFACE["IKVEngine 接口"]
            FDB_IMPL["FoundationDB 实现"]
            TXN["ACID 事务<br/>(快照隔离)"]
        end
    end

    subgraph DataModel ["📊 数据模型"]
        style DataModel fill:#FCE4EC,stroke:#EF5350,stroke-width:2px
        INODE["Inode<br/>(64-bit ID, 权限, 时间戳)"]
        FILE_INODE["File Inode<br/>(长度, chunk_size, 链表范围, shuffle_seed)"]
        DIR_INODE["Dir Inode<br/>(parent_id, 布局配置)"]
        DENT["DirEntry<br/>(prefix + parent_id + name → target_id)"]
    end

    OPERATOR --> DIST
    OPERATOR --> IDA
    OPERATOR --> CA
    OPERATOR --> SM
    OPERATOR --> GC
    OPERATOR --> FH
    OPERATOR --> KV_IFACE
    KV_IFACE --> FDB_IMPL
    FDB_IMPL --> TXN

    FH --> INODE
    INODE --> FILE_INODE
    INODE --> DIR_INODE
    FH --> DENT
```

### 元数据设计要点

- **无状态服务**：元数据服务本身无状态，所有状态存储在 FoundationDB 中，可水平扩展
- **一致性哈希**：Distributor 通过 InodeId 哈希确定主元数据服务器，实现负载均衡
- **批处理**：同一 inode 上的并发操作通过 Batch 机制合并，在单个 FDB 事务中执行
- **客户端直接计算块位置**：文件打开后，客户端本地计算 ChunkId → Chain 的映射，无需逐块查询

---

## 六、零拷贝异步 I/O 架构

```mermaid
%%{init: {'theme': 'default', 'themeVariables': {'primaryColor': '#E8F4FD', 'primaryTextColor': '#1a1a2e', 'primaryBorderColor': '#4A90D9', 'lineColor': '#4A90D9', 'background': '#FAFCFF'}}}%%
sequenceDiagram
    participant App as 用户应用
    participant IOV as hf3fs_iov<br/>(共享内存缓冲区)
    participant IOR as hf3fs_ior<br/>(IO Ring 提交/完成队列)
    participant FUSE as FUSE Worker
    participant SC as StorageClient
    participant SS as StorageServer

    Note over App,SS: 零拷贝异步读取流程

    App->>IOV: 1. hf3fs_iovcreate()<br/>分配 RDMA 注册的共享内存
    App->>IOR: 2. hf3fs_iorcreate()<br/>创建 IO Ring
    App->>IOR: 3. hf3fs_prep_io()<br/>填充 SQE (文件偏移、长度、缓冲区)
    App->>IOR: 4. hf3fs_submit_ios()<br/>提交 IO 批次

    IOR->>FUSE: 5. IoRing Worker 拾取 SQE 批次
    FUSE->>FUSE: 6. 解析文件布局<br/>计算 ChunkId → Chain 映射
    FUSE->>SC: 7. batchRead() 调用
    SC->>SS: 8. RDMA Read 请求<br/>(远端直接读入 IOV 共享内存)
    SS-->>IOV: 9. RDMA 零拷贝写入<br/>(数据直达应用缓冲区)
    SC-->>IOR: 10. 生成 CQE (完成事件)

    App->>IOR: 11. hf3fs_wait_for_ios()<br/>获取完成事件
    IOR-->>App: 12. 返回 CQE 数组<br/>(含字节数 / 错误码)
```

### IO Ring 设计灵感

该设计借鉴了 Linux **io_uring** 的理念：
- **SQE（Submission Queue Entry）**：应用提交 IO 请求
- **CQE（Completion Queue Entry）**：系统返回完成结果
- **共享内存**：应用与文件系统客户端共享 RDMA 注册的内存区域
- **批处理策略**：`io_depth` 参数控制批处理粒度（>0 固定批次，=0 立即处理，<0 最小等待数量）

---

## 七、集群管理与故障恢复

### 7.1 节点状态机

```mermaid
%%{init: {'theme': 'default', 'themeVariables': {'primaryColor': '#E8F4FD', 'primaryTextColor': '#1a1a2e', 'primaryBorderColor': '#4A90D9', 'lineColor': '#4A90D9', 'background': '#FAFCFF'}}}%%
stateDiagram-v2
    [*] --> offline : 初始状态
    offline --> waiting : 心跳恢复 + 链表更新
    waiting --> syncing : 前驱启动同步
    syncing --> serving : 同步完成
    serving --> offline : 心跳超时 T 秒
    serving --> lastsrv : 链中最后一个存活节点下线

    note right of serving
        可处理读写请求
    end note

    note right of syncing
        数据恢复中
        不接受读请求
    end note

    note right of waiting
        就绪但未开始同步
    end note

    note left of lastsrv
        最后存活节点
        特殊处理逻辑
    end note
```

### 7.2 数据恢复流程

```mermaid
%%{init: {'theme': 'default', 'themeVariables': {'primaryColor': '#E8F4FD', 'primaryTextColor': '#1a1a2e', 'primaryBorderColor': '#4A90D9', 'lineColor': '#4A90D9', 'background': '#FAFCFF'}}}%%
sequenceDiagram
    participant M as Mgmtd (管理器)
    participant P as 前驱节点 (Predecessor)
    participant R as 恢复节点 (Recovering)

    R->>M: 1. 启动，暂停心跳
    M->>M: 2. 标记 R 的所有 target 为 offline
    M-->>R: 3. 确认 offline 状态
    R->>M: 4. 开始发送心跳
    M->>M: 5. 更新链表版本，R → waiting

    M->>P: 6. 通知前驱：R 进入 syncing
    P->>R: 7. dump-chunkmeta 请求
    R-->>P: 8. 返回所有 chunk ID + 版本
    P->>P: 9. 对比元数据，确定差异

    loop 逐块同步
        P->>R: 10. 传输缺失/过期的 chunk
    end

    P->>R: 11. sync-done 消息
    R->>M: 12. 报告 serving 状态
    M->>M: 13. 更新链表：R → serving
```

### 7.3 均衡数据布局（BIBD）

3FS 使用**平衡不完全区组设计（BIBD）** 优化故障恢复时的负载分布：

```mermaid
%%{init: {'theme': 'default', 'themeVariables': {'primaryColor': '#E8F4FD', 'primaryTextColor': '#1a1a2e', 'primaryBorderColor': '#4A90D9', 'lineColor': '#4A90D9', 'background': '#FAFCFF'}}}%%
graph TB
    subgraph NaiveLayout ["❌ 朴素布局 (故障时不均衡)"]
        style NaiveLayout fill:#FCE4EC,stroke:#EF5350,stroke-width:2px
        N_A["节点 A ❌ 宕机"]
        N_B["节点 B<br/>承担 50% 恢复流量"]
        N_C["节点 C<br/>承担 50% 恢复流量"]
        N_D["节点 D<br/>空闲"]
        N_E["节点 E<br/>空闲"]
    end

    subgraph BIBDLayout ["✅ BIBD 布局 (故障时均衡)"]
        style BIBDLayout fill:#E8F8E0,stroke:#66BB6A,stroke-width:2px
        B_A["节点 A ❌ 宕机"]
        B_B["节点 B<br/>承担 25% 恢复流量"]
        B_C["节点 C<br/>承担 25% 恢复流量"]
        B_D["节点 D<br/>承担 25% 恢复流量"]
        B_E["节点 E<br/>承担 25% 恢复流量"]
    end
```

**BIBD 约束条件：** $r \times (k-1) \geq v-1$

其中 $v$ = 节点数，$b$ = 链总数，$r$ = 每节点副本数，$k$ = 链长度（复制因子），$\lambda$ = 最大恢复流量/节点。

---

## 八、网络传输层（RDMA）

```mermaid
%%{init: {'theme': 'default', 'themeVariables': {'primaryColor': '#E8F4FD', 'primaryTextColor': '#1a1a2e', 'primaryBorderColor': '#4A90D9', 'lineColor': '#4A90D9', 'background': '#FAFCFF'}}}%%
graph TB
    subgraph RDMAStack ["🌐 RDMA 网络栈"]
        style RDMAStack fill:#E8F4FD,stroke:#4A90D9,stroke-width:2px

        subgraph DeviceLayer ["设备层"]
            style DeviceLayer fill:#F0F8E8,stroke:#66BB6A,stroke-width:1px
            IBM["IBManager<br/>(设备发现 + Zone 映射)"]
            IBD["IBDevice<br/>(物理设备 + 保护域)"]
            IBP["IBPort<br/>(端口 + GID/pkey)"]
        end

        subgraph SocketLayer ["Socket 层"]
            style SocketLayer fill:#FFF8E1,stroke:#FFA726,stroke-width:1px
            IBS["IBSocket<br/>(双缓冲: Send FIFO + Recv MPMC)"]
            WR["Work Requests<br/>(SEND/RECV/ACK/RDMA/CLOSE)"]
        end

        subgraph BufferLayer ["缓冲区层"]
            style BufferLayer fill:#FCE4EC,stroke:#EF5350,stroke-width:1px
            RBUF["RDMABuf<br/>(注册内存区域)"]
            RPOOL["RDMABufPool<br/>(信号量控制 + 延迟分配)"]
            RBUF_REMOTE["RDMARemoteBuf<br/>(远端内存地址 + rkey)"]
        end

        subgraph FlowControl ["流控"]
            style FlowControl fill:#F3E5F5,stroke:#AB47BC,stroke-width:1px
            LIMITER["RDMATransmissionLimiter<br/>(延迟背压 + 动态限流)"]
            SEM["并发控制<br/>Read: 256 / Write: 256"]
        end
    end

    IBM --> IBD --> IBP
    IBP --> IBS
    IBS --> WR
    IBS --> RBUF
    RBUF --> RPOOL
    IBS --> RBUF_REMOTE
    IBS --> LIMITER
    LIMITER --> SEM
```

---

## 九、完整 I/O 数据流

### 9.1 写入完整路径

```mermaid
%%{init: {'theme': 'default', 'themeVariables': {'primaryColor': '#E8F4FD', 'primaryTextColor': '#1a1a2e', 'primaryBorderColor': '#4A90D9', 'lineColor': '#4A90D9', 'background': '#FAFCFF'}}}%%
flowchart TB
    A["应用写入请求"] --> B["FUSE / Native API"]
    B --> C["MetaClient: 获取文件布局<br/>(chain_table, chunk_size, shuffle_seed)"]
    C --> D["客户端本地计算<br/>ChunkId = InodeId + ChunkIndex<br/>Chain = chain_table[shuffle(ChunkIndex)]"]
    D --> E["StorageClient: batchWrite()"]
    E --> F["定位 Head Target<br/>(Chain 第一个节点)"]
    F --> G["RDMA 传输数据到 Head"]

    subgraph CRAQChain ["CRAQ 链式写入"]
        style CRAQChain fill:#FFF8E1,stroke:#FFA726,stroke-width:2px
        G --> H["Head: 加锁 → COW 写入 pending"]
        H --> I["转发到 Middle"]
        I --> J["Middle: 写入 pending"]
        J --> K["转发到 Tail"]
        K --> L["Tail: 原子提交 pending → committed"]
        L --> M["ACK 回传: Tail → Middle → Head"]
        M --> N["每级: pending → committed"]
    end

    N --> O["返回写入成功"]

    style A fill:#E8F4FD,stroke:#4A90D9
    style O fill:#E8F8E0,stroke:#66BB6A
```

### 9.2 读取完整路径

```mermaid
%%{init: {'theme': 'default', 'themeVariables': {'primaryColor': '#E8F4FD', 'primaryTextColor': '#1a1a2e', 'primaryBorderColor': '#4A90D9', 'lineColor': '#4A90D9', 'background': '#FAFCFF'}}}%%
flowchart TB
    A["应用读取请求"] --> B["FUSE / Native API"]
    B --> C["MetaClient: 获取文件布局"]
    C --> D["客户端计算 ChunkId → Chain 映射"]
    D --> E["StorageClient: batchRead()"]
    E --> F{"选择副本策略<br/>(Read-Any)"}

    F -->|"选择副本 X"| G["RDMA Read 请求发送到 Target X"]
    G --> H{"Target X 检查版本状态"}

    H -->|"仅有 committed"| I["RDMA 零拷贝返回数据<br/>(直达应用缓冲区)"]
    H -->|"存在 pending"| J["返回重试状态码"]
    J --> K["客户端切换至 Head 重试"]
    K --> I

    I --> L["读取完成"]

    style A fill:#E8F4FD,stroke:#4A90D9
    style L fill:#E8F8E0,stroke:#66BB6A
    style I fill:#E8F8E0,stroke:#66BB6A
```

---

## 十、模块依赖关系

```mermaid
%%{init: {'theme': 'default', 'themeVariables': {'primaryColor': '#E8F4FD', 'primaryTextColor': '#1a1a2e', 'primaryBorderColor': '#4A90D9', 'lineColor': '#4A90D9', 'background': '#FAFCFF'}}}%%
graph BT
    subgraph Foundation ["基础设施层"]
        style Foundation fill:#F3E5F5,stroke:#AB47BC,stroke-width:2px
        COMMON["common/<br/>(日志、监控、网络、序列化、工具)"]
        MEMORY["memory/<br/>(jemalloc / mimalloc)"]
        FBS["fbs/<br/>(FlatBuffers Schema)"]
        KV["kv/<br/>(RocksDB / LevelDB)"]
        FDB_MOD["fdb/<br/>(FoundationDB)"]
    end

    subgraph Core ["核心框架层"]
        style Core fill:#FFF8E1,stroke:#FFA726,stroke-width:2px
        CORE["core/<br/>(ServerLauncher, CoreService, UserCache)"]
    end

    subgraph Services ["服务层"]
        style Services fill:#E8F4FD,stroke:#4A90D9,stroke-width:2px
        META["meta/<br/>(MetaServer, MetaOperator, MetaStore)"]
        STORAGE["storage/<br/>(StorageServer, ChunkEngine, CRAQ)"]
        MGMTD_SRV["mgmtd/<br/>(MgmtdServer, RoutingInfo)"]
    end

    subgraph Clients ["客户端层"]
        style Clients fill:#F0F8E8,stroke:#66BB6A,stroke-width:2px
        CLIENT["client/<br/>(MetaClient, StorageClient, CLI)"]
        FUSE_MOD["fuse/<br/>(FuseOps, IoRing, IovTable)"]
        LIB["lib/<br/>(USRBIO API, Python 绑定)"]
    end

    COMMON --> CORE
    MEMORY --> CORE
    FBS --> CORE
    KV --> META
    KV --> STORAGE
    FDB_MOD --> META
    FDB_MOD --> MGMTD_SRV

    CORE --> META
    CORE --> STORAGE
    CORE --> MGMTD_SRV

    META -.-> CLIENT
    STORAGE -.-> CLIENT
    MGMTD_SRV -.-> CLIENT

    CLIENT --> FUSE_MOD
    CLIENT --> LIB
```

---

## 十一、生产部署拓扑

```mermaid
%%{init: {'theme': 'default', 'themeVariables': {'primaryColor': '#E8F4FD', 'primaryTextColor': '#1a1a2e', 'primaryBorderColor': '#4A90D9', 'lineColor': '#4A90D9', 'background': '#FAFCFF'}}}%%
graph TB
    subgraph MetaNode ["元数据节点 (128GB RAM)"]
        style MetaNode fill:#E8F4FD,stroke:#4A90D9,stroke-width:2px
        M_META["Meta Server"]
        M_MGMTD["Mgmtd"]
        M_MON["Monitor Collector"]
        M_FUSE["FUSE Client"]
        M_FDB["FoundationDB"]
        M_CH["ClickHouse"]
    end

    subgraph StorageNode1 ["存储节点 1 (512GB RAM)"]
        style StorageNode1 fill:#F0F8E8,stroke:#66BB6A,stroke-width:2px
        S1_SS["Storage Server"]
        S1_SSD["16 × 14TB NVMe SSD"]
        S1_SS --> S1_SSD
    end

    subgraph StorageNode2 ["存储节点 2"]
        style StorageNode2 fill:#F0F8E8,stroke:#66BB6A,stroke-width:2px
        S2_SS["Storage Server"]
        S2_SSD["16 × 14TB NVMe SSD"]
        S2_SS --> S2_SSD
    end

    subgraph StorageNode5 ["存储节点 5"]
        style StorageNode5 fill:#F0F8E8,stroke:#66BB6A,stroke-width:2px
        S5_SS["Storage Server"]
        S5_SSD["16 × 14TB NVMe SSD"]
        S5_SS --> S5_SSD
    end

    subgraph ClientNodes ["AI 训练节点 (× N)"]
        style ClientNodes fill:#FFF8E1,stroke:#FFA726,stroke-width:2px
        CL_FUSE["FUSE Client"]
        CL_APP["训练/推理任务"]
        CL_APP --> CL_FUSE
    end

    IB["200Gbps InfiniBand / RoCE 网络"]

    MetaNode ---|RDMA| IB
    StorageNode1 ---|RDMA| IB
    StorageNode2 ---|RDMA| IB
    StorageNode5 ---|RDMA| IB
    ClientNodes ---|RDMA| IB
```

---

## 十二、核心设计总结

### 这套代码设计的目的是什么？

3FS 的设计目标是为 **AI 大模型训练和推理集群** 提供一个**统一的高性能共享存储系统**。在大规模 AI 工作负载中，存在以下核心痛点：

1. **训练数据读取瓶颈**：数百个 GPU 节点同时读取海量训练数据（百 TB 级），传统网络文件系统（NFS）和对象存储（S3）无法满足吞吐需求
2. **Checkpoint 写入延迟**：大模型定期保存检查点（几十 GB~几 TB），需要尽快写入持久化存储以减少训练中断时间
3. **KVCache 共享**：推理场景下多个实例需要共享 KVCache，要求低延迟随机读取
4. **数据一致性与可靠性**：训练数据和模型 checkpoint 不能丢失或损坏

### 解决了什么问题？

| 问题 | 3FS 的解决方案 |
|------|---------------|
| 存储吞吐不足 | 存算分离，聚合数千块 SSD 和 RDMA 网络的吞吐能力 |
| 数据一致性 | CRAQ 链式复制协议，保证强一致性 |
| 读取负载瓶颈 | CRAQ Read-Any 策略，所有副本均可服务读请求 |
| 内核态 IO 开销 | 零拷贝异步 IO API（IoRing），绕过内核数据拷贝 |
| 故障恢复不均衡 | BIBD 平衡数据布局，故障时恢复流量均匀分散 |
| 元数据瓶颈 | FoundationDB 支持的无状态元数据服务，水平可扩展 |
| POSIX 兼容性 | FUSE 客户端提供标准文件系统接口，应用无需改造 |

### 通过什么方式解决的？

**三大核心技术选择：**

1. **CRAQ 链式复制** — 在传统 Chain Replication 基础上引入 Read-Any 能力。写入仍沿链传播保持强一致，但读取可命中任意副本，将读吞吐扩展到全部 SSD。这一选择完美匹配 AI 训练"写少读多"的访问模式。

2. **RDMA 零拷贝 + io_uring 风格 API** — 数据直接从存储节点 SSD 经 RDMA 网络写入应用进程的共享内存，全程无 CPU 参与的数据拷贝。IoRing 提交/完成队列设计让应用可以异步批量提交 IO，最大化 RDMA 带宽利用率。

3. **存算分离 + 客户端直接计算** — 文件打开后，客户端从元数据服务获取布局信息（链表、条带大小、shuffle 种子），之后直接本地计算每个 Chunk 到 Chain 的映射关系，**不再需要逐块查询元数据**。这一设计将元数据服务从数据路径中完全移除，消除了扩展瓶颈。

**架构上的关键设计：**

```
┌────────────────────────────────────────────────────┐
│                  设计哲学                            │
├────────────────────────────────────────────────────┤
│  • 控制面与数据面分离                                │
│    元数据(FoundationDB) 与 数据(ChunkEngine) 独立   │
│                                                    │
│  • 硬件能力直接暴露                                  │
│    RDMA 零拷贝，NVMe 直接 IO，无软件中间层           │
│                                                    │
│  • 形式化验证保障正确性                              │
│    P 语言规约验证 CRAQ/RDMA Socket 协议             │
│                                                    │
│  • C++20 + Rust 混合语言                            │
│    C++ 处理网络/RPC/FUSE，Rust 保障存储引擎内存安全  │
└────────────────────────────────────────────────────┘
```

**一句话总结：3FS 通过 CRAQ 链式复制 + RDMA 零拷贝 + 客户端直接计算的架构组合，将大规模 AI 集群中数千块 SSD 的原始性能以强一致的 POSIX 文件接口向上暴露，实现了存算分离场景下的极致吞吐。**
