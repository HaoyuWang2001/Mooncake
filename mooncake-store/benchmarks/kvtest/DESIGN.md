# Mooncake场景级测试功能设计说明书

> 文档名：`mooncake_kvtest` 场景级测试功能设计说明书
> 适用代码：`mooncake-store/benchmarks/kvtest/`
> 配套文档：[README.md](README.md)（背景介绍、构建运行方法、操作别名表、控制端点列表、输出文件格式与配置示例）

## 1. 文档定位与读者

本文档面向需要**理解、维护或扩展 kvtest 内部实现**的开发者，聚焦"为什么这样设计、内部如何运转"：
模块划分与职责、线程与数据流、状态机、关闭时序等。

与 README 的分工：

| 内容 | 归属文档 |
| --- | --- |
| YuanRong kvtest 背景、与 Mooncake-Performance 的关系 | README |
| 构建命令、配置示例、`--check-config` 用法 | README |
| 操作别名 ↔ SDK 调用映射表 | README |
| 控制端点一览、输出文件字段说明 | README |
| 模块设计动机、内部机制、状态机、线程模型 | **本文档** |

## 2. 设计目标与约束

kvtest 的核心定位是**场景级（scenario-level）基准测试**：不止测单个接口的微基准，而是
复现"写入方持续写 → 通知接收方 → 接收方按通知读"的端到端业务管线。由此导出四条设计约束：

1. **对齐 YuanRong DataSystem kvtest 的流程与配置模型**。角色（writer/reader/dual）、
   `nodes` 节点发现、`notify_count` 扇出、RateGate 语义等均以 YuanRong 行为为基准，
   保证结果可与上游对比；在此基础上扩展 Mooncake 特有能力（注册缓冲、批量接口、
   副本数、多种校验级别）。
2. **请求路径纯 C++**。通知编解码、Mooncake 调用、指标采样全部在 C++ 内完成，
   避免 CPython GIL 对时延的污染；但保留 Python 客户端的关键**语义**（如
   等待通知完成的 `notify_async=false`、成功的时延才进入分位数）。
3. **度量语义对齐 MCP 风格**。区分"接口时延"（只包住 SDK 调用）与排队等待
   （`notify_queue_wait` 单独上报），并提供 busy 吞吐（成功时延连续和），
   使聚合口径与既有性能报告可比。
4. **操作层与 SDK 解耦、可单测**。所有 Mooncake 调用收敛到 `StoreAdapter` 接口之后，
   `FakeStore`（`tests/fake_store.h`）即可在不连真实集群的情况下覆盖管线逻辑；
   流量整形使用可注入 `Clock`，节奏逻辑可脱离真实睡眠做单元测试。

## 3. 总体架构

```mermaid
flowchart TB
    subgraph main["main.cpp 装配层"]
        MAIN["配置加载/校验<br/>HTTP 控制面 · 信号处理<br/>生命周期与关闭时序"]
    end

    subgraph core["负载核心"]
        PW["PipelineWriter<br/>写入管线（阶段状态机）"]
        BR["BasicRunner<br/>单接口基准"]
        PR["PipelineReader<br/>通知读管线"]
        PD["PipelineDispatcher<br/>有界读队列"]
        MT["maintenance.cpp<br/>prefill / cleanup"]
    end

    subgraph notify["通知子系统"]
        NS["NotifySender<br/>有界出站线程池"]
        NC["notify_codec<br/>JSON / query 编解码"]
        HC["NotifyHttpClient<br/>HTTP keep-alive"]
        RC["NotifyRpcClient/Server<br/>coro_rpc 连接池"]
    end

    subgraph infra["横切设施"]
        OPS["operations.cpp<br/>OpSpec + ExecuteOp"]
        SA["StoreAdapter / RealStoreAdapter"]
        TG["TrafficGate<br/>流量整形"]
        BU["buffers.cpp<br/>ValueSource / RegisteredBuffer"]
        ME["MetricsCollector<br/>采样与汇总"]
        HS["HttpServer (asio)"]
        TP["ThreadPool"]
    end

    MAIN --> PW & BR & PR & MT
    PW --> TG & OPS & NS
    BR --> TG & OPS
    PR --> OPS
    PD --> TP --> PR
    NS --> NC --> HC & RC
    OPS --> SA
    MAIN --> HS
    PW & BR & PR & PD --> ME
    BU --> OPS
```

模块职责一句话概括：

- `main.cpp`：唯一的装配点。负责 Config 加载与校验、`RealClient` 初始化、按 mode/role
  组装上述组件、暴露 HTTP 控制端点、驱动主循环与优雅关闭。
- `config.*`：JSON → `Config` 结构体，默认值即安全值（见 `src/config.h` 内注释）。
- `pipeline.*` / `basic.*` / `maintenance.*`：三种负载形态 + 一次性数据准备/清理。
- `operations.*`：操作规格表与统一执行入口（第 5 章）。
- `notify_*`：通知从"写完一批 key"到"对端开始读"的全部链路（第 8 章）。
- `traffic_gate.h`、`buffers.*`、`metrics.*`、`thread_pool.h`、`http_transport.*`：
  横切设施，被多个负载形态复用。

## 4. 四种运行模式与角色

`Config::mode` 决定进程形态，`role` 只在 pipeline 模式下生效：

| mode | 形态 | 退出方式 |
| --- | --- | --- |
| `pipeline` | 常驻进程 + HTTP 控制面；writer/dual 运行写入管线，reader/dual 接收通知 | `duration` 到期或 `/stop` |
| `basic` | 单进程单客户端（对齐 Python client 形态），无通知 | 一轮 key 遍历或 `duration` 到期 |
| `prefill` | 一次性向 key 区间批量写数据，供读类 basic 场景使用 | 完成即退出 |
| `cleanup` | 一次性清理 key 区间（`scope=range`）或全店（`scope=all`） | 完成即退出 |

prefill/cleanup 走 `main.cpp` 的早退分支：不启动 HTTP 服务、不装 metrics 常驻线程，
只写一份 `summary.json`。`role=dual` 对应 Mooncake-Performance rank/recall 的
双进程部署：同一进程既是 writer 又是 reader，QPS 由调用方在两个 dual 实例间整除切分。

## 5. 操作层设计（operations.*）

### 5.1 OpSpec 能力位驱动的统一入口

16 种 Mooncake 操作收敛为一张静态规格表 `kSpecs[]`，每项 `OpSpec` 用能力位描述自身：

```cpp
struct OpSpec {
    OpKind kind;                      // 枚举判别
    std::string_view canonical;       // 规范名（也是 metric 名）
    OpSide side;                      // kWrite / kRead / kMaintenance
    bool batch_call;                  // 单 key 还是 key 列表
    bool needs_registered_source;     // 写侧需注册缓冲（*_from 族）
    bool needs_registered_sink;       // 读侧需注册缓冲（get_into）
    bool needs_value;                 // 是否需要写数据源
    bool returns_data;                // 是否返回读数据（需要校验）
    std::string_view alias1..3;       // YuanRong 兼容别名
};
```

所有调用方（Writer/Reader/BasicRunner/Maintenance）都通过同一个
`ExecuteOp(store, spec, context, options)` 入口执行操作。**分支只发生在
`ExecuteOp` 内部一次**，调用方只负责准备 `OpContext`（keys、value 源、seed、
读写缓冲、scratch）与 `ExecuteOptions`（metric 名、是否 warmup、校验失败策略）。
新增一个 Mooncake 接口 = 在表里加一行 + 在 `ExecuteOp` 加一个 case，
全部负载形态即刻可用。

### 5.2 校验与计时的关系

`ExecuteOp` 内部顺序固定为：**准备数据 → 计时包住 SDK 调用 → 计时结束后校验**。
接口时延只包含 Mooncake 调用本身；数据比对、pattern 校验的开销不污染时延。
校验结果通过 `OpOutcome.status` 上报（`kOk/kMiss/kMismatch/kError`），
`ExecuteOptions.fail_on_verify`（即配置 `verify_fail_op`）决定 mismatch 是
"记录但管线继续"还是"判定该批失败、不通知 reader"。

### 5.3 请求路径零分配

`OpScratch`（spans/ptrs/sizes/copy_target/results 五个 vector）由每个工作线程持有
并在批次间复用；`PipelineReader` 更进一步使用 `thread_local` scratch。
键名、批量缓冲均预生成或复用，稳态请求路径没有堆分配，避免分配抖动进入分位数。

### 5.4 别名与校验规则

`FindOp` 匹配 canonical 或三个别名槽（如 `upsertFrom`→`upsert_from`、
`mSet`→`batch_upsert_from`）。列表级校验 `ValidateOpList` 按 `OpSide` 收敛：
`pipeline` 接受读写混合（写入方也可以读回），`notify_pipeline` 只接受读侧操作，
且要求"至多一个数据操作 + 任意个 exist 预检"。`CreateBuffer/memoryCopy/setBuffer`
**刻意不模拟**：Mooncake 的注册内存所有权与 DataSystem 的 Buffer 生命周期模型不同，
强行模拟会失真；零拷贝路径由 `*_from`/`get_into` 代表。

## 6. StoreAdapter 抽象

```
StoreAdapter (纯虚接口, 15 个方法)
 ├── RealStoreAdapter  —— 包装 mooncake::RealClient，持有 ReplicateConfig
 └── FakeStore         —— tests/fake_store.h，内存 map 实现，供 11 个单测使用
```

设计动机：

- **隔离 SDK 头文件**。操作层、管线层只依赖 60 行的抽象接口，
  单测无需拉起 transfer engine。
- **显式的读数据所有权**。读操作返回 `BufferView{ptr, size, owner}`：
  `owner` 是保持底层 buffer 存活的 `shared_ptr`，`ptr` 是裸视图。
  这样 `get_buffer` 族的零拷贝语义（不 memcpy）与 `get` 族的拷贝语义
  （copy 到 scratch）可以共用同一个返回类型，调用方通过 `operator bool`
  判空、RAII 释放。
- **ReplicateConfig 归 RealStoreAdapter 所有**。副本数等 SDK 细节不出现在
  操作层，`store.replica_num` 配置在装配时一次性注入。

## 7. Pipeline 模式核心机制

### 7.1 Writer：五阶段状态机

```mermaid
stateDiagram-v2
    [*] --> idle : 构造
    idle --> warming : warmup_duration>0
    idle --> measuring : 无 warmup
    warming --> measuring : 时限到 + Drain 出站通知 + metrics.Reset()
    measuring --> draining : 时限到 / RequestStop + metrics.Freeze()
    draining --> stopped : sender_->Drain() 完成
    warming --> stopped : 运行中被停止
    measuring --> stopped : duration==0 时由 /stop 触发
    stopped --> [*]
```

关键决策：

- **warmup 与 measured 之间显式 `metrics_.Reset()`**：warmup 期的样本、计数器
  全部清零，warmup 产生的通知也先 `Drain()` 完才进入测量，避免积压泄漏进
  测量窗口。
- **`Freeze()` 先于通知 drain**：`elapsed_seconds` 锁定在配置的测量窗内，
  drain 出站通知的时间不计入（对齐 Python client）。
- **每阶段重建 worker 线程**：`RunPhase` 起线程、join、清空，线程内
  `TrafficGate::Reset` 重新锚定起点，warmup 的节奏积压不会带进测量期。

### 7.2 键空间设计

两种模式由 `key_pool_size` 切换，均生成 `{prefix}{instance_id}_...` 形态的键，
天然按实例隔离：

- **无限序列（`key_pool_size=0`，YuanRong 行为）**：键名含
  `{instance}_{thread}_{sequence}_{i}` 四段，永不复用；值大小从 `data_sizes`
  随机抽取。
- **有界池（`>0`，Mooncake-Performance rank/recall 行为）**：键由
  `KeyIndex(sequence, thread, i) = (sequence*T*B + thread*B + i) % pool_size`
  决定，池被所有线程均匀瓜分后循环覆盖。约束（`config.cpp` 校验）：
  池大小 ≥ `num_threads * batch_keys_count` 且整除，保证每批键不跨线程重叠。
  值大小由池索引取模 `data_sizes` 决定——**同一键永远同一大小**，
  覆盖写不会产生大小抖动。

有界池 + put 族写入触发 **delete-before-write**：首轮循环（`sequence < cycle`）
直接写，之后每批先 `batch_remove` 再写。这是为了对齐 Mooncake-Performance
的实际负载形态——容量受限场景下 put 族必须先驱逐旧副本，`maintenance_ops`
单独计数、单独计 metric，不混入写时延。

### 7.3 Reader：预检短路 + 单数据操作

`notify_pipeline` 被拆成两类：

- `exist`/`batch_exist` → **预检**：在计时调用之前执行，任何一个 key 不存在
  即整批记 `MISS`（时延记 0），跳过数据操作。语义是"模拟上游缓存未命中就
  不发起读"的场景，同时把 MISS 从真实读时延分布中剥离。
- 其余读操作 → **至多一个数据操作**（`config.cpp`/`Prepare` 强制），
  以 canonical 名作为 metric 名。

Reader 无自己的线程：`Execute(batch)` 由 Dispatcher 的工作线程调用。
`needs_registered_sink` 时从 `BufferSlot` 池（`NumReadThreads()` 个槽，
mutex + cv 管理 `in_use`）取一个注册缓冲，用毕归还；拿不到缓冲记
`kError(code=-2)` 而不是自旋等待，让队列水位暴露问题。

**跨进程数据校验的 seed 约定**：reader 侧没有 value 源，校验 pattern 的
seed 取 `batch.sender`（写方实例号）。写方以 `instance_id` 为 seed 填充
（`FillPatternBytes`: `byte[i] = (seed + i) & 0xff`），读方用 sender 反推同一
pattern，即可在不传输任何校验数据的前提下完成端到端正确性验证。

### 7.4 Dispatcher：有界队列与背压

HTTP/RPC 入口只做"解码 + 打时间戳 + 入队"三件事，随后立即返回；
工作线程（`NumReadThreads = num_total_threads - num_threads` 个）消费队列，
先记录 `notify_queue_wait`（到达 → 开始执行的排队时延，与接口时延分离），
再执行 `reader.Execute`。

队列满时的行为由 `notify_overflow` 决定：

- `drop`（默认）：拒绝入队，`dropped_++`，HTTP 返回 503。
  写方 `NotifySender` 侧对应一次 send 失败，计入 `notify_failures`。
- `block`：入队方 1ms 自旋重试直到成功或进程停机（backpressure 模式）。

`Drain(timeout)` 通过 `ThreadPool::WaitIdleFor` 等待队列清空且无活跃任务，
是 `/stop` 不丢已接受通知的保障。

## 8. 通知子系统

### 8.1 端到端数据流

```mermaid
sequenceDiagram
    participant W as Writer Worker
    participant NS as NotifySender(出站池)
    participant T as HTTP / coro_rpc 传输
    participant R as Reader 进程(HttpServer / NotifyRpcServer)
    participant D as PipelineDispatcher
    participant RE as PipelineReader

    W->>W: 一批 op 全部成功
    W->>NS: Dispatch(targets, batch)
    alt notify_async=false
        NS-->>W: 等全部目标完成才返回
    else notify_async=true(默认)
        NS-->>W: 入队即返回
    end
    NS->>T: worker 取 job → Send(peer)
    T->>R: POST /notify 或 RPC Notify
    R->>R: 解码 NotifyBatch(记 arrival_us)
    R->>D: Dispatch(batch)
    D->>D: 记 notify_queue_wait
    D->>RE: Execute(batch)
    RE->>RE: 预检 → 数据操作 → 校验
```

### 8.2 NotifySender：写侧出站池

固定 `notify_threads` 个 worker + 容量 `notify_queue_max` 的有界队列（容量按
**排队 job 数**计，不含在途发送——对齐 Python 语义）。两个正交开关：

- `notify_async`：`true`（默认，C++ 历史行为）入队即返回，写方不等通知；
  `false` 对齐 Python client，`Dispatch` 阻塞到本批每个目标都完成。
- `notify_overflow`：队列满时 `kBlock`（背压，写方停步）或 `kDrop`（丢弃并
  计数）。`Drain()` 等待队列 + 在途全部清空，被 warmup→measured 切换和
  `/pause` 复用。

扇出目标选择在 Writer 侧：`notify_count < 0` 表示发给全部 peers，否则
`min(notify_count, peers.size())`，用线程本地 `mt19937` shuffle 后取前 N 个
——等价于 YuanRong 的随机扇出语义。

### 8.3 编解码（notify_codec）

`NotifyBatch{keys, sender, size, warmup}` 支持两种线上格式：
`notify_format=json`（POST body）或 `query`（GET URL 参数，URL 编码）；
接收侧 `notify_read_format=both/json/query` 控制接受的格式。query 格式
保留是为了与 YuanRong 的 GET 通知形态互通。

### 8.4 双传输与可观测的 RPC 时延

- **HTTP**：`NotifyHttpClient`，每 peer 保留最多 2 条空闲 keep-alive 连接，
  发送时独占一条；`Created()/Reused()` 计数暴露连接复用率。
- **coro_rpc**（`notify_transport=rpc`）：`NotifyRpcClient` 每 peer 维护
  `notify_rpc_connections_per_peer` 条连接，`reuse_limit` 次后换新连接，
  `timeout_ms` 控制单次超时。客户端把一次 `Notify` 分解为三段计时：
  `notify_rpc_pool_lookup`（取连接）、`notify_rpc_pool_dispatch`（发出请求）、
  `notify_rpc_await_response`（等回包），连同总时延 `notify_rpc` 一起进
  metrics——线上争议（连接池耗尽 vs 网络往返 vs 对端处理慢）可以直接定位。

控制面恒为 HTTP（`HttpServer`，asio，thread-per-connection）；通知面可二选一，
RPC 的收益是避免 HTTP 头解析和 keep-alive 管理在小报文场景下的开销。

### 8.5 关闭时的 keep-alive 互等死锁

两个都持有 keep-alive 连接的 kvtest 实例同时停机时会出现互等：A 的 HTTP
server 在等 B 的 keep-alive reader 关连接，B 也在等 A。解法在
`main.cpp`：本进程的写侧 `NotifyHttpClient::CloseIdle()` 主动关闭全部空闲
连接，让对端 server 观察 EOF 退出。这是 `shutdown` 日志序列里
"stopping notify sender" 之后紧跟 CloseIdle 的原因。

## 9. 流量整形（TrafficGate）

两种模式共享一个可注入 `Clock`（`SteadyClock` 生产实现 / 单测假实现），
`Reset(now)` 在进程启动和每个阶段开始时重新锚定，防止 warmup 的节奏
积压泄漏。

### 9.1 balanced：绝对栅格 + catch_up 语义

目标 QPS 按 `qps / num_threads` 均摊到线程，形成间隔 `interval_ns` 的绝对
时间栅格；线程间按 `lane = interval / threads` 错峰（lane offset），并叠加
`[0, lane)` 的均匀 jitter，多线程并发近似泊松化而不超发。

迟到槽位的两种处理对应两代客户端语义（`pacing_catch_up`）：

- `true`（Python client 行为）：迟到立即补发，调度保留 backlog，
  短期速率可能超过目标值，但长期总量守恒；
- `false`（YuanRong RateGate 行为）：跳过错过的槽位直到下一个未来槽，
  速率**从不**超过目标。

### 9.2 pulse：窗口预算

以 `pulse_window_ms` 为窗口，每线程预算 `per_thread_qps * window` 累积；
预算整数部分作为 burst 次数背靠背发出，发完等窗口关闭。小数部分结转下窗，
**分数速率（如 52.5/s）长期精确**。线程的初始预算按 lane 序错开，
避免亚 1/s 线程同窗齐射。burst/idle 时长统计在 `TrafficStats` 中，
对应 `writer.pulse.json.example` 的脉冲场景。

## 10. 数据生成与校验（buffers.*）

- **ValueSource**：两条路。默认按 `data_sizes` 每个尺寸生成确定性 pattern
  （`FillPatternBytes`，seed 为实例号）；配置 `value_file` 时加载外部文件
  （兼容 Mooncake-Performance 的 `value.bin`），按尺寸截取。两种来源对
  操作层透明。
- **校验四档**（`verify_level`）：`off`（只看返回码）/ `size`（默认，长度
  比对）/ `sample`（每 `sample_step_bytes` 采 `sample_bytes` 比对）/
  `full`（全量比对）。采样档是大值（8MB rank 场景）下开销与覆盖的折中。
- **校验时机**：一律在计时调用之后（第 5.2 节），失败计入
  `verify_failures` 全局计数与该操作的 `mismatch` 计数。

## 11. 缓冲区管理（RegisteredBuffer）

`mmap` 分配页对齐匿名内存（slot 步长向上取整到页大小），按 `max(data_sizes)`
为步长、`batch_keys_count` 为 slot 数一次性创建，向 store 注册后长期复用：

- **Writer**：每线程独享一对（写源 + 读宿），构造期创建、析构注销，
  请求路径零注册开销。
- **Reader**：`NumReadThreads()` 个槽位组成的共享池，mutex + cv 管理独占
  （第 7.3 节）。
- `FillSlots` 支持批量接口：同一份值数据填充到前 N 个 slot，
  `BatchPutFrom` 直接取各 slot 指针。

## 12. 度量采集（MetricsCollector）

### 12.1 记录模型

`Record(operation, latency, status, bytes, code, warmup)` 以操作名聚合到
`OperationMetrics`。`RecordStatus` 五态是负载语义的直接映射：
`kOk`、`kMiss`（预检未命中）、`kMismatch`（校验失败）、`kError`（SDK 错误，
可携带 `code`）、`kWarmupSkip`。计数器为原子量；时延样本走 per-operation
mutex 保护的 vector。

### 12.2 请求路径无文件 I/O + 停机批量落盘

样本全程驻内存（`latency_samples.csv` 的行模型），`Stop()` 时一次性排序
写出。请求路径没有任何文件操作，分位数不被磁盘抖动污染。
`metrics_interval_ms > 0` 时才启用可选的窗口 CSV（`metrics_<id>.csv`）
与 flush 线程，默认关闭。

### 12.3 `samples_max` 流式抽稀

样本数触顶后将 stride 加倍（保留每第 2 个样本，再触顶则每第 4 个……），
丢弃发生在写入路径上、无需停机。保序的抽稀保证分位数在超长运行下依然
近似无偏。

### 12.4 两种吞吐口径

- `throughput_mb_s` = 成功字节 / **墙钟时间**（随线程数扩展的聚合口径）；
- `busy_throughput_mb_s` = 成功字节 / `busy_ms`，其中 `busy_ms` 是成功
  接口时延的**连续和**（非采样，per-op）。后者回答"单位接口时间搬了多少
  字节"，与线程数解耦。

分位数（nearest-rank p50/p90/p99/p999/p9999/max）**只统计成功请求**，
对齐 Python client 口径；`elapsed_seconds` 由测量窗（`start_time_us_`/
`end_time_us_`）计算。

### 12.5 测量窗控制

`Freeze()` 以 `recording_` 原子门闩 + 双锁横扫实现"冻结时刻与已过门闩的
样本一致"；`/pause → /reset → /arm → /resume` 序列（第 13 章）允许运维在
不停进程的前提下分离 warmup、就绪等待与测量窗。
`SetSummaryExtra` 以预序列化 JSON 片段注入场景元数据（mode/role/qps 等），
`main.cpp` 生成、`metrics` 不感知 JSON 库——这是它不依赖 jsoncpp 头的
唯一例外边界。

## 13. 控制面与生命周期

### 13.1 端点状态机

```mermaid
stateDiagram-v2
    [*] --> PausedStart : start_paused=true
    [*] --> Running : 默认自动开始
    PausedStart --> Running : /start
    Running --> Paused : /pause (停写线程+Drain出站通知)
    Paused --> Paused : /reset(清warmup指标)
    Paused --> Paused : /arm(开始测量时钟)
    Paused --> Running : /resume(重建writer/basic)
    Running --> Running : /drain /summary
    Running --> Stopping : /stop 或 SIGTERM/SIGINT
    Paused --> Stopping : /stop
    Stopping --> [*]
```

设计要点：

- `/pause` 不销毁进程只停写线程；`/resume` **重建** writer（或 basic runner）
  对象——所有注册缓冲、键序、TrafficGate 从零锚定，等价于一次干净的重启
  但不重连 Mooncake。
- `measurement_armed` 标志保证 `/arm` 幂等；`/resume` 前必须 pause+arm，
  防止测量时钟起点错乱。
- 主循环每 3s 打一行速率日志（各 metric 的增量/s、phase、两级队列水位），
  用于无外部监控时的现场诊断。

### 13.2 优雅关闭时序

`/stop`、SIGTERM/SIGINT 都只翻转 `running` 原子标志，真正的关机序列在
`main` 主循环退出后按依赖顺序执行：

```
Freeze 指标 → 停 writer/basic 并 join 工作负载线程
→ 停 NotifySender（等待在途通知）→ CloseIdle（打破 keep-alive 互等，见 8.5）
→ Drain dispatcher（≤5s，不丢已接受通知）→ 停 reader/dispatcher
→ 写 summary.json → [15s watchdog 启动]
→ 停 RPC server → 停 HTTP server → client->tearDownAll()
```

**15 秒 watchdog**：summary 落盘后若剩余清理（HTTP 连接、store teardown、
glog）卡死超过 15s，detached 线程直接 `_Exit(exit_code)`。指标已持久化，
强杀无损失；把"僵尸 pod"降级为一条 WARN 日志。

## 14. 线程模型汇总

| 线程组 | 数量 | 生命周期 | 职责 |
| --- | --- | --- | --- |
| Writer worker | `num_threads` | 每阶段重建 | 节奏等待、生成键、执行操作、扇出通知 |
| Reader worker（ThreadPool） | `num_total_threads - num_threads` | 进程常驻 | 消费通知队列、执行读管线 |
| NotifySender worker | `notify_threads` | 进程常驻 | 出站通知发送（HTTP/RPC） |
| HTTP server 连接线程 | thread-per-connection | 连接期 | 控制端点 + `/notify` 解码入队 |
| RPC server io 线程 | `notify_rpc_threads` | 进程常驻 | coro_rpc 通知接收 |
| Metrics flush 线程 | 0 或 1 | `metrics_interval_ms>0` | 窗口 CSV 落盘 |
| 主线程 | 1 | 进程 | 装配、控制面分发、速率日志、关机序列 |
| watchdog（detached） | 0 或 1 | 关机期 | 15s 兜底强杀 |

`num_total_threads` 的语义是"写线程数 + 期望的 C++ 读 worker 数"，
这正是 rank/recall 双进程部署把 QPS 拆成两个 dual 实例时
`num_total_threads - num_threads` 需要显式配置的原因。

## 附录 A：模块 ↔ 源文件映射

| 模块 | 文件 | 关键符号 |
| --- | --- | --- |
| 装配与生命周期 | `src/main.cpp` | `main`、控制端点 lambda、shutdown 序列 |
| 配置 | `src/config.{h,cpp}` | `Config`、`LoadConfig`、`ApplyCpuAffinity` |
| 操作规格与执行 | `src/operations.{h,cpp}` | `OpSpec`、`kSpecs`、`ExecuteOp`、`ValidateOpList` |
| 存储抽象 | `src/store_adapter.h`、`src/real_store_adapter.{h,cpp}` | `StoreAdapter`、`RealStoreAdapter`、`BufferView` |
| 写入管线 | `src/pipeline.{h,cpp}` | `PipelineWriter` |
| 通知读管线 | `src/pipeline.{h,cpp}` | `PipelineReader`、`PipelineDispatcher` |
| 单接口基准 | `src/basic.{h,cpp}` | `BasicRunner`、`ValidateBasicOperation` |
| 一次性维护 | `src/maintenance.{h,cpp}` | `RunPrefill`、`RunCleanup` |
| 通知出站池 | `src/notify_sender.{h,cpp}` | `NotifySender` |
| 通知编解码 | `src/notify_codec.{h,cpp}` | `NotifyBatch`、`Encode/DecodeNotify*` |
| HTTP 传输 | `src/http_transport.{h,cpp}` | `HttpServer`、`NotifyHttpClient` |
| RPC 传输 | `src/notify_rpc_transport.{h,cpp}` | `NotifyRpcClient/Server`、`NotifyRpcTiming` |
| 流量整形 | `src/traffic_gate.h` | `TrafficGate`、`Clock`/`SteadyClock` |
| 数据与校验 | `src/buffers.{h,cpp}` | `ValueSource`、`RegisteredBuffer`、`FillPatternBytes` |
| 度量 | `src/metrics.{h,cpp}` | `MetricsCollector`、`RecordStatus` |
| 通用线程池 | `src/thread_pool.h` | `ThreadPool` |
| 键生成 | `src/keys.h` | `MakeKey`、`MakeKeyRange` |
| 测试支撑 | `tests/fake_store.h`、`tests/test_*.cpp` | `FakeStore` + 11 个单测套件 |

## 附录 B：关键设计决策速查

| 决策 | 动机 | 代码位置 |
| --- | --- | --- |
| 通知队列两级（出站 NotifySender / 入站 Dispatcher） | 写侧与读侧背压独立可控，互不放大 | `notify_sender.*` / `pipeline.*` |
| 预检不计时、MISS 记 0 时延 | 缓存未命中不属于读接口时延 | `PipelineReader::Precheck/Execute` |
| 有界池键大小由池索引决定 | 覆盖写无大小抖动 | `PipelineWriter::SizeFor` |
| 校验后置于计时 | 比对开销不污染接口时延 | `operations.cpp` ExecuteOp |
| 停机批量写样本 | 请求路径零文件 I/O | `MetricsCollector::WriteSamples` |
| `Freeze` 先于通知 drain | elapsed 只含测量窗 | `PipelineWriter::Start` |
| CloseIdle 于关机 | 打破 keep-alive 互等死锁 | `main.cpp` shutdown |
| 15s watchdog | 指标已持久化，僵尸进程降级为 WARN | `main.cpp` shutdown |
