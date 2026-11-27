# logsim — 日志写路径故障仿真台

用 Go 复现并量化一类真实线上事故：CPU/内存/下游都正常，但请求延迟从几十毫秒
涨到几秒，根因在**日志写路径**——同机邻居抢盘、云盘限速、采集器挂掉导致
stdout 管道写满，而业务线程在同步写、全局锁或有界队列上排队。

所有写操作都是真实的：磁盘路径落到真实文件（`WriteAt` 系统调用 + 注入的设备
延迟/带宽模型），stdout 路径写入真实 `os.Pipe`，采集器真的在读端消费或停读。

## 目录结构

```
internal/
  disk/        可变延迟/带宽的仿真磁盘（真 pwrite，互斥锁串行化模拟设备队列，
               邻居抢占用真实后台 goroutine 抢同一把锁实现）
  logio/       四种真实日志写法 + 可故障采集器
    sync.go      同步直写：每条日志一次设备写，业务线程承担全部设备延迟
    locked.go    带锁缓冲：一把全局锁，flush 持锁写盘，其他人排队
    async.go     异步队列：有界 channel + 后台写线程，满了 block 或 drop
    stdout.go    写 os.Pipe，采集器停读时内核管道写满、写调用真阻塞
    collector.go 采集器：normal / slow(限速) / down(保留 fd 不读)
  workload/    业务服务：worker 池处理请求，每请求打若干条日志
  threadstate/ goroutine 阻塞原因标签（等价于线程 dump）
  engine/      编排 + 100ms 采样：延迟分桶、磁盘快照、缓冲区占用、
               线程状态分布、goroutine 栈画像（黑盒诊断输入）
  predict/     独立离散事件仿真器：同一份场景配置先推演，再和实跑对比
  diagnose/    黑盒诊断：只吃延迟序列 + goroutine 栈采样，反推根因
  scenario/    服务画像/磁盘变化/采集器故障/写法的组合矩阵、阈值扫描
  crash/       真实 SIGKILL 崩溃实验（子进程 + 独立记账管道）
  report/      预测 vs 实测对比、崩溃区间、报告 JSON
cmd/logsim/    CLI + 内嵌可视化页面（web/）
```

## 快速开始

```bash
go build -o logsim ./cmd/logsim

# 单个场景
./logsim run --profile chatty --disk throttle --logger sync --out out/t1

# 全量矩阵（76 个组合，约 10 分钟）
./logsim matrix --out out/matrix

# 阈值扫描：磁盘延迟 1ms→64ms，找 SLO 击穿点
./logsim sweep --profile chatty --logger async-block --slo-us 50000 --out out/sweep

# 真实 SIGKILL 崩溃丢日志实验
./logsim crash --kill-at 4s --out out/crash

# 可视化页面
./logsim web --data out/matrix --addr :8080
```

## 四种服务画像

| profile | 并发 | 每请求日志 | 单行大小 | 特点 |
|---|---|---|---|---|
| chatty | 32 | 12 | 256B | 日志密集 |
| quiet | 32 | 1 | 128B | 日志稀疏 |
| fatline | 32 | 2 | 4KB | 大日志行 |
| highconcurrency | 128 | 4 | 256B | 高并发 |

## 四种磁盘变化

- `healthy`：500µs 延迟、200MB/s 基线
- `stutter`：每 1.5s 卡顿 400ms，额外 60ms 延迟（偶发卡顿）
- `throttle`：4s 后持续限速到 2MB/s、8ms 延迟（云盘限速）
- `neighbor`：4s 后同机程序持续抢 48MB/s 带宽（邻居抢占）

## 回答的四个问题

1. **延迟怎么变、时间花在哪**：每个请求分解为业务时间 / 等锁 / 等设备队列 /
   设备服务 / 等异步队列 / 等管道，见 `request_series` 和 `aggregate`。
2. **只给延迟和线程采样能否定位**：`diagnose` 包不读任何内部计数器，只根据
   p99 突增窗口里 goroutine 栈画像的分类占比给出根因和置信度。
3. **阈值与崩溃丢失**：`sweep` 给出每种写法的 SLO 击穿磁盘延迟；`crash` 用
   SIGKILL 真跑，对比预测的丢失区间。
4. **改造建议与验证**：见 `RECOMMENDATIONS.md`，并用相同故障场景重跑验证。

## 预测器的口径与局限

`predict` 是连续时间闭环离散事件模型（50µs 步进），对设备队列、批量 flush、
有界 channel 和内核管道容量显式建模。它给出的是**同量级推演和保守区间**，
不是逐请求复现：真实 Go 调度、GC、syscall 抖动不可离线复现。矩阵报告用
"2 倍误差带"判定延迟预测，崩溃丢失用"驻留区间或 ±25% 相对误差"判定。

权威矩阵（76 组合）实测：p99 预测中位偏差 1.31 倍，63% 落在 2 倍误差带内；
黑盒诊断正确率 83%。剩余 `latency spike not explained by logging stacks`
全部是 async-drop（日志占比 0%，设计上不阻塞业务）、健康 stdout 或低日志
画像——没有明确的日志阻塞栈特征时，诊断器刻意保持"非日志主因"的保守结论，
而不是强行归因。

## 关于"健康盘也有排队"的说明

即使磁盘完全健康（500µs 延迟、200MB/s），sync 写法在 chatty 画像下 p99 仍有
~240ms。这不是仿真缺陷，而是同步直写的结构性代价：32 个 worker × 每请求 12 次
串行设备写，所有写在唯一的设备互斥锁上排队，理论单轮设备占用
`32 × 12 × 500µs ≈ 192ms`，与实测 ~237ms 队列等待吻合。换成 async 后业务线程
不再直接进设备队列，同场景 p99 回落到 2-3ms。这个对比本身就是"日志不该阻塞
业务线程"最直接的量化证据。

