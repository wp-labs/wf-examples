# intermediate_window — 「规则 → 中间窗 → 规则」链路

回归 **warp-fusion#140 B11**：batch 模式下「规则读中间窗」的下游链路曾经**静默 0 行**
（daemon 正常）。告警如果建在 `*_enriched_feed` 这类中间窗之上，CI / 本地回归就只能
起 daemon + 端口 + 固定 sleep。

## 用例结构

```
src_events --(forward_metrics: on each)--> mid_events --+--(cpu_high: match<host:30s:fixed>)---> out_alerts
                                                        +--(cpu_stats: stats<30s:fixed>)--------> stats_alerts
```

- `forward_metrics`：逐事件转发到中间窗 `mid_events`（`yield` 到另一个规则的 `events` 窗口）
- `cpu_high`：消费 `mid_events`，30s 固定桶 `cpu avg >= 80` 出告警
- `cpu_stats`：消费 `mid_events`，30s 固定桶 `count / sum(cpu)` 出统计行（把 **stats**
  任务也纳入 batch 关机排空回归——它同样依赖上游 relay）

期望：告警 3 条（三个桶的均值 90 / 92 / 95）；stats 3 条（每个桶 n=1、sum=90/92/95）。

## 运行

```bash
./run.sh                                   # batch + daemon 两条路径，断言行数一致
WFUSION=/path/to/wfusion ./run.sh          # 指定二进制
DAEMON_SECS=12 ./run.sh                    # daemon 多跑几秒（慢机器）
```

要求：`wp-reactor >= 2.10.1` / `warp-fusion >= 0.12.5`（batch 链路修复）。

## 复现过的根因（修复前）

batch 回放在输入源结束时会**同时** cancel 所有 rule task，每个任务只做一次收口 pull：

```
.675589 <forward_metrics> read_since(src_events) → 1 batch   ← 上游开始拉
.675593 <cpu_high>        rule task shutdown complete        ← 下游已退出
.675743 <forward_metrics> rule output emitted target=mid_events ← 上游才 relay
```

修复：批量关机时按**中间窗链路最长跳数**跑多轮（每轮 `pull + flush_pipes` 后会合），
下游就能读到上一轮上游 relay 的行；daemon 模式不启用该屏障，行为不变。
