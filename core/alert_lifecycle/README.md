# alert_lifecycle — 告警恢复（resolve）

演示「告警结束/指标回落时再推一条通知」所需的引擎能力：告警生命周期
`firing → resolved`。恢复是**同一条告警身份**的状态流转，不需要额外配置一条
"反向规则"。

## 覆盖内容

- 规则语法：`match<...:fixed> { on event { ... } resolve after 30s hysteresis 10% emit once }`
  - 触发：30s 固定桶内 cpu 均值 `>= 80`
  - 恢复：均值 `< 72`（`hysteresis 10%` 由 `>= 80` 机械展开），且连续回落满 `after 30s`
  - `emit once`（默认）：一个 episode 只发一条 firing——稳态下不再每 30s 刷一条告警；
    需要逐窗心跳的规则显式写 `emit every`
- 输出契约（**启用 `resolve` 的规则**的 firing / resolved 都携带；未声明 `resolve` 的规则零字段变化）：
  - `__wfu_status`：`"firing"` / `"resolved"`
  - `__wfu_episode_id`（16 hex，**firing 与 resolved 同一个**）
  - `__wfu_episode_start_time`（首命中桶起点）
  - `__wfu_episode_end_time`（最后一次命中桶末端；**只有 resolved 带**——firing 不猜未来）
- `yield` 中引用生命周期元字段：`@__wfu_status` / `@__wfu_episode_*`
- **停机 / EOS 不伪造恢复**：输入结束时告警仍在 firing 的话，收尾**不会**补一条
  `resolved`（关闭 ≠ 恢复）。`smoke.sh` 场景 B 专门断言这一点。
- **重启语义**：引擎不持久化告警状态（按设计决策，见 `wp-reactor/docs/design/alert-lifecycle-design.md`
  §16.3）——进程重启后首次命中会开一个**新 episode**（新 `__wfu_episode_id`），旧告警由
  消费侧 watchdog 收口；消费侧建议按 `(rule, entity)` 在窗口期内合并重复 firing。

## 运行

```bash
./run.sh        # 一键：batch + daemon
./smoke.sh      # 仅 batch 回放（确定性，推荐）
./test_run.sh   # 仅 daemon 模式（file source 回放 + 停机 flush）
# 指定二进制：WFUSION=/path/to/wfusion ./run.sh
```

要求 `wfusion` 支持 `resolve` / `emit once` 且收尾不伪造恢复
（wp-reactor >= 2.9.0 / warp-fusion >= 0.12.3）。
`test_run.sh` 会起 daemon，`conf/wfusion.toml` 里的 tcp source 会占 `:9800`
（脚本会先清理该端口），验证完自动停 daemon。

`smoke.sh` 用手工事件做两个 batch 回放场景（直接断言输出）：

| 场景 | 输入 | 期望 |
|---|---|---|
| A 命中 → 回落 → 恢复 | `test/events.ndjson` | 2 条：1 firing + 1 resolved（同一 `episode_id`） |
| B 连续 3 桶命中、输入结束 | `test/events_never_recover.ndjson` | 1 条 firing，**0 条 resolved**（`emit once` + EOS 不伪造恢复） |

> 关于 wfgen oracle：oracle 复用**真实引擎**（`CepStateMachine` + `RuleExecutor`），
> `resolve` 语义随引擎生效（EOS 收尾**不再** `drain_resolved_episodes`——关闭不等于
> 恢复）。但 scenario DSL 的 `hit / near_miss / miss` 仍不能表达“命中后静默 → 恢复”
> 的时序，所以本用例用手写 ndjson 直断言契约，不依赖场景 oracle。

| 时间（bucket） | 事件 | 结果 |
|---|---|---|
| bucket0 (`:13:30–:14:00`) | cpu 90（单条） | avg 90 ≥ 80 → **firing** |
| bucket1 (`:14:00–:14:30`) | cpu 60 | avg 60 < 72 → 起算回落 |
| bucket2 (`:14:30–:15:00`) | cpu 60 | 推进 watermark，bucket1 收口 → `after 30s` 满足 → **resolved** |

期望输出（`data/alerts/lifecycle.ndjson`）恰好 2 行：一条 firing（`__wfu_status="firing"`
+ episode 身份/起点，**无** `__wfu_episode_end_time`）+ 一条 resolved（`__wfu_status="resolved"`
+ 同一 `episode_id` + 起止时间）。

> 注：`emit once`（默认）下，同一 episode 内稳态重复命中只发一条 firing；要逐窗
> 都发（2.8.x 行为）写 `emit every`。firing 记录带 `__wfu_episode_id` 后，消费侧
> 用 `(rule, entity)` 或 `episode_id` 都能把 resolved 配回对应的告警。

## 文件

| 路径 | 说明 |
|---|---|
| `models/rules/01-lifecycle/cpu_recovery.wfl` | 规则（`resolve` + `hysteresis` + `emit once`） |
| `models/schemas/metrics.wfs` | 输入事件窗口 + 告警输出窗口 |
| `models/schemas/windows.toml` | 窗口物理参数 |
| `test/events.ndjson` | 场景 A 事件序列（命中 → 回落 → 恢复） |
| `test/events_never_recover.ndjson` | 场景 B 事件序列（一直命中，验证 EOS 不伪造恢复） |
| `test/wfusion.batch.toml` | 场景 A batch 回放配置 |
| `test/wfusion.batch.never_recover.toml` | 场景 B batch 回放配置 |
| `smoke.sh` | batch 回放 + 断言（A / B 两个场景） |
| `test_run.sh` | daemon 模式联调（file source 回放 + 停机 flush） |
| `run.sh` | 一键：batch + daemon |
| `topology/sources/file_sample.toml` | daemon 用 file source（回放 `test/events.ndjson`） |
| `topology/` | source / sink 拓扑（sink 不裁剪 `__wfu_*`，便于观察契约字段） |
| `conf/wfusion.toml` | daemon 配置（可选） |
