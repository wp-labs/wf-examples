# alert_lifecycle — 告警恢复（resolve）

演示「告警结束/指标回落时再推一条通知」所需的引擎能力：告警生命周期
`firing → resolved`。恢复是**同一条告警身份**的状态流转，不需要额外配置一条
"反向规则"。

## 覆盖内容

- 规则语法：`match<...:fixed> { on event { ... } resolve after 30s hysteresis 10% }`
  - 触发：30s 固定桶内 cpu 均值 `>= 80`
  - 恢复：均值 `< 72`（`hysteresis 10%` 由 `>= 80` 机械展开），且连续回落满 `after 30s`
- 输出契约（仅恢复记录携带）：
  - `__wfu_status = "resolved"`
  - `__wfu_episode_id`（16 hex）
  - `__wfu_episode_start_time`（首命中桶起点）
  - `__wfu_episode_end_time`（最后一次命中桶末端）
- `yield` 中引用生命周期元字段：`@__wfu_status` / `@__wfu_episode_*`
  （普通 firing 记录上这几个字段缺省不出现）
- **停机 / EOS 不伪造恢复**：输入结束时告警仍在 firing 的话，收尾**不会**补一条
  `resolved`（关闭 ≠ 恢复）。`smoke.sh` 场景 B 专门断言这一点。

## 运行

```bash
./run.sh        # 一键：batch + daemon
./smoke.sh      # 仅 batch 回放（确定性，推荐）
./test_run.sh   # 仅 daemon 模式（file source 回放 + 停机 flush）
# 指定二进制：WFUSION=/path/to/wfusion ./run.sh
```

要求 `wfusion` 支持 `resolve` 且收尾不伪造恢复（wp-reactor >= 2.8.1 /
warp-fusion >= 0.12.2）。
`test_run.sh` 会起 daemon，`conf/wfusion.toml` 里的 tcp source 会占 `:9800`
（脚本会先清理该端口），验证完自动停 daemon。

`smoke.sh` 用手工事件做两个 batch 回放场景（直接断言输出）：

| 场景 | 输入 | 期望 |
|---|---|---|
| A 命中 → 回落 → 恢复 | `test/events.ndjson` | 2 条：1 firing + 1 resolved |
| B 一直命中，输入结束 | `test/events_never_recover.ndjson` | 3 条 firing，**0 条 resolved** |

> 关于 wfgen oracle：oracle 复用**真实引擎**（`CepStateMachine` + `RuleExecutor`），
> `resolve` 语义随引擎生效（EOS 收尾**不再** `drain_resolved_episodes`——关闭不等于
> 恢复）。但 scenario DSL 的 `hit / near_miss / miss` 仍不能表达“命中后静默 → 恢复”
> 的时序，所以本用例用手写 ndjson 直断言契约，不依赖场景 oracle。

| 时间（bucket） | 事件 | 结果 |
|---|---|---|
| bucket0 (`:13:30–:14:00`) | cpu 90（单条） | avg 90 ≥ 80 → **firing** |
| bucket1 (`:14:00–:14:30`) | cpu 60 | avg 60 < 72 → 起算回落 |
| bucket2 (`:14:30–:15:00`) | cpu 60 | 推进 watermark，bucket1 收口 → `after 30s` 满足 → **resolved** |

期望输出（`data/alerts/lifecycle.ndjson`）恰好 2 行：一条 firing（无
`__wfu_status`）+ 一条 resolved（带 `__wfu_status` 与 episode 身份/时间边界）。

> 注：`on event` 的固定桶规则在命中后会重置桶内累加状态。本用例每个桶只放一条
> 采样，所以 bucket0 只触发一次；若一个桶内放入多条满足阈值的事件，会产生多条
> firing（与开启 `resolve` 前一致）。

## 文件

| 路径 | 说明 |
|---|---|
| `models/rules/01-lifecycle/cpu_recovery.wfl` | 规则（`resolve` + `hysteresis`） |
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
