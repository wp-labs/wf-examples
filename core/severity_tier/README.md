# severity_tier — 值分档（severity）

按指标值把**同一条告警**分成不同档位（`warning` / `critical`），并在档位提高时
输出一条升级记录。升级**不换告警身份**（同一个 `__wfu_episode_id`），所以页面不会
出现两条告警、活动数/自愈率也不会被伪告警污染。

> 这是值分档，不是「按持续时长升级」。后者（`escalate after 2h`）是 episode 年龄
> 驱动的二级告警，另行设计，不在本示例范围。

## 规则

```wfl
match<host:30s:fixed> {
    on event { cpu: m.cpu | avg >= 80; }
    resolve after 30s hysteresis 10%
    severity warning  when cpu >= 80
    severity critical when cpu >= 90
    emit once
} -> score(cpu)
```

- `severity <name> when <label> <cmp> <number>`：档位，名字必须在产品词表内
  （`info < warning < critical`，全局级别 0/1/2）；命中时取「满足的最高级别」，
  与声明顺序无关。
- `<label>` 必须是 `on event` 分支标签：度量值取自该分支的聚合
  （`avg` / `sum` / `count` / `min` / `max`）。
- 需要 `resolve`（分档是 episode 内的状态），当前仅支持事件路径规则
  （不支持 `on close` / `and close`）。
- 档位**只升不降**：同一 episode 内从 `warning` 升到 `critical` 后，即使值回落
  到 `warning` 区间也保持 `critical`，直到 resolved。

## 输出契约

配置了 `severity` 的规则，生命周期记录新增：

| 字段 | 说明 |
|---|---|
| `__wfu_severity` | 当前档位（`info` / `warning` / `critical`） |
| `__wfu_severity_level` | 全局级别（`info=0 < warning=1 < critical=2`），跨规则可比 |
| `__wfu_prev_severity` | 升级前的档位（仅 `escalate` 行） |
| `__wfu_alert_event` | `fire` / `escalate` / `resolve` |
| `__wfu_alert_value` | **告警得分**：判定本档的度量值（如窗口均值） |

`__wfu_status` / `__wfu_episode_*` 与 `resolve` 示例一致；分档**不进入指纹**，
所以 firing / escalate / resolved 共用同一个 `__wfu_episode_id`。

`score(cpu)` 在 `fire` / `escalate` / `resolve` 三行都能求值（resolved 行由引擎注入
episode 峰值）。注意 `__wfu_score` 会被 clamp 到 `[0,100]`；原始度量值请看
`__wfu_alert_value`。

`yield` 中也可以引用这些元字段：`@__wfu_severity` / `@__wfu_severity_level` /
`@__wfu_alert_event` / `@__wfu_alert_value` / `@__wfu_prev_severity`。

## 运行

```bash
./run.sh     # 一键：smoke + wfgen oracle 对拍
./smoke.sh   # 仅 batch 回放（确定性）
# 指定二进制：WFUSION=/path/to/wfusion WFGEN=/path/to/wfgen ./run.sh
```

`run.sh` 在 `wfgen` 可用时会额外执行 `wfgen verify`，对拍
`status / severity / severity_level / prev_severity / alert_event / alert_value /
episode_id`；`wfgen` 不在 PATH 时跳过。

要求 `wfusion` 支持 `severity`（wp-reactor >= 2.12.0 / warp-fusion >= 0.14.0）。

## 时间线

30s 固定桶，base = `2023-11-14T22:13:30Z`：

| 桶 | 事件 | 结果 |
|---|---|---|
| 0 (`:13:30–:14:00`) | cpu 85 | avg 85 ≥ 80 → **firing(warning)** |
| 1 (`:14:00–:14:30`) | cpu 95 | avg 95 ≥ 90 → **escalate(critical)**（同一 episode） |
| 2 (`:14:30–:15:00`) | cpu 60 | avg 60 < 72（迟滞下界）→ 起算回落 |
| 3 (`:15:00–:15:30`) | cpu 60 | 推进 watermark，桶 2 收口 → after 满足 → **resolved(critical)** |

期望输出恰好 3 行：`fire(warning)` + `escalate(critical, prev=warning)` +
`resolve(critical)`，三行同一个 `episode_id`。

## 文件

| 路径 | 说明 |
|---|---|
| `models/rules/01-severity/cpu_severity.wfl` | 规则（`severity` + `resolve` + `emit once`） |
| `models/schemas/metrics.wfs` | 输入事件窗口 + 告警输出窗口 |
| `models/schemas/windows.toml` | 窗口物理参数 |
| `test/events.ndjson` | 事件序列（warning → escalate → resolved） |
| `test/wfusion.batch.toml` | batch 回放配置 |
| `test/severity_tier.except.jsonl` | oracle expected（含分档/生命周期字段，手写固定 fixture） |
| `test/severity_tier.except.meta.jsonl` | oracle 容差配置 |
| `smoke.sh` | batch 回放 + 契约断言 |
| `run.sh` | 一键入口（smoke + wfgen verify） |
