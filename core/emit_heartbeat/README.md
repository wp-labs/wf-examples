# emit_heartbeat — `emit every` 逐窗心跳

演示 `emit every` 与值分档叠加时的发射语义：**稳态每个命中窗口都发一条 firing 心跳**，
但分档只升不降，心跳仍报 episode 达到过的最高档。

## 规则

```wfl
match<host:5s:fixed> {
    on event { cpu: m.cpu | avg >= 80; }
    resolve after 10s hysteresis 10%
    severity warning  when cpu >= 80
    severity critical when cpu >= 90
    emit every
}
```

- `emit once`（默认）一个 episode 只发一条 firing；`emit every` 每个命中窗口一条。
- 心跳的 `__wfu_alert_event` 仍是 `fire`，但 `__wfu_severity` 保持 episode 最高档。
- `__wfu_alert_value` 是**告警得分**（episode 峰值，心跳保持 95）；
  `__wfu_score` 是当前窗口的规则得分（心跳窗口是 85）。

## 时间线（5s 固定桶）

| bucket | cpu | 输出 |
|---|---|---|
| 0 | 85 | fire `warning` |
| 1 | 95 | escalate `critical`（`prev=warning`） |
| 2 | 85 | heartbeat `fire`，仍报 `critical`（latch） |
| 3–5 | 50 | 回落 → `resolved`（带最高档） |

期望 **4 行**，共用同一个 `__wfu_episode_id`；只有 resolved 带
`__wfu_episode_end_time`。

## 运行

```bash
# wfusion 在 PATH，或用 WFUSION=/path
./run.sh
```

`run.sh` 调用 `smoke.sh`，batch 回放 `test/events.ndjson` 并断言：

- 3 条 firing（2 条 `fire` + 1 条 `escalate`）+ 1 条 resolved；
- 心跳窗口 cpu=85 但 severity=critical、`prev_severity` 缺失；
- 四条记录同一 `episode_id`；
- resolved 带最高档与 `episode_end=22:13:45Z`。

## 相关

- `core/severity_tier`：`emit once` 下的分档升级。
- `core/alert_lifecycle`：基础 firing/resolved 与停机不伪造恢复。
