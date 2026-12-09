# wall_clock — `resolve after <dur> wall`（处理墙钟）

演示“指标回落之后实体停报”的恢复：事件时间不再前进，只有引擎的处理墙钟
（`scan_timeouts`）能到点把 episode 收成 `resolved`。

## 规则

```wfl
match<host:5s:fixed> {
    on event { m.cpu | avg >= 80; }
    resolve after 10s hysteresis 10% wall
    emit once
}
```

- 默认 `after` 按事件时间；尾部 `wall` 改为处理墙钟。
- `hysteresis 10%` 展开为 `cpu < 72`；回落窗口被观察到后开始计时。
- 停报后没有新事件推进 watermark，事件时间规则**永远不会**恢复；`wall` 由
  `scan_timeouts`（1s 周期，墙钟信用累计）看着墙钟到点恢复。

## 为什么是 daemon/TCP 而不是 batch

file source 回放结束会触发 **EOS flush**；按 B10，停机/EOS 不合成 resolved，
open episode 会被直接丢弃，墙钟扫描来不及跑。因此本用例用 TCP source：

1. 发送“命中 + 回落”事件；
2. **保持连接、不再发事件**；
3. 等待墙钟 `after` 到点；
4. 停机、检查产物。

## 运行

```bash
# wfusion 在 PATH，或用 WFUSION=/path；需要 python3
./run.sh
```

脚本会：

- 启动 daemon（TCP `:9801`），用 python3 注入 5 条事件后保持连接；
- 等待 `after + 5s` 后停机；
- 断言 2 条记录（1 firing + 1 resolved）、同一 `episode_id`、只有 resolved 带
  `__wfu_episode_end_time`；
- 用 `__wfu_emit_time` 差值证明 resolved 是墙钟到点产生（本机实测约 11s），
  而不是最后一个事件到达时的事件时间恢复。

## 期望输出

```text
firing   status=firing    episode=<id>  ended 缺省
resolved status=resolved  episode=<id>  ended=2023-11-14T22:13:40.000Z
```

> 该用例依赖真实时间流逝（非确定性），适合手动或带容差的 CI；不要在 wfgen
> oracle / batch 对拍里使用。事件时间规则在同一输入下不会恢复。
