# interval_alert — 区间（`&&`）告警 + 恢复（B6 / B7）

回归 **warp-fusion#140 B6/B7**：告警条件常常是**区间型**（如 WARNING `80 ≤ cpu < 90`、
CRITICAL `cpu ≥ 90`），区间 = 两个谓词的 AND。旧的 `on event` 只能用分号（= 时序阶段）
或 `||`（= 或），写不出「同一个窗口的均值同时满足上下界」。

## 用例结构

```
metrics_events --(cpu_band: avg ∈ [80,90) + 显式补)--> band_alerts
               --(cpu_band_hysteresis: 同上 + hysteresis 10%)--> band_alerts
```

- **B7 区间触发**：`on event { m.cpu | avg >= 80 && m.cpu | avg < 90; }`
  是**单阶段**的两谓词 AND（不是「先满足 >=80 再满足 <90」的两阶段时序）。
  恢复是触发的**补**：`resolve after 60s { m.cpu | avg < 80 || m.cpu | avg >= 90; }`
  （`&&` 的补是 `||`，按位置镜像 source/field/measure）。
- **B6 多谓词迟滞**：同样的区间触发，`resolve after 60s hysteresis 10%` 由引擎机械展开成
  `avg < 72 || avg >= 99`（`>=80 → <72`、`<90 → >=99`）。75 落在迟滞死区 `[72, 99)`。

## 时间线（1m 固定桶，epoch 对齐）

| 桶 | cpu | cpu_band（显式补） | cpu_band_hysteresis |
|---|---|---|---|
| 22:14 | 85 | **firing**（区间内） | **firing** |
| 22:15 | 75 | 回落 `75 < 80`，after 未满 | 死区 `72 ≤ 75 < 99` |
| 22:16 | 50 | after=60s 到点 → **resolved** | 回落 `50 < 72`，起算 |
| 22:17 | 50 | — | after=60s 到点 → **resolved** |

期望：**4 行 = 2 firing + 2 resolved**；每条规则各 1 firing + 1 resolved，且同一规则的两行
共用同一个 `episode_id`。

## 运行

```bash
./run.sh                                # batch 回放，断言 2 firing + 2 resolved
WFUSION=/path/to/wfusion ./run.sh       # 指定二进制
```

要求：支持同一步多谓词 `&&` 的引擎（**wp-reactor ≥ 2.11.0 / warp-fusion ≥ 0.13.2-alpha**）。

## 要点

- 分号仍是**时序阶段**；`&&` 是**同一步内的且**。同一 step 内 `||` 与 `&&` 不能混用。
- 区间恢复也可以写成事件级守卫（`events { m : feed && m.cpu < 95 }` 把上界提前），但那是
  **事件级预过滤**：高值样本被挡在窗口外会让均值失真——`&&` 才是窗口内谓词。
- `hysteresis` 只能用于「无 guard + 数值字面量阈值 + 单调比较符」的谓词；否则用显式 `resolve`。
