# alert_episode — `.wfg` 场景表达「命中 → 静默 → 恢复」（B8）

回归 **warp-fusion#140 B8**：`resolve` 的恢复需要「命中之后继续观察到非命中窗口」，
而旧的场景 DSL（`hit` / `near_miss` / `miss`）只能造「命中」一簇事件、落在一个窗口，
表达不了「命中后静默」。于是 `resolve` 只能靠手写 ndjson + `replay` 回归。

现在 `hit` 用例体内可以写 `recover` 块，为**同一实体**在命中窗口之后按 epoch 桶对齐地
追加若干**回落窗口**事件；oracle（复用真实引擎）会据此产出 `resolved`，`wfgen verify`
的 expected 里自然带上 `resolved` 行。

## 场景

```wfg
use "../models/schemas/metrics.wfs"
use "../models/rules/01-episode/cpu_episode.wfl"

#[duration=60s]
scenario cpu_episode<seed=7> {
    background { stream metrics_events gen 1/h }

    inject {
        hit<host: 3> for cpu_episode metrics_events {
            use(cpu=85) x 3                    // 命中窗口：avg 85 ∈ [80,90)
            recover for 10s { use(cpu=50) x 1 }// 回落窗口：avg 50 < 80
        }
    }
}
```

- 命中：5s 固定桶内每实体 3 条 `cpu=85` → `avg 85 ∈ [80, 90)` → firing。
- 回落：`resolve after 10s` / 5s 窗口 → `ceil(10/5)+1 = 3` 个连续回落桶，每桶 1 条
  `cpu=50` → `avg 50 < 80` → 满 after 后 resolved。
- 3 个实体 → 期望 **3 firing + 3 resolved = 6 条**。

## 三步闭环

```bash
./run.sh    # 下面三步 + 断言
```

1. `wfgen gen --scenario scenario/cpu_episode.wfg --out gen`
   - 生成 `gen/cpu_episode.jsonl`（事件）、`gen/cpu_episode.except.jsonl`（oracle 期望）、
     `gen/cpu_episode.except.meta.jsonl`（容差）。
   - 生成期 **INJ1/INJ3** 断言：每个 hit 实体必须命中，且（`recover` 用例）必须产出 resolved。
2. `wfusion batch --config test/wfusion.batch.toml --work-dir .`
   - 把生成的事件回放进真实引擎，落 `data/alerts/episode.ndjson`。
3. `wfgen verify --expected gen/cpu_episode.except.jsonl --actual data/alerts/episode.ndjson --meta gen/cpu_episode.except.meta.jsonl`
   - 逐条对拍；expected 里的 resolved 行与引擎实际输出一致才算通过。

## 运行

```bash
./run.sh                                   # 自动找 PATH 里的 wfgen / wfusion
WFGEN=/path/to/wfgen WFUSION=/path/to/wfusion ./run.sh
```

要求：支持 `recover` 的 `wfgen`（**warp-fusion ≥ 0.13.1-alpha**）与支持 `&&` 的引擎
（**wp-reactor ≥ 2.11.0**）。

## 要点

- `recover` 只能用于 `hit` 用例；规则必须声明 `resolve after`（`for <dur>` 必须 ≥ 规则值）。
- 回落窗口数由 `ceil(resolve_after / window) + 1` 决定（多出的一个推进水位、收口最后一个窗口）。
- 场景 `duration` 不够容纳整个 episode、回落值与规则 bind filter 冲突、或规则用
  `resolve ... wall`（不可确定性对拍）都会在生成期报错。
