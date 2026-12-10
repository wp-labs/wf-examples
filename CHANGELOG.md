# Changelog

All notable changes to the wf-examples performance / verification scenarios will be documented in this file.

## [2026-12-10]

### Added

- **`core/sink_filter/` — firing / resolved 在投递层分流（warp-fusion#140 B9）**：一条规则、一个
  `yield`、一个输出窗口，靠 `[[sink_group.sinks]]` 的 `filter` / `filter_expect` 把记录的
  `firing` 与 `resolved` 分到不同出口（告警事实表 / 恢复通知）。不再需要“再配一条反向规则”，
  也不需要在消费侧按 `__wfu_status` 再分流。`./run.sh`（纯 batch）断言五件事：① `firing_lane`
  配了 `fields = ["host"]`，输出里没有 `__wfu_status` 却仍能分流 → 证明 filter 在投影**之前**
  求值；② resolved 出口单独成流且带 `close_reason`；③ 同一份 `.cond` + `filter_expect = false`
  取反生效；④ 两个出口的 `episode_id` 一致；⑤ `filter` 指向不存在的文件时**启动失败**（非零
  退出 + 错误信息指认路径），而不是静默降级成全量投递。要求 wp-reactor ≥ 2.15.0 /
  warp-fusion ≥ 0.18.0-alpha。
- **`wf-examples/README.md`**：目录导航补上 `core/sink_filter/`。
- **`core/sink_filter/` 的 `.cond` 改成带注释头**（随 `warp-fusion 0.18.1-alpha`）：
  filter 文件现在支持整行 `#` / `//` 注释与空行，用例直接把它们当说明写进文件，
  同时也就是回归 —— 注释支持一旦回退，这个用例会在启动期直接失败。版本要求随之
  提到 `wp-reactor >= 2.15.1` / `warp-fusion >= 0.18.1-alpha`。README 里
  “容易踩的点”从“不能写注释”改为“只能写整行注释，行内尾注释不支持”。

## [2026-12-09]

### Added

- **`core/interval_alert/` — 区间（`&&`）告警 + 恢复（warp-fusion#140 B6/B7）**：1m 固定桶规则用 `on event { m.cpu | avg >= 80 && m.cpu | avg < 90; }` 表达**单阶段**的区间触发（不是两阶段时序）。两条规则分别演示恢复：`cpu_band` 写显式补 `avg < 80 || avg >= 90`，`cpu_band_hysteresis` 用 `hysteresis 10%` 机械展开为 `avg < 72 || avg >= 99`（75 落在迟滞死区）。`./run.sh` 断言 2 firing + 2 resolved，每条规则各共用同一个 `episode_id`。要求 wp-reactor ≥ 2.11.0。
- **`core/alert_episode/` — `.wfg` 场景表达「命中 → 静默 → 恢复」（warp-fusion#140 B8）**：`hit` 用例体内新增 `recover for 10s { use(cpu=50) x 1 }`，为同一实体在命中窗口之后按 epoch 桶对齐追加回落窗口事件。`./run.sh` 走三步闭环：`wfgen gen`（生成事件 + oracle 期望，含 INJ3）→ `wfusion batch`（真实引擎回放）→ `wfgen verify`（expected 带 resolved 行，逐条对拍）。期望 3 firing + 3 resolved。要求 warp-fusion ≥ 0.13.1-alpha。
- **`core/emit_heartbeat/` — `emit every` 逐窗心跳 + 分档不降级**：5s 固定桶回放 `fire(warning)` → `escalate(critical)` → 心跳（cpu 已回落 85，仍报 critical）→ `resolved`。`./run.sh` 断言 3 firing（含 1 条心跳）+ 1 resolved、同一 `episode_id`、心跳 `__wfu_alert_value` 保持峰值而 `__wfu_score` 为当前窗口值。
- **`core/wall_clock/` — `resolve ... wall` 停报恢复**：TCP source 发送「命中 + 回落」后保持连接、不再发事件，`after 10s wall` 由 `scan_timeouts` 到点产生 resolved。`./run.sh` 用 `__wfu_emit_time` 差值（约 11s）证明是墙钟恢复，而非事件时间。手动/带容差使用（依赖真实时间；file source 会因 EOS flush 丢弃 open episode）。
- **`core/severity_tier/` 增加 wfgen oracle 对拍**：`test/severity_tier.except.jsonl` 编码 `status / severity / severity_level / prev_severity / alert_event / alert_value / episode_id`（手写固定 fixture，不依赖 `wfgen gen`）；`run.sh` 在 `wfgen` 可用时执行 `wfgen verify`（3/3 一致），`wfgen` 不在 PATH 时跳过。
- **`wf-examples/README.md` 目录导航补齐**：补上 `alert_episode` / `interval_alert` / `severity_tier` / `emit_heartbeat` / `wall_clock` / `intermediate_window` 的入口。

## [2026-12-08]

### Added

- **`core/intermediate_window/` 纳入 stats 消费者**：在原有 `forward_metrics → mid_events →
  cpu_high`（match）链路之外，新增 `cpu_stats`（`stats<30s:fixed>`）挂在同一中间窗上，输出
  `n` / `sum(cpu)` / `win_start` / `win_end`。`./run.sh` 现在对告警和 stats **两份**输出都断言
  batch == daemon == 3，确保 batch 关机排空把 **stats 任务**也覆盖（warp-fusion#140 B11 的
  stats 分支）。
- **`core/intermediate_window/` — 「规则 → 中间窗 → 规则」链路回归**：`forward_metrics`
  逐事件转发到中间窗 `mid_events`，`cpu_high` 消费它出告警；`./run.sh` 同时跑 batch 与
  daemon 两条路径并断言行数一致。修的是 **warp-fusion#140 B11**（batch 下中间窗 → 下游
  规则静默 0 行）。要求 wp-reactor ≥ 2.10.1 / warp-fusion ≥ 0.12.5。

### Added

- **`core/alert_lifecycle/` — 告警恢复（`resolve`）端到端冒烟**：30s 固定桶的 CPU 高位规则
  （`on event { m.cpu | avg >= 80 }` + `resolve after 30s hysteresis 10%`），手工事件 batch
  回放后断言输出恰好一条 firing + 一条 resolved，并校验 `__wfu_status` /
  `__wfu_episode_id` / `__wfu_episode_start_time` / `__wfu_episode_end_time` 与
  yield 侧 `@__wfu_*` 引用。提供 `./smoke.sh`（batch）/ `./test_run.sh`（daemon file source
  回放 + 停机 flush）/ `./run.sh`（一键）。需要支持 `resolve` 的引擎（wp-reactor ≥ 2.9.0 /
  warp-fusion ≥ 0.12.3）。

### Changed

- **`core/alert_lifecycle/smoke.sh` 新增「EOS 不伪造恢复」场景**：
  `test/events_never_recover.ndjson` + `test/wfusion.batch.never_recover.toml` 回放“一直命中、
  输入结束”的数据，断言不产出任何 resolved——关闭不等于恢复，收尾不得补一条假恢复
  （对应 wp-reactor 2.8.1 语义修正）。
- **`core/alert_lifecycle` 对齐 `emit once` 与 firing 生命周期字段**：用例规则显式写
  `emit once`（默认值），场景 B 的期望从“3 条 firing”改为“**1 条 firing**”——
  稳态不再每窗刷告警；`smoke.sh` / `test_run.sh` 同时断言 firing 与 resolved
  携带同一个 `__wfu_episode_id`，且只有 resolved 带 `__wfu_episode_end_time`。
  要求 wp-reactor ≥ 2.9.0 / warp-fusion ≥ 0.12.3。

## [2026-11-05]

### Added

- **`file_rolling/` — 文件 sink 容量滚动 / 历史归档压缩示例**：覆盖 `wfusion ≥ 0.11.0-alpha`
  新增的 `max_size` / `max_rolls` / `roll_compress`（warp-fusion#127）。最小拓扑
  （`file_src` → `brute_force_alert` 规则 → 一个滚动 connector），`./run.sh` 连续 4 次
  batch 写入模拟持续写盘，逐步断言「首次写 → `.1.gz` → `.2.gz` → 不超过 `max_rolls`」，
  并用 `gzip -t` + 逐归档解压校验每个 `.gz` 都是独立完整的 3 条记录；README 附
  参数表、`protocol = "txt"` / `allow_override` 约束与切 zip/none 的方式。

## [2026-09-07]

### Added

- **`baseline` — 在线行为基线 step1（数据生产）+ S2-M3a（全局周期基线供给通道）**：
  `baseline_producer`（stats + 新聚合 `sumsq`）产 BaselineRecord 落文件，`smoke.sh`
  四步 lint/gen/batch/对拍；`run_m3a.sh` 用 knowdb CSV（provider 静态窗
  `baseline_ref`）+ `baseline_detect`（on each + snapshot join + where 越界过滤）
  闭环全局周期基线供给判定（受控 5 条线路，5号线 9× 唯一告警）。
- **`baseline` 长跑验证（`run_long.sh`）**：daemon + TCP 注入 + 事件时间每轮
  +120s 前移，15s 窗 producer（`models/rules-long/`）观察窗推进与内存平台；
  实测 3 轮 30→60→90 条单调增长、ps rss 平台 Δ<1MB。

## [2026-09-05]

### Added

- **`nginx_log_stats/` — Nginx access 日志统计分析示例**：自包含 case，两条运行路径：
  `./smoke.sh`（batch 确定性验证：lint → wfgen gen → wfusion batch → 304 行输出断言）与
  `./run.sh`（持续运行：wfusion daemon TCP :9800 + wfgen stream 实时注入，输出实时追加
  `data/alerts/nginx.ndjson`，75s 实测 212 行且持续增长）。规则：`nginx_status_stats`
  （`stats<5s:fixed>` 按状态码分组，桶关闭输出请求量/独立客户端/5xx，看板实时可见）与 `nginx_5xx_surge`
  （同源 IP 1m 内 5xx≥3）。配套 `./view.sh` + `view/index.html`：零依赖实时看板直接读引擎输出文件、
  每 3s 自动刷新——实时访问统计（状态码分布/每桶请求时间线/分桶表，随 5s 桶增长）与
  5xx 突发检测列表实时更新。实现备注：字段用 `http_status: chars`（数字注入会以浮点存储，events 子句
  数值比较与 stats 分组在该形态下有引擎差异；`status` 名保留）。

## [2026-09-03]

### Added

- **`performance/common_rules_100` — 100 条常见 SOC 检测规则性能 case**：真实语义规则负载
  （非 rule_scale_test 的合成网格）——爆破/扫描/横移/外传/C2/DGA/Web 攻击/被控主机 8 类主题 100 条
  （`scripts/gen_rules.py` 从语义规格表生成 7 个文件：auth 15/scan 15/c2_exfil 18/dns 15/
  proxy 12/host_rich 18/correlate 7），`scripts/gen_events.py`（seed=42）正常底噪 + 攻击会话
  触发对齐。实测（200k 事件，mac mini M4 24G）：**EPS 132k、RSS 314MB、emitted 30.3 万、
  70/100 规则触发、驱逐 0**。

### Removed

- **`performance/eps_throughput`（吞吐压测冒烟 case）**：规则集（6 条：global_throughput /
  per_sip_instances / denied_probe / login_brute / traffic_sum / accu_tracker）与数据模式
  （burst/sustain/distinct）是 `eps_throughput_obj`（20 条规则超集，含同名前 6 条）的真子集；
  吞吐权威口径由 `nexmark_pk` / `rule_scale_test` 取代，README 自标「历史数据待复测」。删除归档于
  git 历史。
- **`performance/eps_throughput_obj`（object 字段 + 20 规则回归 case）**：历史定位为
  wp-reactor#18（object 大批次被窗口内存驱逐静默丢弃）的复现/回归场景（fork 自
  eps_throughput，run.sh 自述「与 eps_throughput 相同，但带 object 字段」）。#18 修复
  （内容记账，wp-reactor 228f441）合入后：① 驱逐回归已由 `rule_scale_test` run.sh 内置门禁
  （`in memory eviction` = 0 且 conn emitted > 0，数据同样带 object）每日守护；② `validate.sh`
  A/B 需修复前 v0.4.0 二进制，仅剩考古价值；③ 富类型/函数/seq 覆盖网格的正确性由引擎单测
  与 warp-fusion e2e（datagen 对拍）承担，obj 并非类型守护场景。删除归档于 git 历史；
  rule_scale_test README 历史对照备注同步标注场景已归档。

### Changed

- **`performance/qradar_pk` → `performance/rule_scale_test` 目录更名**：case 定位改为
  「合成大规则集规模测试」（376 规则高压吞吐 + 规则家族成本二分 + #18 object 驱逐门禁），
  不再以第三方对标对象命名；README/run.sh/diag.sh/conf/scripts 的 case 名与 token
  （含共享 `diag_analyze.py` / `diag_mem_analyze.py` 的 `who` 解析，改走显式 `CASE_NAME`）
  同步更新。历史 PK_REPORT 等归档正文保留 QRadar EP 对标记录。
- **吞吐/规则路径回归职责**（随上述两场景删除收口）：日常吞吐与规则路径回归统一走
  `rule_scale_test` run.sh（含 #18 object 驱逐门禁）与 `nexmark_pk`（bench/diag/verify）；object
  大批次驱逐的专项轻量复现可在 rule_scale_test 50000 事件档快速验证。

## [2026-08-30]

### Added

- **nexmark_pk `bench.sh` mix 参数——全部规则同跑**：`./bench.sh mix replay <total>` 把 21 个查询（23 条规则，不含 q6）**同时**加载进一个 daemon 混跑，输出一行合并吞吐（与 `all` 逐个单规则相对）。规则集用 symlink 清单（`data/mix_rules/`）加载以排除 q6（混跑里 q6 会门控整个跑批）；stream feed 的 `--wfl` 同步传全部查询文件；`--verify` 对 mix 跳过（多规则同跑 EMIT 不能与 oracle 单规则对拍，正确性走 verify_daemon.sh）。依赖 wp-reactor 2.0.10 的 **join 索引多 key 支持**：30M 从冻结（ingest 卡 ~1.5M）到 105s / EPS 763K / clean；1m EPS 211K → 1.27M（6×）。
- **nexmark_pk 结果归档 mix 分节**：`docs/BENCH_RESULTS.md` 新增 2026-08-30 mix 数据（1m/10m/30m：EPS 1.27M / 938K / 707,729，全 clean）+ **调和模型验证** `1/mix = Σ(1/solo_i) − (N−1)·P`（P≈35ns 共享管线成本）——由 `all` 单跑预测 30M ≈ 763K，与实测 762,800 吻合。

### Removed

- **nexmark_pk `verify_file.sh`（batch 文件源路径）**：验证脚本收敛——batch 文件源路径并入 daemon 路径，`verify_daemon.sh` 成为唯一全深度（L1+L2+L3）验证入口；配套删除其专属配置 `conf/wfusion_file.toml`，README/docs/scripts 引用同步（含 warp-fusion `wfgen verify-nexmark` 注释）。

### Changed

- **nexmark_pk `bench.sh`**：query 参数支持 `mix`（q1..q22|all|mix）；`all` 与 `mix` 语义在用法、报错信息与 README §1 明确区分——`all` = 每个查询独立 daemon 逐个单规则跑，`mix` = 全部规则争同一引擎（共享 parse/rule 并行度，规则间资源竞争真实可见）。

## [2026-08-24]

### Added

- **nexmark_pk `diag.sh` — 性能墙定位脚本**：把引擎内置的性能诊断模式（perf-diag，见 `wp-reactor/docs/design/perf-diag-mode-design.md`）接进 nexmark_pk。`./diag.sh [q1..q22|all] [1m|10m|30m]` 驱动 `floor → rules → full` 三档墙梯（单 daemon 不重启，哨兵驱动自切换），输出 `data/diag_<q>_<total>.txt`：每档 EPS/耗时/每事件 ns/**增量成本**/**CPU%**/RSS + 墙判定 + 健康校验。与 `bench.sh` 分工：bench 回答「吞吐是多少」，diag 回答「墙在哪一段」。
- **nexmark_pk `conf/perf-diag-wall.toml`**：三档墙梯配置（与 `conf/perf-diag.toml` 的无档配置分工：后者仅供 bench.sh 拿哨兵精确 EPS 口径）。
- **CPU%/RSS 按档归属**：采样带 epoch 纳秒时间戳，与哨兵四元组的 `[start_ns, emit_ns]` 区间对齐切分——补上了 `wfgen perf-diag` 墙表尚未提供的 CPU%/RSS 列，使方法论 §2.4 的**忙墙/等墙判别**（CPU 占核比 >50% = 忙墙、<15% = 等/供给墙）可自动化。
- **`WARMUP=1` 预热档**：墙梯在单 daemon 内顺序跑，首档独自承担窗口冷分配/page fault。实测 q1 10m 不预热时 `floor`(21.2M) 反而慢于 `rules`(26.6M) 25%（偏差大于信号）；预热后 `floor` 升到 31.8M、墙梯恢复单调。脚本在出现负增量时报警并提示该选项。
- **首批实测墙表（M3 Max 12 核，N=10M，`WARMUP=1`）**：q1（无状态投影）floor 31.8M → rules 33.0M（−1.2ns，噪声内 = 规则成本≈0）→ full 18.8M（**+22.9ns = 输出墙 43%**，CPU 53% 占用 = 忙墙）；q5（滑窗 top-N）floor 31.7M → rules 939k（**+1032.8ns = 规则墙 95%**，CPU 仅 9% = 等/供给墙）→ full 918k（输出墙 2.3%）。两次独立运行的 `floor` 一致（31.7/31.8M），可作口径自校验。

### Fixed

- **诊断口径守卫（由实测假象驱动）**：初版 `diag.sh` 在缺 `data/bench_10m_v5.frames` 时自动复用 `bench_10m_v6.frames`，旧版本帧的 Arrow schema 与当前 `nexmark.wfs` 不符（person 缺 `creditCard`、bid 缺 `channel_id`、多 `wp_src_ip`）→ window actor `schema mismatch` **整批丢弃**、只剩哨兵被处理 → 三档全报 ~50M EPS 假象。修正：**不再跨 `DATA_VER` 自动复用帧**（只列出候选，需显式 `FRAMES=`），并强制校验 `appended = N × 档数`，不追平即判失败并给出根因（含日志中的 schema mismatch 计数）。
- **脚本内嵌 Python 全部抽离（脚本里生成脚本问题）**：nexmark_pk `bench.sh`/`diag.sh` 与 qradar_pk `run.sh`/`diag.sh` 曾把 10 余处度量逻辑用 heredoc 内嵌在 bash（comma/采样器/引擎游标/哨兵汇总/正确性摘要/分析器）——无法单独测试、改一行要重跑整个基准。现已抽成**共享库** `performance/scripts/bench_lib.py`（子命令分派，可单独验证）+ `performance/scripts/diag_analyze.py`（墙表/墙判定/健康分析，输入走环境变量），四个 shell 脚本只做流程编排、零内嵌。顺带修掉两个抽离时引入的回归：CSV 流名 `split()` 不拆逗号导致 `append_total` 恒为 0；`now` 秒/纳秒口径不统一导致 EPS 数量级错误（统一为 epoch 纳秒，`diff-ns`/`eps` 配套）。
- **qradar_pk 家族档修复（reload Blocked 污染，结论修正）**：家族档原用「全量启动 + `runtime.rules` 热 reload 切子集」——但子集引用窗口 < 全量时 reload 必 Blocked（`hot_reload/topology.rs`：编译后 schema 集合有移除 → requires restart），实际跑全量 450 规则，**所有家族测出同一个 ~31k 的「全量墙」**（早期「所有 match 家族等成本、规则数无关、chain 每规则最贵」的错误结论即由此而来）。修复：**每家族独立 daemon 会话启动即加载子集**（`data/diag_rules_<fam>.wfl`，无 reload）。修正后的真实结论：**`c`（conn count）家族 125 条 +8.8µs/事件是绝对主墙，`g`（guard）45 条 +3.9µs 第二**，前 4 大家族（c/g/dist/avg）占 450 规则总成本一半；**删规则有效**（删 c 家族省 ~27%）；`chain` 并不贵（强 action 绑定过滤触发率低）。
- **qradar_pk 删 74 条 `c_pad_*` 凑数补齐规则（450 → 376，规则墙 −18%）**：修复后的家族档
  定位出 `c`（conn count）家族 125 条里 74 条是无 guard 的冗余 conn count（阈值 5/7/9/11…
  与正式 `c_sip_3/8/20` 重叠，纯凑数、贡献 c 家族近半成本）。已从 `gen_rules.py` 移除，规则集
  450 → **376**、c 家族 125 → **51** 条——全量规则墙 31,800 → **26,049 ns/事件（−18%）**，
  EPS 31.4k → **38.4k（+22%）**，语义零损失；run.sh #18 门禁（200k）EPS 25.1k → 30.6k，OK。
  删除后的规则集变更为：300（历史基线）+ 76 新增 − 74 补齐。
- **输出墙消失（055d330 引擎更新后）**：qradar 三档墙梯 `full` 档从 43.6µs（输出墙 +11.8k = 27%）降到 31.2µs（输出墙 ≈0）——输出链成本已被引擎 emit 路径优化吸收，墙梯现为纯规则墙（100%）。

## [2026-08-17]

### Changed

- **场景重命名**：`performance/eps_throughput_rules100` → **`performance/qradar_pk`**（对标 QRadar Event Processor PK 负载）；`performance/flink_pk` 删除（其对比数据已并入 qradar_pk README 的行业定位表）。
- **qradar_pk — 规则 300 → 450**（对标 IBM QRadar Event Processor 认证负载 **451 条规则 / 80k EPS**）：`scripts/gen_rules.py` 目标从 300 改为 450，新增约 150 条真实规则——conn action 过滤计数、更高阈值、聚合/guard/distinct 网格扩展，auth/dns/proxy/firewall/file 各源深化，6 条多事件 + 2 条序列；`count` 补齐降至 74。
- **qradar_pk — 450 规则实测**（release，**200k 事件口径**，M3 Max，连续 3 轮）：**EPS ~96.7k（95.8-98.0k）、RSS ~2.24GB、驱逐告警 0、emitted ~242.8 万（~293/450 规则触发）**——超出 QRadar 认证上限 80k，单进程 @ 有效并行 6-9 核，每核效率约 QRadar 虚拟版（56-80 核）的 **8-13×**（1M 稳态见下 Added）。
- **qradar_pk 配置**：`parse_parallelism` / `rule_parallelism` 10；`conn_events max_window_bytes` 256MB → **1GB**（200k 下窗口深内容含 parsed-event 足迹约 490MB，防止 #18 有损驱逐使 close 路径归零）；默认 sink 改 **blackhole**（对齐 Flink Nexmark discarding 口径，只测处理吞吐不落盘）。
- **qradar_pk README**：记录 450 规则类别表、实测结果、行业定位（与 QRadar 80k @ 451 规则、Flink、自研 nexmark 的同维度对比），300 规则历史数据标注保留。
- **nexmark_pk `bench.sh`**：查询参数扩展至 q3/q9，新增 `WARMUP=1` 首跑剔除（stash 重建后首跑系统性偏低，须剔除）。
- **nexmark_pk 基准配置（2026-08-17，P0-②）**：`parse_buffer_bytes` 4GB → **2GB**——记账单位从 `get_array_memory_size`（IPC 解码结构性高估 ~10×）改 `content_bytes`（≈ wire）后，2GB ≈ 288 槽为甜点（q1 7.58M / q2 7.23M），4GB 过度缓冲退化（~5.9M）；默认配置 128MB ≈ 18 槽（旧默认之上小幅提升，RSS 仍 ~6GB）。
- **nexmark_pk 报告（2026-08-17 全量重跑）**：`PK_REPORT_MAC.md`/`.html` 更新为 100m / 4 连接 / 2GB content 口径——**7/7 全胜**（vs OSS 3.5-261× / vs VVR 1.0-30×）：Q1 7.55M、Q3 由落后 0.72× 反超 2.4×、Q9 261×/30×、q2 EMIT=747,816 逐位一致；标注 append_total 口径与默认配置（128MB）RSS 对照。
- **nexmark_pk README**：测量纪律新增 RSS 口径条目（引用 RSS 须标注 `parse_buffer_bytes`，旧“100M 6.8GB”数字不直接对等）；feed=cont 改 `shard-frames` 4 分片 + `send-arrow --shard-files` 注入；正确性侧证（100M：q2=747,816、q9=6,000,000）；清除历史（q5 排查工具、stash 首跑记录）。
- **qradar_pk 长跑配置（2026-08-17）**：`conn_events max_window_bytes` 1GB → **4GB**、`max_total_bytes` 2GB → **8GB**——1M 长跑下 conn 窗口深内容 ~2.5GB+（200k 的 5×），1GB 触发 38 条有损驱逐（#18 门禁失败），4GB 后驱逐 0（nexmark 经验：窗口 cap 须与数据量匹配）。

### Added

- **qradar_pk 1M 稳态实测（2026-08-17 晚，当前二进制）**：**EPS 150-162k（三轮 150.4/156.0/162.4k）/ RSS ~6.7GB / 驱逐 0 / emitted 1000 万+ / 371 规则触发**——1M 事件 + 窗口 4GB + CHUNK=10000 的稳态口径（总量 ×5 消除固定开销稀释），超出 QRadar EP 认证上限（80k @ 451 规则）约 2×，每核效率 17-27k EPS/核约为 QRadar 虚拟版的 **12-27×**。
- **qradar_pk 测试报告**：新增 `PK_REPORT_MAC.md` + `PK_REPORT_MAC.html`（1M 稳态参数矩阵、窗口 4GB 驱逐修复、行业定位、诚实边界）；README 顶部引用报告（与 nexmark_pk 的报告结构对称）。

### Removed

- **qradar_pk `validate.sh`**：旧 300 规则指标汇总脚本，被 `run.sh` 内置的 #18 门禁（驱逐告警 + `emitted_total` 计数）取代。

### Chore

- **`.gitignore`**：忽略 `qradar_pk/ab_results/`（benchmark 告警/日志产物）与 `topology_1/`（旧拓扑副本）。
