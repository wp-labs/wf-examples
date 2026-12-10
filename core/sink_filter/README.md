# sink_filter — firing / resolved 在投递层分流

演示怎么把**同一条规则**产出的 `firing` 与 `resolved` 送到不同的出口（告警事实表 /
恢复通知），而不需要：

- 再配一条"反向规则"（会得到两个告警身份、两套配置、两份通知）；
- 让规则多个 `yield`（会让同一个检测状态机产生多个输出身份）；
- 在消费侧按 `__wfu_status` 再分流。

分流发生在**投递层**：规则仍然只有一个 `yield`，sink 上配 `filter` 决定每条记录去不去。

## 覆盖内容

- `[[sink_group.sinks]]` 的 `filter` / `filter_expect`
  - `filter`：过滤表达式**文件路径**（相对 work-dir 或绝对路径），启动期解析一次
  - `filter_expect`：`true`（默认）匹配才投递，`false` 取反
- **求值顺序**：`filter` → `fields` 投影 → `wf_meta_disable` → 发送
  - 所以可以按 `__wfu_status` 路由，即使该 sink 的 `fields` 并不输出它
- **配置错误 = 启动失败**：文件缺失 / 为空 / 语法错误 / 空字符串都会让 bootstrap
  直接失败，不会静默降级成"投递全部"

## 运行

```bash
./run.sh        # 一键
./smoke.sh      # 仅 batch 回放（确定性）
# 指定二进制：WFUSION=/path/to/wfusion ./run.sh
```

要求 `wfusion` 支持 sink filter（`wp-reactor >= 2.15.1` / `warp-fusion >= 0.18.1-alpha`）。
本用例的 `.cond` 带注释块，旧版本会因为“只吃裸表达式”而启动失败。

本用例是**纯 batch**：分流发生在投递层，与 source 形态无关，file source 回放即可覆盖。

## 配置

一个窗口，三个 sink（`topology/sinks/business.d/split.toml`）：

| sink | filter | filter_expect | 输出 | 用途 |
|---|---|---|---|---|
| `firing_lane` | `filters/firing.cond` | `true` | `firing.ndjson` | 告警事实表；额外配 `fields = ["host"]` |
| `resolved_lane` | `filters/resolved.cond` | `true` | `resolved.ndjson` | 恢复通知；保留完整字段 |
| `not_resolved_lane` | `filters/resolved.cond` | `false` | `not_resolved.ndjson` | 演示取反：收"非 resolved" |

```text
# filters/firing.cond
$__wfu_status == chars(firing)

# filters/resolved.cond
$__wfu_status == chars(resolved)
```

两份文件都带注释头（整行 `#` / `//`），既是说明也是回归：注释支持坏掉的话这个
用例会直接启动失败。

## 断言（smoke.sh）

| # | 断言 | 意义 |
|---|---|---|
| 1 | `firing.ndjson` 恰好 1 行，且**不含** `status` / `__wfu_status` | sink 配了 `fields = ["host"]`，输出被裁到只剩 host —— 仍能按 `__wfu_status` 分流，证明 filter 在投影**之前**求值 |
| 2 | `resolved.ndjson` 恰好 1 行，带 `__wfu_status=resolved` + `close_reason=timeout` + 16 hex `episode_id` | 恢复事件单独成流，字段完整可读 |
| 3 | `not_resolved.ndjson` 恰好 1 行，且 `__wfu_status=firing` | 同一份 `.cond` + `filter_expect=false` 取反生效 |
| 4 | 出口 2、3 的 `__wfu_episode_id` 相同 | 两个出口看到的是同一个告警身份，没有重复开 episode |
| 5 | `default.ndjson` 为空 | 业务路由命中，没有掉到 infra 兜底 |
| 6 | 缺 filter 文件时 `batch` **非零退出**，且错误信息指认路径 | 配置错误不会被静默吞掉 |

场景 6 用独立的 `topology/sinks_broken/`（`filter = "filters/does_not_exist.cond"`）
+ `test/wfusion.batch.missing_filter.toml`，不复用主拓扑，避免测试期间改动 fixture。

## 两个容易踩的点

1. **`.cond` 里只能写「整行」注释**。`#` 或 `//` 开头的整行（允许前导空白）与空行
   会被忽略；但**行内尾注释不支持**（`$x == chars(a)  # why` 会报
   `unexpected trailing input`）—— 因为 `#` 可能是字面量的一部分（`chars(#tag)`），
   解析器不猜边界。
2. **`filter` 的相对路径按 work-dir 解析**，不是按 `sinks/` 目录。本用例
   `--work-dir .`，所以 `filters/firing.cond` 指向 `<case>/filters/firing.cond`。

## 与 `meta_disable` 的关系

`wf_meta_disable` 是 **group 级**的，`filter` 是 **sink 级**的。如果某个出口要
保留 `__wfu_status` / `__wfu_close_reason` 让下游读，而另一个出口要全部关掉，需要
拆成两个 `sink_group`（同一个 window 可以匹配多个 group）。本用例三个 sink 同属一个
group、共享默认的（空）屏蔽列表，因此都能读到这些字段。

## 相关文档

- 配置手册：`warp-fusion/docs/useage/config/sink.md` §「按记录分流（filter）」
- 设计：`wp-reactor/docs/design/alert-lifecycle-design.md` §16.6（B9）
- 生命周期本身（firing → resolved）：`../alert_lifecycle/`
