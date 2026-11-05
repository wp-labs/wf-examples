# file_rolling — 文件 sink 容量滚动 / 历史归档压缩示例

> `wfusion` 0.11.0-alpha 起，`type = "file"` 的 sink 可以按容量滚动、限制历史文件个数，
> 并把历史文件压缩归档（[warp-fusion#127](https://github.com/wp-labs/warp-fusion/issues/127)）。
> 本 case 用最小拓扑把这三件事跑通并断言产物。

## 快速开始

```bash
cd file_rolling
./run.sh
```

前置：`wfusion` 在 PATH 且版本 ≥ `0.11.0-alpha`（可用 `WFUSION=/path/to/wfusion ./run.sh` 指定）。
不需要 wfgen / 外部服务，整轮 4 次 batch 回放，秒级完成。

可选自检：`wfadm check --work-root .`（配置 / sources / connectors / sinks / rules / schemas 全绿）。

## 做了什么

拓扑只有一条链路：

```
data/in.ndjson ──file_src──▶ auth_events 窗 ──brute_force_alert──▶ file_alerts 窗
                                                                       │
                                                        sink_group: alerts_out
                                                                       │
                                          connector: file_rolling (max_size / max_rolls / roll_compress)
                                                                       │
                                                       data/out_dat/alerts.ndjson*
```

- 规则 `brute_force_alert`：同一 `sip` 1 分钟内 3 次登录失败 → 1 条告警。
- 输入 3 个源 IP × 3 次失败 → **每次运行追加 3 条告警（≈1.3KB）**。
- connector 配置：`max_size = "2KB"`、`max_rolls = 2`、`roll_compress = "gzip"`。

## 为什么跑 4 次

滚动检查发生在**每次落盘写入之前**，一次 `wfusion batch` 就是一次写入（约 1.3KB，小于 2KB）。
连续跑 4 次即可覆盖完整生命周期，无需长跑：

| 运行 | `data/out_dat/` 产物 | 说明 |
|---|---|---|
| 1 | `alerts.ndjson` | 1.3KB < 2KB，不滚动 |
| 2 | `+ alerts.ndjson.1.gz` | 本次写入会超上限 → 先把旧文件归档为 `.1.gz` |
| 3 | `+ alerts.ndjson.2.gz` | `.1` 右移成 `.2`（`.1` 永远是最新归档） |
| 4 | 仍只有 `.1.gz` / `.2.gz` | `max_rolls = 2`，最旧的被删除，不会出现 `.3.gz` |

`run.sh` 每一步都断言文件集合，最后再用 `gzip -t` 检查归档完整性，并确认每个归档
独立解压后都是完整的 3 条记录（压缩在滚动时收尾编码流，所以每个文件都能单独解压）。

> 生产环境是 daemon 持续写入，滚动按写入批次自动发生；batch 回放一次写出整批数据，
> 因此这里用「多次运行」来模拟多次写入。单批本身超过 `max_size` 时，该文件会先超过上限
> 一次，下一批写入时再滚动。

## 关键配置

`topology/sinks/connectors/sink.d/01-file_rolling.toml`：

```toml
[[connectors]]
id = "file_rolling"
type = "file"
allow_override = ["base", "file", "max_size", "max_rolls", "roll_compress"]

[connectors.params]
base = "./data/out_dat"
file = "alerts.ndjson"
fmt = "json"
max_size = "2KB"        # 单文件上限；支持 10MB / 1GiB 写法，0 = 不滚动
max_rolls = 2           # 保留历史文件个数（默认 3）；0 = 滚动时直接丢弃
roll_compress = "gzip"  # none | gzip | zip（true 等价 gzip）；默认 none
```

| 参数 | 说明 | 默认 |
|------|------|------|
| `max_size` | 单文件容量上限，支持 `10MB` / `2KB` / `1GiB` 写法，也接受整数字节数；`0` 表示不限制 | `0` |
| `max_rolls` | 保留的历史文件个数（上限 1024）；`0` 表示滚动时丢弃旧文件 | `3` |
| `roll_compress` | 历史文件压缩格式：`none` / `gzip` / `zip`（`true` 等价 `gzip`） | `none` |

约束：

- 只支持文本协议（`protocol = "txt"`，默认；`file_json_sink` / `file_kv_sink` /
  `file_proto_sink` / `file_proto_text_sink` / `file_raw_sink` 都属于这一类）；
  `protocol = "arrow"` 搭配滚动参数会在启动校验时报错。
- 在 `[sink_group.sinks.params]` 里覆盖这些参数时，connector 的 `allow_override` 必须包含对应字段。
- `roll_compress` 非 `none` 时必须同时配置 `max_size > 0`，否则启动即报错。
- 压缩失败不会丢数据：自动回退为不压缩归档（`alerts.ndjson.1`）。

## 换种归档格式

改 `topology/sinks/connectors/sink.d/01-file_rolling.toml` 一行即可：

```toml
roll_compress = "zip"   # 归档名变为 alerts.ndjson.1.zip / .2.zip
roll_compress = "none"  # 不压缩：alerts.ndjson.1 / .2
```

`run.sh` 的断言里带了 `.gz` 后缀，换格式后需同步调整 `*.gz` 相关判断。

## 目录导览

| 路径 | 内容 |
|---|---|
| `conf/wfusion.toml` | batch 运行配置（sinks / sources / windows / runtime） |
| `models/schemas/auth.wfs` | `auth_events`（事件窗）与 `file_alerts`（输出窗） |
| `models/windows.toml` | 窗口默认值与按窗覆盖 |
| `models/rules/brute_force.wfl` | 3 次失败登录触发告警的规则 |
| `topology/sources/ingest.toml` | `file_src` 回放 `data/in.ndjson` |
| `topology/sinks/connectors/sink.d/01-file_rolling.toml` | **滚动 connector 定义** |
| `topology/sinks/business.d/alerts.toml` | `file_alerts` → `alerts.ndjson` |
| `topology/sinks/infra.d/*.toml` | 兜底 / 错误 sink（复用同一个滚动 connector） |
| `run.sh` | 4 次写入 + 产物断言（`data/` 为运行产物，已 gitignore） |
