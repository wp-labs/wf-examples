#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"

WFUSION="${WFUSION:-wfusion}"
OUT_DIR="data/out_dat"
ALERTS="$OUT_DIR/alerts.ndjson"

if ! command -v "$WFUSION" >/dev/null 2>&1; then
    echo "ERROR: wfusion not found (需 0.11.0-alpha 及以上；可用 WFUSION=/path/to/wfusion 指定)" >&2
    exit 1
fi

mkdir -p data "$OUT_DIR"
rm -f "$OUT_DIR"/alerts.ndjson* data/wfusion.run*.log

# 输入：3 个源 IP 各 3 次失败登录 → 每次运行产出 3 条告警（≈1.3KB）
cat > data/in.ndjson <<'EOF'
{"_stream":"auth","sip":"10.0.0.11","user":"bob","action":"failed","event_time":"2026-01-01T00:00:01Z"}
{"_stream":"auth","sip":"10.0.0.11","user":"bob","action":"failed","event_time":"2026-01-01T00:00:02Z"}
{"_stream":"auth","sip":"10.0.0.11","user":"bob","action":"failed","event_time":"2026-01-01T00:00:03Z"}
{"_stream":"auth","sip":"10.0.0.12","user":"amy","action":"failed","event_time":"2026-01-01T00:00:01Z"}
{"_stream":"auth","sip":"10.0.0.12","user":"amy","action":"failed","event_time":"2026-01-01T00:00:02Z"}
{"_stream":"auth","sip":"10.0.0.12","user":"amy","action":"failed","event_time":"2026-01-01T00:00:03Z"}
{"_stream":"auth","sip":"10.0.0.13","user":"carl","action":"failed","event_time":"2026-01-01T00:00:01Z"}
{"_stream":"auth","sip":"10.0.0.13","user":"carl","action":"failed","event_time":"2026-01-01T00:00:02Z"}
{"_stream":"auth","sip":"10.0.0.13","user":"carl","action":"failed","event_time":"2026-01-01T00:00:03Z"}
EOF

list_outputs() {
    ls -l "$OUT_DIR" | awk 'NR > 1 { printf "    %6sB  %s\n", $5, $9 }'
}

# 每次 batch = 一次引擎写入：向 alerts.ndjson 追加约 1.3KB。
# mock 持续写入而不依赖长跑：连续 4 次即可覆盖「首次写 → 滚动 → 移位 → 保留上限」。
for i in 1 2 3 4; do
    echo "run $i> wfusion batch --config conf/wfusion.toml --work-dir ."
    if ! "$WFUSION" batch --config conf/wfusion.toml --work-dir . > "data/wfusion.run$i.log" 2>&1; then
        echo "ERROR: run $i failed:" >&2
        tail -5 "data/wfusion.run$i.log" >&2
        exit 1
    fi
    list_outputs

    case "$i" in
        1)
            [[ -s "$ALERTS" ]] || { echo "ERROR: run 1 应生成非空 $ALERTS" >&2; exit 1; }
            [[ ! -e "$ALERTS.1.gz" ]] || { echo "ERROR: run 1 未达 max_size, 不应滚动" >&2; exit 1; }
            ;;
        2)
            [[ -s "$ALERTS.1.gz" ]] || { echo "ERROR: run 2 应滚动出 $ALERTS.1.gz" >&2; exit 1; }
            ;;
        3)
            [[ -s "$ALERTS.2.gz" ]] || { echo "ERROR: run 3 应移位出 $ALERTS.2.gz" >&2; exit 1; }
            ;;
        4)
            [[ ! -e "$ALERTS.3.gz" ]] || { echo "ERROR: max_rolls=2, 不应出现 $ALERTS.3.gz" >&2; exit 1; }
            ;;
    esac
done

echo
echo "verify> 每个归档都是独立可解压的完整 gzip 流"
for f in "$ALERTS".*.gz; do
    gzip -t "$f"
    lines="$(gunzip -c "$f" | wc -l | tr -d ' ')"
    if [[ "$lines" != "3" ]]; then
        echo "ERROR: $(basename "$f") 期望 3 条记录, 实际 $lines" >&2
        exit 1
    fi
    echo "    $(basename "$f"): $lines records, gzip ok"
done

current="$(wc -l < "$ALERTS" | tr -d ' ')"
if [[ "$current" != "3" ]]; then
    echo "ERROR: 活动文件期望 3 条记录, 实际 $current" >&2
    exit 1
fi

echo
echo "OK> 4 次写入: 活动文件 3 条 + .1.gz/.2.gz 各 3 条（最旧的已被 max_rolls 淘汰）"
