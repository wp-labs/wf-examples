#!/usr/bin/env bash
# ===========================================================================
# alert_lifecycle — daemon 模式联调
# ===========================================================================
# 与 smoke.sh（batch 回放）互补：这里起 `wfusion daemon`，由 file source 回放
# test/events.ndjson，验证 daemon 路径同样产出 firing + resolved（含停机 flush）。
#
# 前置：wfusion 在 PATH（可用 WFUSION=/path 覆盖），且为支持 resolve 的版本
#       （wp-reactor >= 2.8.0 / warp-fusion >= 0.12.0）。
# ===========================================================================
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"

WFUSION_BIN="${WFUSION:-wfusion}"
OUT="data/alerts/lifecycle.ndjson"
LOG="data/logs/wfusion.log"
TIMEOUT="${TIMEOUT:-15}"

if ! command -v "$WFUSION_BIN" >/dev/null 2>&1; then
    echo "错误: 命令 '$WFUSION_BIN' 不在 PATH 中（可用 WFUSION=/path 覆盖）" >&2
    exit 1
fi

mkdir -p data/alerts data/logs
rm -f "$OUT" "$LOG"

cleanup() {
    if [ -n "${WFUSION_PID:-}" ] && kill -0 "$WFUSION_PID" 2>/dev/null; then
        kill "$WFUSION_PID" 2>/dev/null || true
        wait "$WFUSION_PID" 2>/dev/null || true
    fi
}
trap cleanup EXIT

# conf/wfusion.toml 同时启用了 tcp source（:9800）；避免端口被残留进程占用。
lsof -ti:9800 2>/dev/null | xargs kill 2>/dev/null || true

echo "1> wfusion daemon（file source 回放 test/events.ndjson）"
"$WFUSION_BIN" daemon --config conf/wfusion.toml --work-dir . >"$LOG" 2>&1 &
WFUSION_PID=$!

# 等输出出现（事件时间会推进 watermark 收口 bucket1 → resolved）。
elapsed=0
while [ "$elapsed" -lt "$TIMEOUT" ]; do
    if ! kill -0 "$WFUSION_PID" 2>/dev/null; then
        echo "ERROR: wfusion daemon 提前退出" >&2
        tail -n 80 "$LOG" >&2 || true
        exit 1
    fi
    if [ -f "$OUT" ] && [ "$(wc -l < "$OUT" | tr -d ' ')" -ge 2 ]; then
        break
    fi
    sleep 1
    elapsed=$((elapsed + 1))
done

echo "2> 停止 daemon（触发停机 flush）"
kill "$WFUSION_PID" 2>/dev/null || true
wait "$WFUSION_PID" 2>/dev/null || true
unset WFUSION_PID

fail() {
    echo "ERROR: $*" >&2
    echo "--- $OUT ---" >&2
    cat "$OUT" >&2 || true
    exit 1
}

[[ -s "$OUT" ]] || fail "没有告警输出: $OUT"

TOTAL=$(wc -l < "$OUT" | tr -d ' ')
[[ "$TOTAL" == "2" ]] || fail "期望 2 条记录（1 firing + 1 resolved），实际 $TOTAL"

grep -q '"__wfu_status":"resolved"' "$OUT" || fail "缺少 resolved 记录"
grep -q '"__wfu_status":"firing"' "$OUT" || fail "缺少 firing 记录（应带 __wfu_status=firing）"
grep -Eq '"__wfu_episode_id":"[0-9a-f]{16}"' "$OUT" || fail "episode_id 必须是 16 hex"
grep -q '"status":"resolved"' "$OUT" || fail "resolved 的 yield 字段 status 不是 resolved"
grep -q '"status":"firing"' "$OUT" || fail "firing 的 yield 字段 status 不是 firing"

# firing / resolved 共用同一 episode_id；只有 resolved 带 endsAt。
IDS=$(grep -o '"__wfu_episode_id":"[0-9a-f]\{16\}"' "$OUT" | sort -u | wc -l | tr -d ' ')
[[ "$IDS" == "1" ]] || fail "firing 与 resolved 必须是同一个 episode_id（实际 ${IDS} 个）"
ENDS=$(grep -c '__wfu_episode_end_time' "$OUT" | tr -d ' ')
[[ "$ENDS" == "1" ]] || fail "只有 resolved 行可以带 __wfu_episode_end_time（实际 ${ENDS} 行）"

grep -q '"__wfu_episode_start_time":"2023-11-14T22:13:30.000Z"' "$OUT" \
    || fail "episode_start 应为 2023-11-14T22:13:30.000Z"
grep -q '"__wfu_episode_end_time":"2023-11-14T22:14:00.000Z"' "$OUT" \
    || fail "episode_end 应为 2023-11-14T22:14:00.000Z"

echo "3> 验证通过：daemon 路径 firing + resolved 生命周期记录（同一 episode）"
cat "$OUT"
