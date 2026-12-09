#!/usr/bin/env bash
# ===========================================================================
# emit_heartbeat — `emit every` 逐窗心跳 / 分档不降级 端到端冒烟
# ===========================================================================
# 单个确定性 batch 回放（test/events.ndjson，5s 固定桶，base=22:13:30Z）：
#
#   bucket 0: cpu 85 → fire(warning)
#   bucket 1: cpu 95 → escalate(critical)
#   bucket 2: cpu 85 → heartbeat(fire)，仍报 critical（latch，不降级）
#   bucket 3-5: cpu 50 → 回落 → resolved
#
# 期望 4 条记录，同一 __wfu_episode_id：
#   1) fire      warning  alert_value=85
#   2) escalate  critical prev=warning alert_value=95
#   3) fire      critical alert_value=95（心跳；score 是当前窗口 85）
#   4) resolve   critical alert_value=95
#
# 前置：wfusion 支持 `emit every` + severity（wp-reactor >= 2.9.0 / warp-fusion >= 0.12.0）。
# ===========================================================================
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"

export WFUSION="${WFUSION:-wfusion}"
OUT="data/alerts/heartbeat.ndjson"

if ! command -v "$WFUSION" >/dev/null 2>&1; then
    echo "错误: 命令 '$WFUSION' 不在 PATH 中（可用 WFUSION=/path 覆盖）" >&2
    exit 1
fi

mkdir -p data/alerts data/logs
rm -f "$OUT"

fail() {
    echo "ERROR: $*" >&2
    echo "--- $OUT ---" >&2
    cat "$OUT" >&2 || true
    exit 1
}

echo "1> wfusion batch replay（emit every：逐窗心跳 + 分档不降级）"
"$WFUSION" batch --config test/wfusion.batch.toml --work-dir .

[[ -s "$OUT" ]] || fail "没有告警输出: $OUT"

TOTAL=$(wc -l < "$OUT" | tr -d ' ')
[[ "$TOTAL" == "4" ]] || fail "期望 4 条记录（fire + escalate + heartbeat + resolved），实际 $TOTAL"

FIRING=$(grep -c '"__wfu_status":"firing"' "$OUT" || true)
RESOLVED=$(grep -c '"__wfu_status":"resolved"' "$OUT" || true)
[[ "$FIRING" == "3" ]] || fail "期望 3 条 firing（含心跳），实际 $FIRING"
[[ "$RESOLVED" == "1" ]] || fail "期望 1 条 resolved，实际 $RESOLVED"

FIRE_EVENTS=$(grep -c '"__wfu_alert_event":"fire"' "$OUT" || true)
ESCALATES=$(grep -c '"__wfu_alert_event":"escalate"' "$OUT" || true)
[[ "$FIRE_EVENTS" == "2" ]] || fail "期望 2 条 fire（首条 + 心跳），实际 $FIRE_EVENTS"
[[ "$ESCALATES" == "1" ]] || fail "期望 1 条 escalate，实际 $ESCALATES"
grep -q '"__wfu_alert_event":"resolve"' "$OUT" || fail "缺少 resolve 事件"

# 心跳仍报最高档：bucket 2（22:13:40）cpu=85，但 severity 必须是 critical。
HB=$(grep '"__wfu_fired_at":"2023-11-14T22:13:40.000Z"' "$OUT" || true)
[[ -n "$HB" ]] || fail "缺少 bucket 2 的心跳记录"
echo "$HB" | grep -q '"__wfu_severity":"critical"' || fail "心跳应保持 critical（不降级）"
echo "$HB" | grep -q '"__wfu_alert_event":"fire"' || fail "心跳的 alert_event 应为 fire"
echo "$HB" | grep -q '"__wfu_score":85' || fail "心跳的 score 应为当前窗口值 85"
echo "$HB" | grep -q '"__wfu_alert_value":95' || fail "心跳的告警得分应保持 episode 峰值 95"
echo "$HB" | grep -q '"__wfu_prev_severity"' && fail "心跳不应带 prev_severity"

# 升级事件带旧档。
ESC=$(grep '"__wfu_alert_event":"escalate"' "$OUT")
echo "$ESC" | grep -q '"__wfu_prev_severity":"warning"' || fail "升级事件应带 prev_severity=warning"

# 同一 episode 身份。
IDS=$(grep -o '"__wfu_episode_id":"[0-9a-f]\{16\}"' "$OUT" | sort -u | wc -l | tr -d ' ')
[[ "$IDS" == "1" ]] || fail "四条记录必须是同一个 episode_id（实际 ${IDS} 个）"

# 只有 resolved 带 end_time 且带最高档。
ESC_END=$(grep -c '__wfu_episode_end_time' "$OUT" || true)
[[ "$ESC_END" == "1" ]] || fail "只有 resolved 可以带 __wfu_episode_end_time（实际 ${ESC_END} 行）"
RESOLVED_LINE=$(grep '"__wfu_status":"resolved"' "$OUT")
echo "$RESOLVED_LINE" | grep -q '"__wfu_severity":"critical"' || fail "resolved 应带最高档 critical"
echo "$RESOLVED_LINE" | grep -q '"__wfu_episode_end_time":"2023-11-14T22:13:45.000Z"' \
    || fail "resolved 的 episode_end 应为最后命中窗口末端 22:13:45"

echo "2> 验证通过：3 firing（含 1 条心跳）+ 1 resolved，同一身份，心跳不降级"
cat "$OUT"
