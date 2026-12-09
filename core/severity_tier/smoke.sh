#!/usr/bin/env bash
# ===========================================================================
# severity_tier — 值分档（severity）/ 告警升级 端到端冒烟
# ===========================================================================
# 单个确定性 batch 回放（test/events.ndjson，30s 固定桶，base=22:13:30Z）：
#
#   桶 0: cpu 85            → avg 85 ≥ 80 → firing(warning)
#   桶 1: cpu 95            → avg 95 ≥ 90 → escalate(critical)，同一 episode
#   桶 2: cpu 60            → 回落（< 72 迟滞下界）→ 起算 after
#   桶 3: cpu 60            → 推进 watermark，桶 2 收口 → after 满足 → resolved
#
# 期望 3 条记录，同一 __wfu_episode_id：
#   1) firing   severity=warning   alert_event=fire     alert_value=85
#   2) firing   severity=critical  alert_event=escalate alert_value=95
#      （带 __wfu_prev_severity=warning）
#   3) resolved severity=critical  alert_event=resolve
#
# 前置：wfusion 支持 `severity`（wp-reactor >= 2.12.0 / warp-fusion >= 0.14.0）。
# ===========================================================================
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"

export WFUSION="${WFUSION:-wfusion}"
OUT="data/alerts/severity.ndjson"

if ! command -v "$WFUSION" >/dev/null 2>&1; then
    echo "错误: 命令 '$WFUSION' 不在 PATH 中（可用 WFUSION=/path 覆盖）" >&2
    exit 1
fi

mkdir -p data/alerts data/logs

fail() {
    echo "ERROR: $*" >&2
    echo "--- $OUT ---" >&2
    cat "$OUT" >&2 || true
    exit 1
}

rm -f "$OUT"

echo "1> wfusion batch replay（值分档：warning → 升级 critical → 恢复）"
"$WFUSION" batch --config test/wfusion.batch.toml --work-dir .

[[ -s "$OUT" ]] || fail "没有告警输出: $OUT"

TOTAL=$(wc -l < "$OUT" | tr -d ' ')
[[ "$TOTAL" == "3" ]] || fail "期望 3 条记录（firing + escalate + resolved），实际 $TOTAL"

grep -q '"__wfu_severity":"warning"' "$OUT" || fail "缺少 warning 档 firing"
grep -q '"__wfu_alert_event":"fire"' "$OUT" || fail "缺少 fire 事件"
grep -q '"__wfu_severity":"critical"' "$OUT" || fail "缺少 critical 档"
grep -q '"__wfu_alert_event":"escalate"' "$OUT" || fail "缺少升级事件"
grep -q '"__wfu_prev_severity":"warning"' "$OUT" || fail "升级事件应带 __wfu_prev_severity=warning"
grep -q '"__wfu_alert_event":"resolve"' "$OUT" || fail "缺少 resolve 事件"
grep -q '"__wfu_status":"resolved"' "$OUT" || fail "缺少 resolved 记录"

grep -q '"__wfu_severity_level":1' "$OUT" || fail "warning 的全局级别应为 1"
[[ $(grep -c '"__wfu_severity_level":2' "$OUT") == "2" ]] \
    || fail "escalate / resolved 的全局级别应为 2（各一行）"
grep -q '"__wfu_alert_value":85' "$OUT" || fail "fire 的告警得分应为 85"
grep -q '"__wfu_alert_value":95' "$OUT" || fail "escalate 的告警得分应为 95"
# score(cpu) 在 fire / escalate / resolve 三行都可用（resolved 注入 episode 峰值）。
grep -q '"__wfu_score":85' "$OUT" || fail "fire 的 score 应为 85"
[[ $(grep -c '"__wfu_score":95' "$OUT") == "2" ]] \
    || fail "escalate / resolved 的 score 应为 95（各一行）"

# 升级不换身份：三行必须是同一个 episode_id。
IDS=$(grep -o '"__wfu_episode_id":"[0-9a-f]\{16\}"' "$OUT" | sort -u | wc -l | tr -d ' ')
[[ "$IDS" == "1" ]] || fail "firing/escalate/resolved 必须是同一个 episode_id（实际 ${IDS} 个）"

# resolved 带 episode 内最高档。
RESOLVED_LINE=$(grep '"__wfu_status":"resolved"' "$OUT")
echo "$RESOLVED_LINE" | grep -q '"__wfu_severity":"critical"' \
    || fail "resolved 应带最高档 critical"

echo "2> 验证通过：3 条记录、同一身份、warning → critical 升级 + resolved"
cat "$OUT"
