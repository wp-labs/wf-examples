#!/usr/bin/env bash
# ===========================================================================
# alert_lifecycle — 告警恢复（resolve）端到端冒烟
# ===========================================================================
# 手工构造 4 条指标事件 → wfusion batch 回放 → 断言告警输出里恰好有：
#   1) 一条普通（firing）告警：无 __wfu_status；
#   2) 一条恢复（resolved）告警：__wfu_status="resolved" + episode 身份/时间边界。
#
# 时间线（30s 固定桶，base=2023-11-14T22:13:30Z）：
#   bucket0: cpu 90,90 → avg 90 >= 80 → firing
#   bucket1: cpu 60     → avg 60 < 72（hysteresis 10%）→ 起算回落
#   bucket2: cpu 60     → 推进 watermark，bucket1 收口 → after=30s 满足 → resolved
#
# 前置：wfusion 在 PATH（可用 WFUSION=/path 覆盖），且为支持 resolve 的版本（wp-reactor >= 2.8.0）。
# ===========================================================================
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"

WFUSION_BIN="${WFUSION:-wfusion}"
OUT="data/alerts/lifecycle.ndjson"

if ! command -v "$WFUSION_BIN" >/dev/null 2>&1; then
    echo "错误: 命令 '$WFUSION_BIN' 不在 PATH 中（可用 WFUSION=/path 覆盖）" >&2
    exit 1
fi

mkdir -p data/alerts data/logs
rm -f "$OUT" data/logs/wfusion.log

echo "1> wfusion batch replay"
"$WFUSION_BIN" batch --config test/wfusion.batch.toml --work-dir .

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
grep -vq '"__wfu_status"' "$OUT" || fail "缺少 firing 记录（不应带 __wfu_status）"

grep -Eq '"__wfu_episode_id":"[0-9a-f]{16}"' "$OUT" || fail "episode_id 必须是 16 hex"
grep -q '"status":"resolved"' "$OUT" || fail "resolved 的 yield 字段 status 不是 resolved"
grep -q '"host":"web-1"' "$OUT" || fail "缺少实体 host=web-1"

grep -q '"__wfu_episode_start_time":"2023-11-14T22:13:30.000Z"' "$OUT" \
    || fail "episode_start 应为首次命中桶起点 2023-11-14T22:13:30.000Z"
grep -q '"__wfu_episode_end_time":"2023-11-14T22:14:00.000Z"' "$OUT" \
    || fail "episode_end 应为最后一次命中桶末端 2023-11-14T22:14:00.000Z"

echo "2> 验证通过：firing + resolved 生命周期记录"
cat "$OUT"
