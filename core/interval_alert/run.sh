#!/usr/bin/env bash
# ===========================================================================
# interval_alert — 区间（`&&`）告警 + 恢复（B6 / B7）
# ===========================================================================
# 一条 1m 固定桶规则，触发条件是**同一窗口均值落进区间** [80, 90)：
#
#   on event { m.cpu | avg >= 80 && m.cpu | avg < 90; }
#
# 这是单阶段的两谓词 AND（不是"先满足 >=80 再满足 <90"的两阶段时序）。
# 两条规则分别演示恢复的两种写法：
#   cpu_band            : 显式补 `avg < 80 || avg >= 90`（R6b 位置镜像）
#   cpu_band_hysteresis : `hysteresis 10%` 机械展开为 `avg < 72 || avg >= 99`（B6）
#
# 时间线（1m 固定桶，epoch 对齐）：
#   bucket 22:14 : cpu 85           → 区间内 → 两条规则各发一条 firing
#   bucket 22:15 : cpu 75           → 显式规则回落(75<80)；迟滞规则在死区 [72,99)
#   bucket 22:16 : cpu 50           → 显式规则 after=60s 到点 → resolved
#   bucket 22:17 : cpu 50           → 迟滞规则越过 72 → resolved
#
# 期望：4 行 = 2 条 firing + 2 条 resolved；每条规则各 1 firing + 1 resolved，
#       且同一规则的两行共用同一个 episode_id。
#
# 前置：wfusion 在 PATH（可用 WFUSION=/path 覆盖）；需要支持 `&&` 的引擎
#       （wp-reactor >= 2.11.0 / warp-fusion >= 0.13.2-alpha）。
# ===========================================================================
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"

WFUSION_BIN="${WFUSION:-wfusion}"
OUT="data/alerts/band.ndjson"

if ! command -v "$WFUSION_BIN" >/dev/null 2>&1; then
    echo "错误: 命令 '$WFUSION_BIN' 不在 PATH 中（可用 WFUSION=/path 覆盖）" >&2
    exit 1
fi

mkdir -p data/alerts data/logs
rm -f "$OUT"

fail() {
    echo "ERROR: $*" >&2
    echo "--- $OUT ---" >&2
    cat "$OUT" 2>/dev/null || true
    exit 1
}

count() { grep -c "$1" "$OUT" 2>/dev/null || true; }

echo "1> wfusion batch replay（区间告警）"
"$WFUSION_BIN" batch --config test/wfusion.batch.toml --work-dir .

[[ -s "$OUT" ]] || fail "没有告警输出: $OUT"

TOTAL=$(wc -l < "$OUT" | tr -d ' ')
[[ "$TOTAL" == "4" ]] || fail "期望 4 条记录（2 firing + 2 resolved），实际 $TOTAL"

FIRING=$(count '"__wfu_status":"firing"')
RESOLVED=$(count '"__wfu_status":"resolved"')
[[ "$FIRING" == "2" ]] || fail "期望 2 条 firing，实际 $FIRING"
[[ "$RESOLVED" == "2" ]] || fail "期望 2 条 resolved，实际 $RESOLVED"

# 区间触发：命中行的事件上下文（step0）必须是区间内的样本。
grep -q 'step0=85.0' "$OUT" || fail "区间命中的 step0 应为 85"

# 每条规则各 1 firing + 1 resolved，且共用同一个 episode_id。
for RULE in cpu_band cpu_band_hysteresis; do
    N=$(count "\"__wfu_rule_name\":\"$RULE\"")
    [[ "$N" == "2" ]] || fail "规则 $RULE 期望 2 行（1 firing + 1 resolved），实际 $N"
    NF=$(grep "\"__wfu_rule_name\":\"$RULE\"" "$OUT" | grep -c '"__wfu_status":"firing"' || true)
    NR=$(grep "\"__wfu_rule_name\":\"$RULE\"" "$OUT" | grep -c '"__wfu_status":"resolved"' || true)
    [[ "$NF" == "1" && "$NR" == "1" ]] || fail "规则 $RULE 应为 1 firing + 1 resolved（实际 firing=$NF resolved=$NR）"
    IDS=$(grep "\"__wfu_rule_name\":\"$RULE\"" "$OUT" \
        | grep -o '"__wfu_episode_id":"[0-9a-f]\{16\}"' | sort -u | wc -l | tr -d ' ')
    [[ "$IDS" == "1" ]] || fail "规则 $RULE 的 firing/resolved 必须是同一个 episode_id（实际 ${IDS} 个）"
done

# firing 不猜 endsAt：只有 resolved 行带 __wfu_episode_end_time。
ENDS=$(count '__wfu_episode_end_time')
[[ "$ENDS" == "2" ]] || fail "只有 resolved 行可以带 __wfu_episode_end_time（实际 ${ENDS} 行）"

echo "2> 验证通过：2 firing + 2 resolved（区间触发 + 补/迟滞两种恢复）"
cat "$OUT"
