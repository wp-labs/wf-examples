#!/usr/bin/env bash
# ===========================================================================
# alert_episode — `.wfg` 场景表达「命中 → 静默 → 恢复」（B8）
# ===========================================================================
# 三步闭环：
#   1) wfgen gen     : 按 scenario/cpu_episode.wfg 生成事件 + oracle 期望
#                      （recover 块会让每个 hit 实体先命中、再在后续桶回落）
#   2) wfusion batch : 把生成的事件回放进真实引擎，落 data/alerts/episode.ndjson
#   3) wfgen verify  : 实际告警 vs oracle 期望（expected 里带 resolved 行）
#
# 场景（5s 固定桶，resolve after 10s）：
#   命中的 5s 桶每实体 3 条 cpu=85 → avg 85 ∈ [80,90) → firing
#   之后 ceil(10/5)+1 = 3 个回落桶每桶 1 条 cpu=50 → avg 50 < 80 → resolved
#   3 个实体 → 期望 3 firing + 3 resolved = 6 条
#
# 生成期 INJ3 会断言：每个声明了 recover 的 hit 实体都必须产出 resolved。
#
# 前置：wfgen / wfusion 在 PATH（可用 WFGEN=/path WFUSION=/path 覆盖）；
#       需要支持 `recover` 的 wfgen（warp-fusion >= 0.13.1-alpha）。
# ===========================================================================
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"

WFGEN_BIN="${WFGEN:-wfgen}"
WFUSION_BIN="${WFUSION:-wfusion}"
GEN_DIR="gen"
CASE="cpu_episode"
EXPECTED="$GEN_DIR/$CASE.except.jsonl"
META="$GEN_DIR/$CASE.except.meta.jsonl"
EVENTS="$GEN_DIR/$CASE.jsonl"
ACTUAL="data/alerts/episode.ndjson"

for bin in "$WFGEN_BIN" "$WFUSION_BIN"; do
    if ! command -v "$bin" >/dev/null 2>&1; then
        echo "错误: 命令 '$bin' 不在 PATH 中（可用 WFGEN=/path WFUSION=/path 覆盖）" >&2
        exit 1
    fi
done

fail() {
    echo "ERROR: $*" >&2
    echo "--- $EXPECTED ---" >&2
    cat "$EXPECTED" 2>/dev/null || true
    echo "--- $ACTUAL ---" >&2
    cat "$ACTUAL" 2>/dev/null || true
    exit 1
}

count() { grep -c "$1" "$2" 2>/dev/null || true; }

rm -rf "$GEN_DIR"
mkdir -p "$GEN_DIR" data/alerts data/logs
rm -f "$ACTUAL"

# ---------------------------------------------------------------------------
# 1) 生成事件 + oracle 期望（含 INJ3 断言）
# ---------------------------------------------------------------------------
echo "1> wfgen gen（命中 → 静默 → 恢复场景）"
"$WFGEN_BIN" gen --scenario "scenario/$CASE.wfg" --out "$GEN_DIR"

[[ -s "$EVENTS" ]] || fail "没有生成事件: $EVENTS"
[[ -s "$EXPECTED" ]] || fail "没有 oracle 期望: $EXPECTED"

EXPECTED_ROWS=$(wc -l < "$EXPECTED" | tr -d ' ')
[[ "$EXPECTED_ROWS" == "6" ]] || fail "期望 6 条 oracle 告警（3 firing + 3 resolved），实际 $EXPECTED_ROWS"
EXP_FIRING=$(count '"status":"firing"' "$EXPECTED")
EXP_RESOLVED=$(count '"status":"resolved"' "$EXPECTED")
[[ "$EXP_FIRING" == "3" ]] || fail "期望 3 条 firing，实际 $EXP_FIRING"
[[ "$EXP_RESOLVED" == "3" ]] || fail "期望 3 条 resolved（recover 生效），实际 $EXP_RESOLVED"

# ---------------------------------------------------------------------------
# 2) 真实引擎回放
# ---------------------------------------------------------------------------
echo "2> wfusion batch replay"
"$WFUSION_BIN" batch --config test/wfusion.batch.toml --work-dir .

[[ -s "$ACTUAL" ]] || fail "没有告警输出: $ACTUAL"
ACTUAL_ROWS=$(wc -l < "$ACTUAL" | tr -d ' ')
[[ "$ACTUAL_ROWS" == "6" ]] || fail "实际期望 6 条告警，实际 $ACTUAL_ROWS"
grep -q '"__wfu_status":"resolved"' "$ACTUAL" || fail "实际输出缺少 resolved（recover 未生效）"
grep -q '"__wfu_status":"firing"' "$ACTUAL" || fail "实际输出缺少 firing"

# ---------------------------------------------------------------------------
# 3) 实际 vs oracle 期望
# ---------------------------------------------------------------------------
echo "3> wfgen verify（actual vs expected，expected 带 resolved 行）"
"$WFGEN_BIN" verify --expected "$EXPECTED" --actual "$ACTUAL" --meta "$META"

echo "4> 验证通过：3 firing + 3 resolved，实际与 oracle 期望一致"
