#!/usr/bin/env bash
# ===========================================================================
# sink_filter — 投递层分流（firing / resolved 走不同 sink）
# ===========================================================================
# 一条规则、一个 yield、一个输出窗口，产出的 firing 与 resolved 在**投递层**
# 按 `[[sink_group.sinks]].filter` 分到不同出口——不需要两条规则，也不需要
# 消费侧再按字段分流。
#
# 场景 A（test/wfusion.batch.toml → topology/sinks）
#   同一份事件流，三个 sink：
#     1) firing_lane        filter=firing.cond                 → firing.ndjson
#     2) resolved_lane      filter=resolved.cond               → resolved.ndjson
#     3) not_resolved_lane  filter=resolved.cond + 取反         → not_resolved.ndjson
#
#   断言要点：
#     - 三条链路互不串行；
#     - firing_lane 配了 `fields = ["host"]`，输出里**没有** __wfu_status，
#       但仍然按它分流成功 —— 证明 filter 在 `fields` 投影**之前**求值；
#     - 取反那条用同一份 resolved.cond + `filter_expect = false`，收到的是 firing；
#     - 两个出口看到的 episode 身份一致。
#
# 场景 B（test/wfusion.batch.missing_filter.toml → topology/sinks_broken）
#   filter 指向不存在的文件 ⇒ 启动失败（非零退出），而不是静默降级成全量投递。
#
# 前置：wfusion 在 PATH（可用 WFUSION=/path 覆盖），且支持 sink filter
#       （wp-reactor >= 2.15.1 / warp-fusion >= 0.18.1-alpha）。
# ===========================================================================
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"

WFUSION_BIN="${WFUSION:-wfusion}"
OUT_DIR="data/alerts"

if ! command -v "$WFUSION_BIN" >/dev/null 2>&1; then
    echo "错误: 命令 '$WFUSION_BIN' 不在 PATH 中（可用 WFUSION=/path 覆盖）" >&2
    exit 1
fi

mkdir -p "$OUT_DIR" data/logs

fail() {
    echo "ERROR: $*" >&2
    for f in firing.ndjson resolved.ndjson not_resolved.ndjson; do
        if [ -f "$OUT_DIR/$f" ]; then
            echo "--- $OUT_DIR/$f ---" >&2
            cat "$OUT_DIR/$f" >&2
        fi
    done
    exit 1
}

lines() {
    wc -l < "$1" | tr -d ' '
}

# ---------------------------------------------------------------------------
# 场景 A：一个窗口 → 三个 sink，按 __wfu_status 分流
# ---------------------------------------------------------------------------
rm -f "$OUT_DIR"/*.ndjson

echo "1> wfusion batch replay（场景 A：firing / resolved 分流）"
"$WFUSION_BIN" batch --config test/wfusion.batch.toml --work-dir .

FIRING="$OUT_DIR/firing.ndjson"
RESOLVED="$OUT_DIR/resolved.ndjson"
INVERTED="$OUT_DIR/not_resolved.ndjson"

# --- 1) firing 出口：只有 firing，且输出被 fields 裁到 {host} ---
[ -s "$FIRING" ] || fail "firing 出口没有输出: $FIRING"
[ "$(lines "$FIRING")" == "1" ] || fail "firing 出口应恰好 1 行，实际 $(lines "$FIRING")"
grep -q '"host":"web-1"' "$FIRING" || fail "firing 出口应含 host=web-1"
if grep -q 'status' "$FIRING"; then
    fail "firing_lane 配了 fields=[\"host\"]，输出不应含 status —— filter 是否在投影之后求值了？"
fi
echo "   1/3 firing 出口：1 行，仅 {host}（filter 在投影前求值）"

# --- 2) resolved 出口：只有 resolved，且字段完整 ---
[ -s "$RESOLVED" ] || fail "resolved 出口没有输出: $RESOLVED"
[ "$(lines "$RESOLVED")" == "1" ] || fail "resolved 出口应恰好 1 行，实际 $(lines "$RESOLVED")"
grep -q '"__wfu_status":"resolved"' "$RESOLVED" || fail "resolved 出口应带 __wfu_status=resolved"
grep -q '"status":"resolved"' "$RESOLVED" || fail "yield 字段 status 应取到 resolved"
grep -Eq '"__wfu_episode_id":"[0-9a-f]{16}"' "$RESOLVED" || fail "resolved 应带 16 hex 的 episode_id"
grep -q '"__wfu_close_reason":"timeout"' "$RESOLVED" || fail "resolved 应收口于 close:timeout"
if grep -q '"__wfu_status":"firing"' "$RESOLVED"; then
    fail "resolved 出口串入了 firing 记录"
fi
echo "   2/3 resolved 出口：1 行，__wfu_status=resolved + episode 身份"

# --- 3) 取反出口：同一份 resolved.cond + filter_expect=false ⇒ 收到 firing ---
[ -s "$INVERTED" ] || fail "取反出口没有输出: $INVERTED"
[ "$(lines "$INVERTED")" == "1" ] || fail "取反出口应恰好 1 行，实际 $(lines "$INVERTED")"
grep -q '"__wfu_status":"firing"' "$INVERTED" || fail "filter_expect=false 应收到 firing"
if grep -q '"__wfu_status":"resolved"' "$INVERTED"; then
    fail "filter_expect=false 不应收到 resolved"
fi
echo "   3/3 取反出口：1 行 firing（同一份 .cond + filter_expect=false）"

# --- 4) 两个出口看到的必须是同一个 episode ---
EP_R=$(grep -o '"__wfu_episode_id":"[0-9a-f]\{16\}"' "$RESOLVED" | head -1 | sort -u)
EP_I=$(grep -o '"__wfu_episode_id":"[0-9a-f]\{16\}"' "$INVERTED" | head -1 | sort -u)
[ -n "$EP_R" ] && [ "$EP_R" == "$EP_I" ] \
    || fail "同一 episode 在不同出口的 episode_id 不一致：$EP_R vs $EP_I"
echo "   4/4 两个出口的 episode_id 一致：${EP_R#*:}"

# --- 5) 走了业务路由 ⇒ 兜底 default sink 不应收到任何记录 ---
if [ -s "$OUT_DIR/default.ndjson" ]; then
    fail "业务路由已命中，infra default 不应收到记录"
fi
echo "   5/5 infra default 为空（业务路由命中，没有走兜底）"

# ---------------------------------------------------------------------------
# 场景 B：filter 文件缺失 ⇒ 启动失败
# ---------------------------------------------------------------------------
echo "2> 反例：filter 文件不存在时必须启动失败"

set +e
BROKEN_LOG=$("$WFUSION_BIN" batch --config test/wfusion.batch.missing_filter.toml --work-dir . 2>&1)
BROKEN_RC=$?
set -e

[ "$BROKEN_RC" -ne 0 ] || fail "filter 文件缺失时应当启动失败，实际退出码 0"
echo "$BROKEN_LOG" | grep -q 'does_not_exist.cond' \
    || fail "启动失败信息应指认缺失的 filter 文件（does_not_exist.cond）"
echo "$BROKEN_LOG" | grep -q 'cannot load filter' \
    || fail "启动失败信息应说明是 filter 加载失败"
echo "   通过：非零退出（${BROKEN_RC}），错误信息指认 filters/does_not_exist.cond"

echo ""
echo "验证通过：filter 在投影前求值 + 三个出口互不串行 + filter_expect 可反转 + 缺文件启动失败"
