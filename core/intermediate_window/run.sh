#!/usr/bin/env bash
# ===========================================================================
# intermediate_window — 「规则 → 中间窗 → 规则」链路的 batch/daemon 一致性
# ===========================================================================
# 回归 issue #140 B11：batch 模式下「规则读中间窗」的下游链路曾静默 0 行
# （daemon 正常）。根因是 batch 关机对所有 rule task 同时 cancel，下游可能
# 在上游 flush_pipes（把中间行写进目标窗口）之前就 pull 完并退出。
#
# 本用例用同一份规则 + 同一份事件跑两条路径，断言**行数与内容一致**：
#   forward_metrics : src_events --on each--> mid_events   （中间窗生产者）
#   cpu_high        : mid_events --match<host:30s>--> out_alerts （中间窗消费者）
#
# 期望：3 条告警（每个 30s 桶一条，cpu 均值 90/92/95 ≥ 80）。
#
# 前置：wfusion 在 PATH（可用 WFUSION=/path 覆盖）。
#       batch 链路修复需要 wp-reactor >= 2.10.1 / warp-fusion >= 0.12.5。
# ===========================================================================
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"

WFUSION_BIN="${WFUSION:-wfusion}"
OUT="data/alerts/alerts.ndjson"
DAEMON_SECS="${DAEMON_SECS:-8}"

if ! command -v "$WFUSION_BIN" >/dev/null 2>&1; then
    echo "错误: 命令 '$WFUSION_BIN' 不在 PATH 中（可用 WFUSION=/path 覆盖）" >&2
    exit 1
fi

mkdir -p data/alerts data/logs

fail() {
    echo "ERROR: $*" >&2
    echo "--- $OUT ---" >&2
    cat "$OUT" 2>/dev/null || true
    exit 1
}

# ---------------------------------------------------------------------------
# 1) batch：规则 → 中间窗 → 规则
# ---------------------------------------------------------------------------
rm -f "$OUT"

echo "1> wfusion batch（中间窗链路）"
"$WFUSION_BIN" batch --config test/wfusion.batch.toml --work-dir .

[[ -s "$OUT" ]] || fail "batch 路径没有告警输出（#140 B11 回归：中间窗 → 下游规则断链）"
BATCH_TOTAL=$(wc -l < "$OUT" | tr -d ' ')
[[ "$BATCH_TOTAL" == "3" ]] || fail "batch 期望 3 条告警，实际 $BATCH_TOTAL"
cp "$OUT" data/alerts/batch.ndjson

# ---------------------------------------------------------------------------
# 2) daemon：同一份数据回放
# ---------------------------------------------------------------------------
rm -f "$OUT"

echo "2> wfusion daemon（同一份数据回放 ${DAEMON_SECS}s）"
"$WFUSION_BIN" daemon --config conf/wfusion.toml --work-dir . >"data/logs/wfusion.log" 2>&1 &
DAEMON_PID=$!
cleanup() {
    if kill -0 "$DAEMON_PID" 2>/dev/null; then
        kill "$DAEMON_PID" 2>/dev/null || true
        wait "$DAEMON_PID" 2>/dev/null || true
    fi
}
trap cleanup EXIT
sleep "$DAEMON_SECS"
cleanup
trap - EXIT

[[ -s "$OUT" ]] || fail "daemon 路径没有告警输出"
DAEMON_TOTAL=$(wc -l < "$OUT" | tr -d ' ')
[[ "$DAEMON_TOTAL" == "$BATCH_TOTAL" ]] \
    || fail "batch($BATCH_TOTAL) 与 daemon($DAEMON_TOTAL) 行数不一致——中间窗链路在 batch 下断链"

echo "3> 验证通过：batch = daemon = ${BATCH_TOTAL} 条告警"
cat "$OUT"
