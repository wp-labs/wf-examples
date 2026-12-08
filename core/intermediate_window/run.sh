#!/usr/bin/env bash
# ===========================================================================
# intermediate_window — 「规则 → 中间窗 → 规则/stats」链路的 batch/daemon 一致性
# ===========================================================================
# 回归 issue #140 B11：batch 模式下「规则读中间窗」的下游链路曾静默 0 行
# （daemon 正常）。根因是 batch 关机对所有 rule task 同时 cancel，下游可能
# 在上游 flush_pipes（把中间行写进目标窗口）之前就 pull 完并退出。
#
# 本用例用同一份规则 + 同一份事件跑两条路径，断言**行数一致**：
#   forward_metrics : src_events --on each--> mid_events        （中间窗生产者）
#   cpu_high        : mid_events --match<host:30s>--> out_alerts  （match 消费者）
#   cpu_stats       : mid_events --stats<30s>--> stats_alerts   （stats 消费者）
#
# stats 任务同样依赖上游 relay，把它的输出也纳入断言，避免只覆盖 match 消费者。
#
# 期望：告警 3 条（每个 30s 桶一条，cpu 均值 90/92/95 ≥ 80）；
#       stats 3 条（每个 30s 桶 n=1、sum=90/92/95）。
#
# 前置：wfusion 在 PATH（可用 WFUSION=/path 覆盖）。
#       batch 链路修复需要 wp-reactor >= 2.10.1 / warp-fusion >= 0.12.5。
# ===========================================================================
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"

WFUSION_BIN="${WFUSION:-wfusion}"
ALERTS="data/alerts/alerts.ndjson"
STATS="data/alerts/stats.ndjson"
DAEMON_SECS="${DAEMON_SECS:-8}"

if ! command -v "$WFUSION_BIN" >/dev/null 2>&1; then
    echo "错误: 命令 '$WFUSION_BIN' 不在 PATH 中（可用 WFUSION=/path 覆盖）" >&2
    exit 1
fi

mkdir -p data/alerts data/logs

fail() {
    echo "ERROR: $*" >&2
    echo "--- $ALERTS ---" >&2
    cat "$ALERTS" 2>/dev/null || true
    echo "--- $STATS ---" >&2
    cat "$STATS" 2>/dev/null || true
    exit 1
}

lines_of() {
    # 统计文件行数；文件不存在时输出 0。
    [[ -f "$1" ]] && wc -l < "$1" | tr -d ' ' || echo 0
}

check_outputs() {
    local label="$1" alerts stats
    alerts=$(lines_of "$ALERTS")
    stats=$(lines_of "$STATS")
    [[ "$alerts" == "3" ]] \
        || fail "$label: out_alerts 期望 3 条，实际 ${alerts}（#140 B11 中间窗 → match 断链）"
    [[ "$stats" == "3" ]] \
        || fail "$label: stats_alerts 期望 3 条，实际 ${stats}（#140 B11 中间窗 → stats 断链）"
}

# ---------------------------------------------------------------------------
# 1) batch：规则 → 中间窗 → 规则 / stats
# ---------------------------------------------------------------------------
rm -f "$ALERTS" "$STATS"

echo "1> wfusion batch（中间窗链路）"
"$WFUSION_BIN" batch --config test/wfusion.batch.toml --work-dir .
check_outputs batch
BATCH_ALERTS=$(lines_of "$ALERTS")
BATCH_STATS=$(lines_of "$STATS")
cp "$ALERTS" data/alerts/batch.ndjson
cp "$STATS" data/alerts/stats.batch.ndjson

# ---------------------------------------------------------------------------
# 2) daemon：同一份数据回放
# ---------------------------------------------------------------------------
rm -f "$ALERTS" "$STATS"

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

check_outputs daemon
DAEMON_ALERTS=$(lines_of "$ALERTS")
DAEMON_STATS=$(lines_of "$STATS")

[[ "$DAEMON_ALERTS" == "$BATCH_ALERTS" ]] \
    || fail "out_alerts batch($BATCH_ALERTS) 与 daemon($DAEMON_ALERTS) 不一致——中间窗链路在 batch 下断链"
[[ "$DAEMON_STATS" == "$BATCH_STATS" ]] \
    || fail "stats_alerts batch($BATCH_STATS) 与 daemon($DAEMON_STATS) 不一致——stats 中间窗链路在 batch 下断链"

echo "3> 验证通过：告警 batch=${BATCH_ALERTS} daemon=${DAEMON_ALERTS}；stats batch=${BATCH_STATS} daemon=${DAEMON_STATS}"
