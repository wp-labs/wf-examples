#!/usr/bin/env bash
# ===========================================================================
# nginx_log_stats — [metrics.monitor] 指标筛选验证（A/B 对照，确定性）
# ===========================================================================
# 目的：证明「被筛掉的指标」确实是被 [metrics.monitor] 过滤掉的，而不是本来
# 就没产生。做法是同一份数据、同一个二进制，唯一变量是 test/wfusion.batch.toml
# 里的 [metrics.monitor] 段：
#
#   A) 去掉 [metrics.monitor]  -> 被筛选的指标应出现（证明有数据）
#   B) 带   [metrics.monitor]  -> 被筛选的指标应消失，其它指标仍在（证明只筛该筛的）
#
# 断言（B）：
#   - flush_seconds_*  / decode_seconds_*      == 0   （被排除）
#   - scan_timeout_seconds_* / events_total     >  0   （未被误伤）
#
# 前置：wfgen / wfusion 在 PATH（可用 WFGEN=/path WFUSION=/path 覆盖）。
# 产物：data/out_dat/metrics.ndjson（monitor sink，见 topology/sinks/infra.d/monitor.toml）。
# ===========================================================================
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"

WFGEN_BIN="${WFGEN:-wfgen}"
WFUSION_BIN="${WFUSION:-wfusion}"

for cmd in "$WFGEN_BIN" "$WFUSION_BIN"; do
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "错误: 命令 '$cmd' 不在 PATH 中（可用 WFGEN=/path WFUSION=/path 覆盖）" >&2
    exit 1
  fi
done

SCENARIO="models/scenarios/nginx_access_quick.wfg"
BATCH_CFG="test/wfusion.batch.toml"
NOFILTER_CFG="test/_metrics_filter_nofilter.toml"
METRICS="data/out_dat/metrics.ndjson"

cleanup() { rm -f "$NOFILTER_CFG"; }
trap cleanup EXIT

# grep -c，命中数（文件不存在/0 命中都回 "0"，不因 set -e 中断）
count() {
  local n
  n="$(grep -c "$1" "$METRICS" 2>/dev/null || true)"
  echo "${n:-0}"
}

echo "1> 生成确定性数据（${SCENARIO}）"
"$WFGEN_BIN" gen --scenario "$SCENARIO" --out data/generated --format jsonl

echo "2> A) 去掉 [metrics.monitor]，跑 batch（对照：指标应存在）"
sed '/^\[metrics.monitor\]/,$d' "$BATCH_CFG" > "$NOFILTER_CFG"
rm -rf data/out_dat
"$WFUSION_BIN" batch --config "$NOFILTER_CFG" --work-dir . >/dev/null 2>&1
A_FLUSH="$(count flush_seconds)"
A_DECODE="$(count decode_seconds)"

echo "3> B) 带 [metrics.monitor]，跑 batch（被测：被筛选指标应消失）"
rm -rf data/out_dat
"$WFUSION_BIN" batch --config "$BATCH_CFG" --work-dir . >/dev/null 2>&1
B_FLUSH="$(count flush_seconds)"
B_DECODE="$(count decode_seconds)"
B_KEEP_SCAN="$(count scan_timeout_seconds)"
B_KEEP_EVENTS="$(count '"name":"events_total"')"

echo "   A(无 filter): flush_seconds=$A_FLUSH  decode_seconds=$A_DECODE"
echo "   B(有 filter): flush_seconds=$B_FLUSH  decode_seconds=$B_DECODE"
echo "   对照(B 仍在): scan_timeout_seconds=$B_KEEP_SCAN  events_total=$B_KEEP_EVENTS"

fail=0
[ "$A_FLUSH" -gt 0 ]     || { echo "FAIL: 无 filter 时应出现 flush_seconds（数据没产生？）" >&2; fail=1; }
[ "$A_DECODE" -gt 0 ]    || { echo "FAIL: 无 filter 时应出现 decode_seconds（数据没产生？）" >&2; fail=1; }
[ "$B_FLUSH" -eq 0 ]     || { echo "FAIL: 有 filter 时 flush_seconds 应被排除，实际 $B_FLUSH" >&2; fail=1; }
[ "$B_DECODE" -eq 0 ]    || { echo "FAIL: 有 filter 时 decode_seconds 应被排除，实际 $B_DECODE" >&2; fail=1; }
[ "$B_KEEP_SCAN" -gt 0 ] || { echo "FAIL: scan_timeout_seconds 不应被误伤" >&2; fail=1; }
[ "$B_KEEP_EVENTS" -gt 0 ] || { echo "FAIL: events_total 不应被误伤" >&2; fail=1; }
[ "$fail" -eq 0 ] || exit 1

echo ""
echo "=============================================="
echo "  通过: [metrics.monitor] 指标筛选验证成功"
echo "  （被排除: flush_seconds_*/decode_seconds_*；未误伤: scan_timeout/events_total）"
echo "=============================================="
