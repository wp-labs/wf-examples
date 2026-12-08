#!/usr/bin/env bash
# ===========================================================================
# alert_lifecycle — 一键全流程
# ===========================================================================
#   1) smoke.sh     batch 回放：确定性验证 firing + resolved 契约
#   2) test_run.sh  daemon 模式：file source 回放 + 停机 flush
#
# 前置：wfusion 在 PATH（可用 WFUSION=/path 覆盖），且支持 resolve
#       （wp-reactor >= 2.8.0 / warp-fusion >= 0.12.0）。
# ===========================================================================
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"

export WFUSION="${WFUSION:-wfusion}"
if ! command -v "$WFUSION" >/dev/null 2>&1; then
    echo "错误: 命令 '$WFUSION' 不在 PATH 中（可用 WFUSION=/path 覆盖）" >&2
    exit 1
fi

echo "=============================================="
echo "  alert_lifecycle — 告警恢复（resolve）全流程"
echo "  wfusion: $WFUSION"
echo "=============================================="

echo ""
echo "[1/2] batch 回放（smoke.sh）"
./smoke.sh

echo ""
echo "[2/2] daemon 模式（test_run.sh）"
./test_run.sh

echo ""
echo "=============================================="
echo "  通过: batch + daemon 均产出 firing + resolved"
echo "=============================================="
