#!/usr/bin/env bash
# ===========================================================================
# sink_filter — 一键全流程
# ===========================================================================
#   1) smoke.sh   batch 回放：firing / resolved 三路分流 + 取反 + 缺文件启动失败
#
# 本用例是纯 batch（确定性），不需要 daemon/TCP：分流发生在投递层，
# 与 source 形态无关，用 file source 回放即可覆盖。
#
# 前置：wfusion 在 PATH（可用 WFUSION=/path 覆盖），且支持 sink filter
#       （wp-reactor >= 2.15.0 / warp-fusion >= 0.18.0-alpha）。
# ===========================================================================
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"

export WFUSION="${WFUSION:-wfusion}"
if ! command -v "$WFUSION" >/dev/null 2>&1; then
    echo "错误: 命令 '$WFUSION' 不在 PATH 中（可用 WFUSION=/path 覆盖）" >&2
    exit 1
fi

echo "=============================================="
echo "  sink_filter — firing / resolved 投递层分流"
echo "  wfusion: $WFUSION"
echo "=============================================="

echo ""
echo "[1/1] batch 回放（smoke.sh）"
./smoke.sh

echo ""
echo "=============================================="
echo "  通过: 分流 / 取反 / 缺文件启动失败"
echo "=============================================="
