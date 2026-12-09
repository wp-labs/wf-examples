#!/usr/bin/env bash
# ===========================================================================
# emit_heartbeat — 一键逐窗心跳冒烟
# ===========================================================================
#   batch 回放：确定性验证 `emit every` 的逐窗 firing、
#   escalation 以及心跳保持最高档（不降级）。
#
# 前置：wfusion 支持 `emit every` + severity（wp-reactor >= 2.9.0）。
# ===========================================================================
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"

echo "=============================================="
echo "  emit_heartbeat — emit every 逐窗心跳"
echo "  wfusion: ${WFUSION:-wfusion}"
echo "=============================================="
echo ""

./smoke.sh

echo ""
echo "=============================================="
echo "  通过：fire → escalate → heartbeat(不降级) → resolved"
echo "=============================================="
