#!/usr/bin/env bash
# ===========================================================================
# severity_tier — 一键值分档冒烟
# ===========================================================================
#   batch 回放：确定性验证 firing(warning) → escalate(critical) → resolved。
#
# 前置：wfusion 支持 `severity`（wp-reactor >= 2.12.0 / warp-fusion >= 0.14.0）。
# ===========================================================================
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"

echo "=============================================="
echo "  severity_tier — 值分档（severity）全流程"
echo "  wfusion: ${WFUSION:-wfusion}"
echo "=============================================="
echo ""

./smoke.sh

echo ""
echo "=============================================="
echo "  通过：firing(warning) → escalate(critical) → resolved（同一 episode）"
echo "=============================================="
