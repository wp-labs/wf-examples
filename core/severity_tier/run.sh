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
echo "2> wfgen verify（oracle 对拍：status / severity / level / event / value / episode_id）"
WFGEN_BIN="${WFGEN:-wfgen}"
EXPECTED="test/severity_tier.except.jsonl"
META="test/severity_tier.except.meta.jsonl"
ACTUAL="data/alerts/severity.ndjson"
if command -v "$WFGEN_BIN" >/dev/null 2>&1; then
    "$WFGEN_BIN" verify --expected "$EXPECTED" --actual "$ACTUAL" --meta "$META"
else
    echo "   跳过：wfgen 不在 PATH（可用 WFGEN=/path 覆盖）"
fi

echo ""
echo "=============================================="
echo "  通过：firing(warning) → escalate(critical) → resolved（同一 episode）"
echo "=============================================="
