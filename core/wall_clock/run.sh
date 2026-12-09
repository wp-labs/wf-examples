#!/usr/bin/env bash
# ===========================================================================
# wall_clock — `resolve after <dur> wall`（处理墙钟）手动/半自动用例
# ===========================================================================
# 用 TCP source 发送「命中 + 回落」事件后**保持连接、不再发事件**，验证引擎
# 仅靠墙钟 `scan_timeouts` 也能恢复：
#
#   bucket 0/1 : cpu 90 → firing
#   bucket 2+  : cpu 50 → 回落（hysteresis 10% → < 72）
#   之后停报   : 事件时间不再前进；`after 10s wall` 到点 → resolved
#
# 为什么不用 file source：file 回放结束会触发 EOS flush，B10 会丢弃 open episode
#（停机/EOS 不合成 resolved），墙钟扫描来不及跑。TCP 连接保持打开即可。
#
# 该用例依赖真实时间流逝，因此不做 batch 确定性对拍，也不进 wfgen oracle；
# 适合手动/带容差的 CI。事件时间规则在同一输入下**不会**恢复。
#
# 前置：wfusion 支持 `resolve ... wall`（wp-reactor >= 2.10.0 / warp-fusion >= 0.12.4-alpha）；
#       python3 可用（TCP 注入 + emit_time 校验）。
# ===========================================================================
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"

WFUSION_BIN="${WFUSION:-wfusion}"
OUT="data/alerts/wall.ndjson"
LOG="data/logs/wfusion.log"
PORT="${PORT:-9801}"
WALL_AFTER=10
# 额外等待：bucket 收口 + 墙钟 after + 文件 sink flush 余量。
WAIT_SECS=$((WALL_AFTER + 5))

if ! command -v "$WFUSION_BIN" >/dev/null 2>&1; then
    echo "错误: 命令 '$WFUSION_BIN' 不在 PATH 中（可用 WFUSION=/path 覆盖）" >&2
    exit 1
fi
if ! command -v python3 >/dev/null 2>&1; then
    echo "错误: 需要 python3（TCP 注入 + emit_time 校验）" >&2
    exit 1
fi

mkdir -p data/alerts data/logs
rm -f "$OUT" "$LOG"

lsof -ti:"$PORT" 2>/dev/null | xargs kill 2>/dev/null || true

cleanup() {
    if [ -n "${CLIENT_PID:-}" ] && kill -0 "$CLIENT_PID" 2>/dev/null; then
        kill "$CLIENT_PID" 2>/dev/null || true
        wait "$CLIENT_PID" 2>/dev/null || true
    fi
    if [ -n "${WFUSION_PID:-}" ] && kill -0 "$WFUSION_PID" 2>/dev/null; then
        kill "$WFUSION_PID" 2>/dev/null || true
        wait "$WFUSION_PID" 2>/dev/null || true
    fi
}
trap cleanup EXIT

echo "1> wfusion daemon（TCP source :${PORT}；发送后保持连接，等待 ${WALL_AFTER}s 墙钟恢复）"
"$WFUSION_BIN" daemon --config conf/wfusion.toml --work-dir . >"$LOG" 2>&1 &
WFUSION_PID=$!

python3 - "$PORT" <<'PY' &
import json, socket, sys, time

port = int(sys.argv[1])
events = [
    {"host": "web-1", "cpu": 90, "event_time": 1700000010000000000},
    {"host": "web-1", "cpu": 90, "event_time": 1700000015000000000},
    {"host": "web-1", "cpu": 50, "event_time": 1700000020000000000},
    {"host": "web-1", "cpu": 50, "event_time": 1700000025000000000},
    {"host": "web-1", "cpu": 50, "event_time": 1700000026000000000},
]

sock = None
for _ in range(100):
    try:
        sock = socket.create_connection(("127.0.0.1", port), timeout=1)
        break
    except OSError:
        time.sleep(0.1)
if sock is None:
    sys.exit(1)

for ev in events:
    sock.sendall((json.dumps(ev) + "\n").encode())
# 保持连接：不发新事件，留给墙钟扫描到点恢复。
time.sleep(30)
sock.close()
PY
CLIENT_PID=$!

echo "2> 等待 ${WAIT_SECS}s（墙钟 after + 收口/flush 余量）后停机"
sleep "$WAIT_SECS"

cleanup
unset WFUSION_PID CLIENT_PID

fail() {
    echo "ERROR: $*" >&2
    echo "--- $OUT ---" >&2
    cat "$OUT" 2>/dev/null || true
    echo "--- $LOG (tail) ---" >&2
    tail -n 40 "$LOG" 2>/dev/null || true
    exit 1
}

[[ -s "$OUT" ]] || fail "没有告警输出: $OUT"

python3 - "$OUT" "$WALL_AFTER" <<'PY' || exit 1
import json, sys
from datetime import datetime

path, wall_after = sys.argv[1], float(sys.argv[2])
rows = [json.loads(line) for line in open(path, encoding="utf-8") if line.strip()]
if len(rows) != 2:
    print(f"ERROR: 期望 2 条记录（1 firing + 1 resolved），实际 {len(rows)}", file=sys.stderr)
    sys.exit(1)

firing = [r for r in rows if r.get("__wfu_status") == "firing"]
resolved = [r for r in rows if r.get("__wfu_status") == "resolved"]
if len(firing) != 1 or len(resolved) != 1:
    print(f"ERROR: firing={len(firing)} resolved={len(resolved)}", file=sys.stderr)
    sys.exit(1)
f, r = firing[0], resolved[0]

if f.get("__wfu_episode_id") != r.get("__wfu_episode_id"):
    print("ERROR: firing/resolved 的 episode_id 不一致", file=sys.stderr)
    sys.exit(1)
if "__wfu_episode_end_time" in f:
    print("ERROR: firing 不应带 __wfu_episode_end_time", file=sys.stderr)
    sys.exit(1)
if "__wfu_episode_end_time" not in r:
    print("ERROR: resolved 应带 __wfu_episode_end_time", file=sys.stderr)
    sys.exit(1)

def ts(value: str) -> float:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()

elapsed = ts(r["__wfu_emit_time"]) - ts(f["__wfu_emit_time"])
# resolved 必须在 firing 之后至少 ~wall_after 才发出；事件时间规则会在
# 最后一个事件到达时立刻恢复（elapsed≈0），因此这个差值就是 wall 生效的证据。
if elapsed < wall_after - 1:
    print(
        f"ERROR: resolved 距 firing 仅 {elapsed:.1f}s，不像 wall after={wall_after}s 到点恢复",
        file=sys.stderr,
    )
    sys.exit(1)

print(f"3> 验证通过：停报后 {elapsed:.1f}s 由 wall 墙钟产生 resolved（无需新事件）")
PY

cat "$OUT"
