#!/usr/bin/env bash
# Turnkey bootstrap for a fresh Ubuntu 22.04/24.04 box in AWS us-east-2.
# Run AS the ubuntu user on the box after you've scp'd the repo + key to it.
#
#   scp -r "kalshi speed" ubuntu@<IP>:~/kalshi
#   scp kalshi_private_key.pem ubuntu@<IP>:~/kalshi/
#   ssh ubuntu@<IP> "cd kalshi && bash deploy/bootstrap_vps.sh"
#
# It installs uv+python, then MEASURES round-trip latency to Kalshi from the box.
# That number is the whole point of the VPS — if it's not << the ~120ms we get
# from the Mac, co-location isn't buying us anything and we stop here.
set -euo pipefail
cd "$(dirname "$0")/.."

echo "== installing uv =="
curl -LsSf https://astral.sh/uv/install.sh | sh
export PATH="$HOME/.local/bin:$PATH"

echo "== syncing deps =="
uv sync 2>/dev/null || uv pip install httpx cryptography python-dotenv

echo "== securing key =="
chmod 600 kalshi_private_key.pem 2>/dev/null || echo "  (put the .pem here + point .env at it)"

echo "== MEASURING RTT to Kalshi from this box (the co-location test) =="
uv run python - <<'PY'
import time, httpx
url="https://external-api.kalshi.com/trade-api/v2/exchange/status"
with httpx.Client(timeout=8) as h:
    h.get(url)  # warm
    ts=[]
    for _ in range(8):
        t=time.perf_counter(); h.get(url); ts.append((time.perf_counter()-t)*1000)
        time.sleep(0.2)
    ts.sort()
    print(f"  RTT min={ts[0]:.0f}ms  median={ts[len(ts)//2]:.0f}ms  max={ts[-1]:.0f}ms")
    print("  (Mac baseline was ~120ms. If this is single-digit ms, co-location is a real win.)")
PY

echo "== done. To run the trader here (only after the RTT test looks good): =="
echo "   uv run python -m kalshi_speed.tools.goal_advance_live <MILESTONE_ID> <GAMECODE>"
echo "   (persist it with the systemd unit in deploy/kalshi-trader.service)"
