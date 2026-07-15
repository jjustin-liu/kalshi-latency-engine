# Co-located VPS (AWS us-east-2) — deploy notes

**Why:** our Mac sits ~120 ms (network round-trip) from Kalshi's servers in US-East.
A box in the same region cuts that to single-digit ms and lets us poll
continuously — putting us within ~50 ms of Kalshi's origin instead of ~300 ms.
That is the single most certain speed upgrade we have. **It does NOT help if the
bottleneck is upstream (Kalshi's own feed lag, market-maker speed, or a goal
pause)** — so gate the spend on what tomorrow's diagnostic + capture show.

**I cannot provision this for you** — it needs your AWS account, billing, and
an SSH keypair. Here's the whole thing, ~10 minutes:

## 1. Launch the instance
- AWS Console → EC2 → Launch instance → **Region: US East (Ohio) us-east-2**.
- AMI: Ubuntu Server 24.04 LTS. Type: `t3.small` (~$15/mo, plenty). Or `t4g.small` (ARM, cheaper).
- Create/download a keypair (`kalshi-vps.pem`). Security group: allow SSH (port 22) from your IP only.
- Launch. Note the **public IP**.

## 2. Ship the code + key
```bash
chmod 600 ~/Downloads/kalshi-vps.pem
scp -i ~/Downloads/kalshi-vps.pem -r "~/kalshi-latency-engine" ubuntu@<IP>:~/kalshi
# the private key is gitignored so scp it explicitly:
scp -i ~/Downloads/kalshi-vps.pem "~/kalshi-latency-engine/kalshi_private_key.pem" ubuntu@<IP>:~/kalshi/
```

## 3. Bootstrap + run the co-location test
```bash
ssh -i ~/Downloads/kalshi-vps.pem ubuntu@<IP> "cd kalshi && bash deploy/bootstrap_vps.sh"
```
This installs everything and prints the **RTT to Kalshi from the box**. Read that
number: if it's single-digit ms (vs our 120 ms), co-location is worth it and we
move live trading here. If it's still ~100 ms, us-east-2 isn't where Kalshi's
edge is and we skip it.

## 4. Run persistently
`deploy/kalshi-trader.service` is a systemd unit — edit the milestone/gamecode,
then `sudo cp` it into `/etc/systemd/system/`, `sudo systemctl enable --now
kalshi-trader`. Logs: `journalctl -u kalshi-trader -f`. A cloud box never sleeps,
so no `caffeinate`/`pmset` needed.
