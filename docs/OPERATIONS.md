# CT 5526 (`LiveKitSIP`) — Inbound Operations & Architecture Runbook

This runbook documents the legacy Inbound IVR / AI Voice Agent stack running on CT 5526 (`/opt/livekit-DN/telp_experimental`).

---

## 1. Architecture & Process Map

| Component | Default Port | Role |
|---|---|---|
| **LiveKit Server** (`livekit`) | `:7880` (HTTP/WS) | Media router & room lifecycle for inbound SIP and AI/agent audio tracks. |
| **LiveKit SIP** (`livekit-sip`) | `:5060` (SIP) | Bridges inbound CUCM SIP trunks into LiveKit rooms and places outbound SIP legs (`add_sip_participant`) to human agent extensions. |
| **Inbound AI Worker** (`src/main.py start`) | `:8081` (worker HTTP) | LiveKit Agents worker (`JobExecutorType.THREAD`). Prewarms `faster-whisper`, runs Silero VAD + Whisper STT, Ollama LLM, Chatterbox TTS streaming, and `CallOrchestrator` transfer flow. |
| **ACD Webhook Receiver** (`src/webhook_receiver.py`) | `:8082` (FastAPI) | Receives inbound Cisco ACD callbacks (`POST /webhook/agent-ready`, `/webhook/{event_type}`), writes JSONL audit logs, and publishes `agent_ready:<sessionId>` events to Redis. |
| **Redis** (`redis-server`) | `:6379` | Local pub/sub bus delivering `agent_ready:<room_name>` notifications from `webhook_receiver.py` to `CallOrchestrator`. |

### External Dependencies

| Dependency | Purpose | Config Keys (`src/.env`) |
|---|---|---|
| **Ollama** | LLM chat responses & optional sentiment scoring | `OLLAMA_BASE_URL`, `OLLAMA_MODEL`, `OLLAMA_TIMEOUT` |
| **Chatterbox TTS** | Streaming neural TTS (`/audio/speech/stream`) | `CHATTERBOX_BASE_URL`, `CHATTERBOX_VOICE`, `CHATTERBOX_TIMEOUT` |
| **SQL Server** | Customer policy lookup (`DataPolis`) by caller phone | `DB_SERVER`, `DB_PORT`, `DB_NAME`, `DB_USER`, `DB_PASSWORD` |
| **Cisco ACD** | Human agent allocation (`next-agent`) & state updates (`agent-state`) | `ACD_NEXT_AGENT_URL`, `ACD_AGENT_STATE_URL`, `ACD_BEARER_TOKEN` |
| **n8n Webhook** | Outgoing per-turn transcript / sentiment webhook | `WEBHOOK_URL`, `WEBHOOK_TIMEOUT` |

> **Note on `webhook_receiver.py` + Redis vs n8n:**
> `WEBHOOK_URL` (n8n) is *outbound* (CT 5526 → n8n) for logging/sentiment only.
> `webhook_receiver.py` + Redis is *inbound* (Cisco ACD → CT 5526) and is required for queued human-agent transfers when `next-agent` returns `available: false` and ACD later pushes `event: "assigned"`.

---

## 2. Standard Startup & Health Checks

### Start / Stop / Status (tmux stack)

```bash
cd /opt/livekit-DN/telp_experimental/src

# Start Redis, webhook_receiver.py, worker (main.py start), Redis monitor, and log tail
./start_tmux.sh

# Check status from outside tmux
./start_tmux.sh status

# Stop all tmux-managed processes
./start_tmux.sh stop
```

### Quick Health Verification

```bash
# Redis
redis-cli ping

# Webhook receiver
curl -s http://localhost:8082/health

# LiveKit & LiveKit SIP systemd services
systemctl status livekit livekit-sip --no-pager
```

---

## 3. Troubleshooting & Log Inspection

### LiveKit / LiveKit SIP Logs (`journalctl`)

```bash
journalctl -u livekit -n 100 --no-pager
journalctl -u livekit-sip -n 100 --no-pager
journalctl -u livekit -u livekit-sip -f
```

### Capturing `tmux` Logs Without Scroll-Mode Issues

Instead of entering interactive `tmux` copy-mode (`Ctrl+B [`), dump pane history directly to stdout or a file:

```bash
# Last 500 lines of the AI worker pane
tmux capture-pane -t livekit:worker -p -S -500

# Last 200 lines of the webhook receiver pane
tmux capture-pane -t livekit:webhook -p -S -200

# Last 100 lines of the Redis PSUBSCRIBE pane
tmux capture-pane -t livekit:redis -p -S -100
```

### Runtime Data & Audit Logs (Local Only — Gitignored)

- Conversation transcripts: `src/resources/data/conversations/*.json`
- Outgoing webhook delivery logs: `src/resources/data/webhook/*.json`
- Incoming ACD webhook logs: `src/resources/data/webhook_incoming/*.jsonl`

---

## 4. DNS, `/etc/hosts`, and Gateway Requirements

### Internal Domains (`*.collab-bap-int.org`) & Split-Horizon DNS Root Cause

Both Cisco ACD (`jabberc.collab-bap-int.org`) and n8n (`n8n8.collab-bap-int.org`) must resolve cleanly on CT 5526.

**Confirmed Root Cause (Split-Horizon DNS):**
- CT 5526's default gateway (`10.10.10.2`) **already has full internet access**.
- However, `/etc/resolv.conf` lists internal DNS `nameserver 10.10.10.25` **before** `1.1.1.1` and `8.8.8.8`.
- `10.10.10.25` returns a definitive `rcode=3` (`NXDOMAIN`) for `jabberc.collab-bap-int.org` and `n8n8.collab-bap-int.org`. Because `NXDOMAIN` is an authoritative negative answer (not a timeout), glibc stops immediately and never falls back to `1.1.1.1` (which resolves both to Cloudflare edge `104.21.16.1` / `104.21.32.1`).

**Applied Workaround (`/etc/hosts` on CT 5526):**
Keep `10.10.10.25` in `/etc/resolv.conf` (for internal `collab.bap.int` hosts) and pin the Cloudflare edge IP in `/etc/hosts`:

```text
# Cloudflare edge for collab-bap-int.org (10.10.10.25 returns NXDOMAIN)
104.21.16.1 jabberc.collab-bap-int.org n8n8.collab-bap-int.org
```

*(Long-term alternative: add A/CNAME records for `*.collab-bap-int.org` on `10.10.10.25`, or reorder `1.1.1.1` above `10.10.10.25` in Proxmox CT 5526 → DNS if internal `collab.bap.int` lookups are not required.)*

**Verification on CT 5526:**

```bash
getent ahostsv4 jabberc.collab-bap-int.org n8n8.collab-bap-int.org
curl -Ik --max-time 5 https://jabberc.collab-bap-int.org/
curl -Ik --max-time 5 https://n8n8.collab-bap-int.org/
```

Expected: `getent` returns `104.21.16.1` and `curl -Ik` returns HTTP/2 headers (`403` on root `/` of `jabberc`, `200` on `n8n8`) rather than error `(6) Could not resolve host`.

### Gateway & ICMP Redirect Note (`10.10.10.2`)

CT 5526 routes default traffic via `default via 10.10.10.2 dev eth0 proto kernel onlink` with local subnet `10.10.10.0/24`. When troubleshooting intermittent timeouts or asymmetric routing to cross-VLAN endpoints (e.g., CUCM `172.28.70.x` or `*.collab-bap-int.org`), check:

```bash
ip route
ip route get <target-ip>
sysctl net.ipv4.conf.all.accept_redirects net.ipv4.conf.eth0.accept_redirects
```

If `10.10.10.2` issues ICMP redirects on the `10.10.10.0/24` LAN, verify whether host routes or firewall rules drop redirected flows before blaming application timeouts.

---

## 5. Automated Tests & Optional `systemd` Migration

### Run Offline Unit Test Suite

```bash
cd /opt/livekit-DN/telp_experimental
./venv/bin/python -m unittest discover -s tests -v
```

### Optional Migration from `tmux` to `systemd`

Production `systemd` unit templates are provided in `deploy/systemd/`:
- `deploy/systemd/livekit-inbound-worker.service`
- `deploy/systemd/livekit-inbound-webhook.service`

To switch from `start_tmux.sh` to `systemd`:

```bash
cd /opt/livekit-DN/telp_experimental/src && ./start_tmux.sh stop
cp /opt/livekit-DN/telp_experimental/deploy/systemd/*.service /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now livekit-inbound-webhook.service livekit-inbound-worker.service
journalctl -u livekit-inbound-worker -u livekit-inbound-webhook -f
```

