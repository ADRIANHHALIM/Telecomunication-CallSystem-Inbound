# CT 5526 (`LiveKitSIP`) — End-to-End Verification Log

Date: `2026-12-30`
Branch: `main` (Phase 0–3.1 fixes active: `738cf9d`, `af2f061`, `4d45f6f`, `ef7ed91`)

---

## 1. Verified Runtime Process & Port Inventory

Clean restart via `src/start_tmux.sh` confirmed zero duplicate workers:

| Process / Service | Status | Listening Port |
|---|---|---|
| `livekit.service` (`livekit-server`) | `active` | `:7880` |
| `livekit-sip.service` (`livekit-sip`) | `active` | `:5060` |
| `redis-server.service` | `active` | `:6379` |
| `main.py start` (1x worker, Whisper `large-v3` CUDA `float16`) | running (tmux `livekit:worker`) | `:8081` |
| `webhook_receiver.py` (1x FastAPI receiver) | running (tmux `livekit:webhook`) | `:8082` (`{"status":"ok","redis_connected":true}`) |

---

## 2. Before vs After Latency & Component Verification

### Pre-Fix Baseline (`2026-12-30` before Phase 2)
Measured from anonymized Dec 30 baseline conversation logs:
- Normal AI turn latency (customer transcript logged → AI first chunk logged): **3.1–8.9s**
- Post-transfer-attempt AI turn latency (while `_sentiment_loop` competed on Ollama `gemma4:e4b` + synchronous `requests.post` DNS failures blocked the event loop twice per turn): **10.5–15.1s**
- Outgoing `n8n8.collab-bap-int.org` webhook: **100% failed** (`Errno -2: Name or service not known`), blocking asyncio loop twice per turn.
- Human-agent transfer: **Failed & locked out** for 180s (`transfer_triggered` remained `True` after DNS failure on `jabberc.collab-bap-int.org`).

### Post-Fix Verification (`2026-12-30 16:41–16:43`)
1. **Worker Startup & Warm-up**:
   - Whisper `large-v3` (`cuda`, `float16`) prewarmed in **6.46s**; worker registered cleanly with LiveKit (`http://localhost:7880`).
2. **Live Inbound Call (`16:42:51`–`16:43:52`, anonymized room `ava-call_<ext>_r6wy4apnvkBR`)**:
   - **SQL Server Policy Lookup (`DataPolis`)**: succeeded in **<1s**.
   - **Greeting Playback (`greeting.wav`)**: completed in **~3s**.
   - **Chatterbox TTS Streaming Warm-up**: HTTP `200`, headers in **0.024s**, first PCM yield (**TTFA**) in **1.446s**, total **1.456s**.
   - **Silero VAD + Whisper STT (`WHISPER_BEAM_SIZE=1`, `WHISPER_VAD_FILTER=false`, `VAD_MIN_SILENCE_DURATION=0.65`)**: transcribed 1.75s speech segment in **<1s**.
   - **Call Transcript Note**: The only captured utterance (`"Terima kasih."`) matched `config/ignored_speech.json` (118 ignored phrases), so `CallOrchestrator` intentionally ignored it (`messages=0`). No LLM turn or transfer keyword was triggered during this short call, and cleanup (`ai_agent.aclose()`, `Chatterbox HTTP client closed`) exited cleanly on hangup.
   - *Follow-up live test recommended*: Place a multi-turn call with a non-ignored question + `"bicara dengan agent"` to capture live post-fix LLM turn latency and end-to-end SIP transfer (`ST_BoWTpndaWTSR`).

---

## 3. Non-Blocking `WebhookNotifier` & Network Verification (`n8n8` & `jabberc`)

- **Split-Horizon DNS Fix**: Added `104.21.16.1 jabberc.collab-bap-int.org n8n8.collab-bap-int.org` to `/etc/hosts` on CT 5526 (existing gateway `10.10.10.2` already routes to the internet; `10.10.10.25` was returning `NXDOMAIN`).
- **Live HTTPS Reachability (`curl -Ik --max-time 5`)**:
  - `https://n8n8.collab-bap-int.org/` → **`HTTP/2 200`** (Cloudflare)
  - `https://jabberc.collab-bap-int.org/` → **`HTTP/2 403`** (Cloudflare / ASP.NET — host reachable, API endpoint requires Bearer auth + POST)
- **`WebhookNotifier` Non-Blocking Smoke Test**:
  - `WEBHOOK_ENABLED=false`: `send_customer` + `send_ai` returned in **`0.001ms`** (no-op).
  - `WEBHOOK_ENABLED=true` (unresolvable host): offloaded to bounded `ThreadPoolExecutor(max_workers=2)` and returned in **`0.740ms`** without blocking the asyncio event loop.

---

## 4. Human-Agent Transfer & ACD Verification (`Step 3.1`)

- **Retry Lockout Prevention (`agent_allocator.py` + `call_orchestrator.py`)**:
  - Verified via `httpx.MockTransport` unit tests:
    - Simulated `ConnectError` / DNS error → `request_next_agent()` returns `None` → `CallOrchestrator` resets `transfer_triggered = False` without entering `_start_webhook()` (caller can retry immediately).
    - Simulated HTTP `200 {"available": false}` → returns `{"available": False, "queued": True, ...}` → enters `_start_webhook()` cleanly.
    - Simulated HTTP `200 {"available": true, "extension": "1010"}` → proceeds directly to SIP transfer (`ST_BoWTpndaWTSR`).
- **`DROPPED` State Room ID Fix**:
  - Verified `_notify_dropped()` now sends `session_id=transfer_handler.ctx.room.name` and `dialog_id=transfer_handler.ctx.room.name`, matching `TALKING`.
- **Sentiment Contention Eliminated**:
  - Confirmed `SENTIMENT_ENABLED=false` in runtime `src/.env` and `_sentiment_loop()` is skipped when disabled.

---

## 5. Live Multi-Turn & Transfer Test (`2026-12-30 16:56–16:58`, Room `ava-call_<ext>_27FbLB9NGQhb`)

- **Post-Fix AI Turn Latency**: **`2.26s`** (`09:56:54.967` `"Halo?"` → `09:56:57.228` AI first PCM chunk), down from **3.1–8.9s** (normal) and **10.5–15.1s** (post-transfer spike) pre-fix.
- **Audio & VAD (`VAD_ACTIVATION_THRESHOLD=0.3`)**: Clean speech capture (`peak=19482–25144`, `rms_dbfs=-16 to -33 dBFS`) with 2s audio telemetry active.
- **Non-Blocking Outgoing Webhook (`n8n8.collab-bap-int.org`)**: `Webhook sent` succeeded on every turn without blocking audio.
- **ACD Allocation & Chatwoot**: `request_next_agent()` succeeded via `jabberc.collab-bap-int.org`, allocated agent `4032` (`team=Team_Outbound`), and Chatwoot created a new case.
- **CUCM Outbound SIP Finding (`SIP 404: Not Found`)**:
  - `livekit-sip` sent outbound `INVITE` via `ST_BoWTpndaWTSR` (`11002` → `4032@172.28.70.130`), and CUCM returned `SIP 404: Not Found` in 13 ms (requires verifying `4032` SIP registration on CUCM and/or LiveKit SIP trunk Inbound CSS).
- **Transfer Rollback Fix (`Step 3.5`)**:
  - Added `_rollback_failed_transfer()` in `CallOrchestrator`: when SIP transfer fails or `agent_participant` is not present in the room, the worker now notifies ACD `state="DROPPED"` with `ctx.room.name` (releasing `RESERVED`), re-enables `ai_agent.enable()`, and resets `transfer_triggered = False` + `set_transfer_requested(False)` so the AI resumes answering and transfer can be retried.

