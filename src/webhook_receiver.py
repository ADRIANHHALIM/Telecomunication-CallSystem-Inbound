"""Webhook receiver untuk notifikasi dari backend ACD.

Menerima berbagai event dari backend (agent_ready, queue_updated, assigned, dll)
dan meneruskannya ke Redis pub/sub dengan channel:
    agent_ready:<sessionId>
"""

import json
from datetime import datetime, timezone
from pathlib import Path

from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse

from config.redis_client import get_redis
from config.settings import (
    WEBHOOK_RECEIVER_HOST,
    WEBHOOK_RECEIVER_LOG_DIR,
    WEBHOOK_RECEIVER_LOG_ENABLED,
    WEBHOOK_RECEIVER_PORT,
    WEBHOOK_RECEIVER_TOKEN,
)
from observability.logging import get_logger

logger = get_logger(__name__)

app = FastAPI(title="LiveKit ACD Webhook Receiver")

WEBHOOK_RECEIVER_LOG_DIR.mkdir(parents=True, exist_ok=True)


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _append_to_log_file(payload: dict, event_type: str) -> Path:
    date_str = datetime.now(timezone.utc).strftime("%Y%m%d")
    log_file = WEBHOOK_RECEIVER_LOG_DIR / f"{date_str}_{event_type}.jsonl"
    entry = {
        "received_at": _now_iso(),
        "event_type": event_type,
        "payload": payload,
    }
    with log_file.open("a", encoding="utf-8") as f:
        f.write(json.dumps(entry, ensure_ascii=False) + "\n")
    return log_file


def _check_auth(authorization: str | None) -> None:
    if not WEBHOOK_RECEIVER_TOKEN:
        return
    expected = f"Bearer {WEBHOOK_RECEIVER_TOKEN}"
    if authorization != expected:
        raise HTTPException(status_code=401, detail="Invalid or missing token")


def _extract_fields(payload: dict) -> dict:
    event_type = payload.get("event") or "unknown"

    session_id = payload.get("sessionId") or payload.get("session_id")
    data = payload.get("data") or {}
    if not session_id and isinstance(data, dict):
        session_id = data.get("sessionId") or data.get("roomName")

    extension = None
    if isinstance(data, dict):
        extension = data.get("extension") or data.get("agentId")
    if not extension:
        extension = payload.get("extension") or payload.get("agentId")

    return {
        "event_type": str(event_type),
        "session_id": str(session_id) if session_id else "",
        "extension": str(extension) if extension else "",
        "raw_event": event_type,
        "raw_data": data,
    }


async def _publish_to_redis(session_id: str, payload: dict) -> int:
    if not session_id:
        logger.warning("Skip Redis publish: sessionId missing")
        return 0

    channel = f"agent_ready:{session_id}"
    try:
        r = get_redis()
        count = await r.publish(channel, json.dumps(payload, ensure_ascii=False))
        return count
    except Exception:
        logger.exception("Failed to publish to Redis | channel=%s", channel)
        return 0


@app.get("/health")
async def health():
    redis_ok = False
    try:
        r = get_redis()
        await r.ping()
        redis_ok = True
    except Exception:
        logger.exception("Redis ping failed during health check")

    return {
        "status": "ok" if redis_ok else "degraded",
        "timestamp": _now_iso(),
        "auth_enabled": bool(WEBHOOK_RECEIVER_TOKEN),
        "redis_connected": redis_ok,
    }


@app.post("/webhook/agent-ready")
async def agent_ready(
    request: Request,
    authorization: str | None = Header(default=None, alias="Authorization"),
):
    _check_auth(authorization)

    try:
        payload = await request.json()
    except Exception:
        raw = (await request.body()).decode("utf-8", "replace")
        payload = {"_raw": raw}

    fields = _extract_fields(payload)

    logger.info(
        "WEBHOOK RECEIVED | event=%s | session=%s | extension=%s | payload=%s",
        fields["event_type"],
        fields["session_id"] or "(missing)",
        fields["extension"] or "(missing)",
        json.dumps(payload, ensure_ascii=False)[:1000],
    )

    if WEBHOOK_RECEIVER_LOG_ENABLED:
        try:
            log_file = _append_to_log_file(payload, "webhook")
            logger.info("Webhook logged to %s", log_file)
        except Exception:
            logger.exception("Failed to write webhook log")

    subscribers = await _publish_to_redis(fields["session_id"], payload)

    logger.info(
        "Redis published | channel=agent_ready:%s | subscribers=%d",
        fields["session_id"] or "(none)",
        subscribers,
    )

    return JSONResponse(
        status_code=200,
        content={
            "status": "ok",
            "received_at": _now_iso(),
            "event": fields["event_type"],
            "session_id": fields["session_id"],
            "extension": fields["extension"],
            "published_to_redis": subscribers > 0,
            "subscribers": subscribers,
        },
    )


@app.post("/webhook/{event_type}")
async def generic_webhook(
    event_type: str,
    request: Request,
    authorization: str | None = Header(default=None, alias="Authorization"),
):
    _check_auth(authorization)

    try:
        payload = await request.json()
    except Exception:
        raw = (await request.body()).decode("utf-8", "replace")
        payload = {"_raw": raw}

    fields = _extract_fields(payload)

    logger.info(
        "WEBHOOK RECEIVED | path=%s | event=%s | session=%s | payload=%s",
        event_type,
        fields["event_type"],
        fields["session_id"] or "(missing)",
        json.dumps(payload, ensure_ascii=False)[:1000],
    )

    if WEBHOOK_RECEIVER_LOG_ENABLED:
        try:
            _append_to_log_file(payload, event_type)
        except Exception:
            logger.exception("Failed to write webhook log")

    subscribers = await _publish_to_redis(fields["session_id"], payload)

    return {
        "status": "ok",
        "event_type": event_type,
        "received_at": _now_iso(),
        "session_id": fields["session_id"],
        "extension": fields["extension"],
        "published_to_redis": subscribers > 0,
        "subscribers": subscribers,
    }


def main():
    import uvicorn

    logger.info(
        "Starting webhook receiver | host=%s | port=%d | auth=%s",
        WEBHOOK_RECEIVER_HOST,
        WEBHOOK_RECEIVER_PORT,
        "enabled" if WEBHOOK_RECEIVER_TOKEN else "disabled",
    )
    uvicorn.run(
        app,
        host=WEBHOOK_RECEIVER_HOST,
        port=WEBHOOK_RECEIVER_PORT,
        log_level="info",
        access_log=True,
    )


if __name__ == "__main__":
    main()