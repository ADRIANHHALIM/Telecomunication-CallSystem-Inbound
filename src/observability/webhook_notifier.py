import json
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import requests

from config.settings import (
    WEBHOOK_ENABLED,
    WEBHOOK_LOG_DIR,
    WEBHOOK_TIMEOUT,
    WEBHOOK_URL,
)
from observability.logging import get_logger

logger = get_logger(__name__)

AGENT_AI = "Agent AI"
AGENT_HUMAN = "Agent Human"
SPEAKER_NASABAH = "nasabah"

_WEBHOOK_EXECUTOR = ThreadPoolExecutor(
    max_workers=2,
    thread_name_prefix="webhook-notifier",
)


class WebhookNotifier:
    def __init__(
        self,
        room_id: str = "",
        session_id: str = "",
        phone_number: str = "",
        extension: str = "",
        url: str = WEBHOOK_URL,
        output_dir: Path = WEBHOOK_LOG_DIR,
        timeout: float = WEBHOOK_TIMEOUT,
        enabled: bool = WEBHOOK_ENABLED,
    ):
        self._room_id = room_id or str(uuid.uuid4())
        self._session_id = session_id or self._room_id
        self._phone_number = phone_number
        self._extension = extension
        self._url = (url or "").strip()
        self._output_dir = Path(output_dir)
        self._timeout = timeout
        self._enabled = bool(enabled)

        self._deliveries: list[dict] = []
        self._lock = threading.Lock()
        self._file_path: Path | None = None
        self._started_at = datetime.now(timezone.utc)

    def send_customer(self, text: str) -> None:
        self._send(text, speaker=SPEAKER_NASABAH)

    def send_ai(self, text: str) -> None:
        self._send(text, speaker=AGENT_AI)

    def send_human_agent(self, text: str) -> None:
        self._send(text, speaker=AGENT_HUMAN)

    def _extract_short_session_id(self) -> str:
        if "_" in self._session_id:
            return self._session_id.rsplit("_", 1)[-1]
        return self._session_id

    def _extract_phone_number(self) -> str:
        if self._phone_number:
            return self._phone_number
        parts = self._session_id.split("_")
        if len(parts) >= 2:
            return parts[-2]
        return ""

    def _send(self, text: str, speaker: str) -> None:
        if not self._enabled or not self._url:
            return

        text = (text or "").strip()
        if not text:
            return

        try:
            _WEBHOOK_EXECUTOR.submit(self._send_worker, text, speaker)
        except Exception as exc:
            logger.warning(
                "Webhook submit failed | session_id=%s | speaker=%s | error=%s",
                self._extract_short_session_id(), speaker, exc,
            )

    def _send_worker(self, text: str, speaker: str) -> None:
        payload = {
            "session_id": self._extract_short_session_id(),
            "text": text,
            "phone_number": self._extract_phone_number(),
            "agent_name": speaker,
            "extension": self._extension,
            "date_time": datetime.now(timezone.utc).isoformat(),
        }

        entry = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "session_id": payload["session_id"],
            "text": payload["text"],
            "phone_number": payload["phone_number"],
            "agent_name": payload["agent_name"],
            "extension": payload["extension"],
            "status": "success",
            "http_code": None,
            "response_body": None,
            "error": None,
        }

        try:
            response = requests.post(
                self._url,
                headers={"Content-Type": "application/json"},
                data=json.dumps(payload, ensure_ascii=False),
                timeout=self._timeout,
            )
            entry["http_code"] = response.status_code
            entry["response_body"] = response.text[:1000]

            if not response.ok:
                entry["status"] = "failed"
                entry["error"] = f"HTTP {response.status_code}: {response.text[:500]}"
                logger.warning(
                    "Webhook non-2xx | code=%d | body=%s",
                    response.status_code, response.text[:300],
                )
            else:
                logger.info(
                    "Webhook sent | session_id=%s | speaker=%s",
                    payload["session_id"], speaker,
                )
        except requests.Timeout:
            entry["status"] = "failed"
            entry["error"] = f"timeout setelah {self._timeout}s"
            logger.warning(
                "Webhook timeout | session_id=%s | timeout=%ss",
                payload["session_id"], self._timeout,
            )
        except Exception as exc:
            entry["status"] = "failed"
            entry["error"] = str(exc)
            logger.warning(
                "Webhook request failed | session_id=%s | speaker=%s | error=%s",
                payload["session_id"], speaker, exc,
            )

        with self._lock:
            self._deliveries.append(entry)

        self._persist()

    def _persist(self) -> None:
        try:
            target = self._build_default_path()
            target.parent.mkdir(parents=True, exist_ok=True)
            payload = {
                "room_id": self._room_id,
                "session_id": self._session_id,
                "webhook_url": self._url,
                "deliveries": list(self._deliveries),
            }
            target.write_text(
                json.dumps(payload, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
            logger.debug(
                "Webhook log persisted | file=%s | deliveries=%d",
                target, len(self._deliveries),
            )
        except Exception:
            logger.exception("Failed to persist webhook log JSON")

    def _build_default_path(self) -> Path:
        if self._file_path is None:
            timestamp = self._started_at.strftime("%Y%m%dT%H%M%S%f")
            safe_session = "".join(
                c if c.isalnum() or c in ("-", "_") else "_"
                for c in self._session_id
            )
            filename = f"{timestamp}_{safe_session}.json"
            self._file_path = self._output_dir / filename
        return self._file_path

    def set_extension(self, extension: str) -> None:
        self._extension = extension