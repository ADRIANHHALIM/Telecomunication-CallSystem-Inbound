import json
import os
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

from config.settings import CONVERSATIONS_DIR
from observability.logging import get_logger

logger = get_logger(__name__)

SPEAKER_NASABAH = "nasabah"
SPEAKER_AGENT = "agent"
SPEAKER_AGENT_ID = 1
SPEAKER_NASABAH_ID = 0

_LOG_WRITER_EXECUTOR = ThreadPoolExecutor(
    max_workers=1,
    thread_name_prefix="conv-logger",
)


class ConversationLogger:
    def __init__(
        self,
        room_id: str = "",
        session_id: str = "",
        transfer_extension: str = "",
        output_dir: Path = CONVERSATIONS_DIR,
    ):
        self._room_id = room_id or str(uuid.uuid4())
        self._session_id = session_id or self._room_id
        self._transfer_extension = transfer_extension
        self._output_dir = Path(output_dir)

        self._human_agent_active = False
        self._human_agent_identity = ""
        self._transfer_requested = False
        self._transfer_in_progress = False
        self._extracted_identity: dict[str, str] = {}

        self._conversation: list[dict] = []
        self._lock = threading.Lock()
        self._write_lock = threading.Lock()
        self._last_future = None
        self._file_path: Path | None = None
        self._started_at = datetime.now(timezone.utc)

    def log_customer(self, text: str) -> None:
        self._append(SPEAKER_NASABAH, SPEAKER_NASABAH_ID, text)

    def log_ai(self, text: str) -> None:
        self._append(SPEAKER_AGENT, SPEAKER_AGENT_ID, text)

    def log_human_agent(self, text: str) -> None:
        self._append(SPEAKER_AGENT, SPEAKER_AGENT_ID, text)

    def set_transfer_requested(self, value: bool = True) -> None:
        self._transfer_requested = value
        self._persist()

    def set_transfer_in_progress(self, value: bool = True) -> None:
        self._transfer_in_progress = value
        self._persist()

    def set_human_agent_active(self, identity: str = "") -> None:
        self._human_agent_active = True
        self._human_agent_identity = identity
        self._persist()

    def set_extracted_identity(self, identity: dict | None) -> None:
        if isinstance(identity, dict):
            self._extracted_identity = {
                str(k): str(v) for k, v in identity.items() if v is not None
            }
            self._persist()

    def _atomic_write_json(self, target: Path, payload: dict) -> None:
        with self._write_lock:
            target.parent.mkdir(parents=True, exist_ok=True)
            tmp_path = target.with_suffix(f".{threading.get_ident()}.tmp")
            tmp_path.write_text(
                json.dumps(payload, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
            os.replace(tmp_path, target)

    def save(self, file_path: Path | None = None) -> Path:
        if self._last_future is not None:
            try:
                self._last_future.result(timeout=2.0)
            except Exception:
                pass
        target = file_path or self._build_default_path()
        payload = self.to_dict()
        self._atomic_write_json(target, payload)
        logger.info(
            "Conversation saved | file=%s | messages=%d",
            target, len(payload["conversation"]),
        )
        return target

    def to_dict(self) -> dict:
        with self._lock:
            return {
                "room_id": self._room_id,
                "session_id": self._session_id,
                "human_agent_active": self._human_agent_active,
                "human_agent_identity": self._human_agent_identity,
                "transfer_requested": self._transfer_requested,
                "transfer_in_progress": self._transfer_in_progress,
                "transfer_extension": self._transfer_extension,
                "extracted_identity": dict(self._extracted_identity),
                "conversation": list(self._conversation),
            }

    def _append(self, speaker: str, speaker_id: int, text: str) -> None:
        text = (text or "").strip()
        if not text:
            return
        entry = {
            "speaker": speaker,
            "speaker_id": speaker_id,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "text": text,
        }
        with self._lock:
            self._conversation.append(entry)
        self._persist()

    def _persist(self) -> None:
        target = self._build_default_path()
        payload = self.to_dict()

        def _write() -> None:
            try:
                self._atomic_write_json(target, payload)
                logger.info(
                    "Conversation persisted | file=%s | messages=%d",
                    target, len(payload["conversation"]),
                )
            except Exception:
                logger.exception("Failed to persist conversation JSON")

        try:
            self._last_future = _LOG_WRITER_EXECUTOR.submit(_write)
        except Exception:
            _write()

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

    def set_transfer_extension(self, extension: str) -> None:
        self._transfer_extension = extension
        self._persist()