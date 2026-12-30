import json
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path

from config.settings import CONVERSATIONS_DIR
from observability.logging import get_logger

logger = get_logger(__name__)

SPEAKER_NASABAH = "nasabah"
SPEAKER_AGENT = "agent"
SPEAKER_AGENT_ID = 1
SPEAKER_NASABAH_ID = 0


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

        self._conversation: list[dict] = []
        self._lock = threading.Lock()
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

    def save(self, file_path: Path | None = None) -> Path:
        target = file_path or self._build_default_path()
        target.parent.mkdir(parents=True, exist_ok=True)
        payload = self.to_dict()
        target.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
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
        try:
            target = self._build_default_path()
            target.parent.mkdir(parents=True, exist_ok=True)
            payload = self.to_dict()
            target.write_text(
                json.dumps(payload, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
            logger.info(
                "Conversation persisted | file=%s | messages=%d",
                target, len(payload["conversation"]),
            )
        except Exception:
            logger.exception("Failed to persist conversation JSON")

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