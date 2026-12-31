"""Pusat konfigurasi aplikasi. Membaca .env sekali saat import."""

import json
import os
from pathlib import Path

from dotenv import load_dotenv

_SRC_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(_SRC_ROOT / ".env")


def _bool(key: str, default: bool = False) -> bool:
    val = os.getenv(key)
    if val is None:
        return default
    return val.strip().lower() in ("1", "true", "yes", "y", "on")


def _int(key: str, default: int) -> int:
    try:
        return int(os.getenv(key, str(default)))
    except (TypeError, ValueError):
        return default


def _float(key: str, default: float) -> float:
    try:
        return float(os.getenv(key, str(default)))
    except (TypeError, ValueError):
        return default


def _str(key: str, default: str = "") -> str:
    val = os.getenv(key)
    return default if val is None else val


# ============================================================
# PATH & DIRECTORIES
# ============================================================
SRC_ROOT = _SRC_ROOT
AUDIO_DIR = _SRC_ROOT / "resources" / "audio"
GREETINGS_DIR = AUDIO_DIR / "greetings"
PROMPTS_DIR = _SRC_ROOT / "realtime" / "TTS" / "prompts"
CONVERSATIONS_DIR = _SRC_ROOT / "resources" / "data" / "conversations"
WEBHOOK_LOG_DIR = _SRC_ROOT / "resources" / "data" / "webhook"

GREETING_FILE = _str("GREETING_FILE", "greeting.wav")
AGENT_BUSY_FILE = _str("AGENT_BUSY_FILE", "agent_busy.wav")
GREETING_PATH = AUDIO_DIR / GREETING_FILE
AGENT_BUSY_PATH = AUDIO_DIR / AGENT_BUSY_FILE

TRANSFER_KEYWORDS_FILE = _SRC_ROOT / "config" / "transfer_keywords.json"
IGNORED_SPEECH_FILE = _SRC_ROOT / "config" / "ignored_speech.json"
SENTIMENT_PROMPT_FILE = _SRC_ROOT / "config" / "sentiment_prompt.txt"

# ============================================================
# LOGGING
# ============================================================
LOG_LEVEL = _str("LOG_LEVEL", "INFO").upper()
LOG_FORMAT = _str(
    "LOG_FORMAT",
    "%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
LOG_DATEFMT = _str("LOG_DATEFMT", "%Y-%m-%d %H:%M:%S")

# ============================================================
# DATABASE (SQL Server via FreeTDS)
# ============================================================
DB_SERVER = _str("DB_SERVER", "10.10.10.133")
DB_PORT = _int("DB_PORT", 1433)
DB_NAME = _str("DB_NAME", "livekit")
DB_USER = _str("DB_USER", "sa")
DB_PASSWORD = _str("DB_PASSWORD", "")
DB_DRIVER = _str("DB_DRIVER", "FreeTDS")
DB_TDS_VERSION = _str("DB_TDS_VERSION", "7.0")
DB_TIMEOUT = _int("DB_TIMEOUT", 5)
POLICY_LOOKUP_SKIP_EXTENSIONS = frozenset(
    ext.strip()
    for ext in _str("POLICY_LOOKUP_SKIP_EXTENSIONS", "").split(",")
    if ext.strip()
)

# ============================================================
# CALLER IDENTITY EXTRACTION (pre-transfer ACD reconciliation)
# ============================================================
CALLER_EXTRACT_ENABLED = _bool("CALLER_EXTRACT_ENABLED", True)
CALLER_EXTRACT_TIMEOUT = _float("CALLER_EXTRACT_TIMEOUT", 2.5)

# ============================================================
# ACD (Cisco)
# ============================================================
ACD_NEXT_AGENT_URL = _str(
    "ACD_NEXT_AGENT_URL",
    "https://jabberc.collab-bap-int.org/cticonnacd/acd/acd/next-agent",
)
ACD_AGENT_STATE_URL = _str(
    "ACD_AGENT_STATE_URL",
    "https://jabberc.collab-bap-int.org/cticonnacd/acd/acd/agent-state",
)
ACD_TEAM_NAME = _str("ACD_TEAM_NAME", "Team_Outbound")
ACD_TIMEOUT = _float("ACD_TIMEOUT", 10.0)
ACD_BEARER_TOKEN = _str("ACD_BEARER_TOKEN", "")

ACD_PRIORITY_DEFAULT = _int("ACD_PRIORITY_DEFAULT", 3)
ACD_PRIORITY_VIP = _int("ACD_PRIORITY_VIP", 2)
ACD_PRIORITY_URGENT = _int("ACD_PRIORITY_URGENT", 1)

# ============================================================
# SIP / CUCM
# ============================================================
SIP_TRUNK_ID = _str("SIP_TRUNK_ID", "ST_BoWTpndaWTSR")
SIP_CUCM_IP = _str("SIP_CUCM_IP", "172.28.70.130")
SIP_DEFAULT_EXTENSION = _str("SIP_DEFAULT_EXTENSION", "1010")
SIP_DIALTONE = _bool("SIP_DIALTONE", False)
SIP_TRANSFER_RING_TIMEOUT = _float("SIP_TRANSFER_RING_TIMEOUT", 25.0)

# ============================================================
# OLLAMA (LLM)
# ============================================================
OLLAMA_BASE_URL = _str("OLLAMA_BASE_URL", "http://10.10.10.84:11434")
OLLAMA_MODEL = _str("OLLAMA_MODEL", "gemma4:e4b")
OLLAMA_TIMEOUT = _float("OLLAMA_TIMEOUT", 60.0)
OLLAMA_THINK = _bool("OLLAMA_THINK", False)
OLLAMA_NUM_PREDICT = _int("OLLAMA_NUM_PREDICT", 120)
OLLAMA_MAX_HISTORY_MESSAGES = _int("OLLAMA_MAX_HISTORY_MESSAGES", 12)
OLLAMA_STREAM = _bool("OLLAMA_STREAM", True)

# ============================================================
# TTS
# ============================================================
TTS_ENGINE = _str("TTS_ENGINE", "chatterbox").lower()

CHATTERBOX_BASE_URL = _str("CHATTERBOX_BASE_URL", "http://10.10.10.13:4123")
CHATTERBOX_VOICE = _str("CHATTERBOX_VOICE", "VoiceOver_CW")
CHATTERBOX_SPEED = _float("CHATTERBOX_SPEED", 1.0)
CHATTERBOX_EXAGGERATION = _float("CHATTERBOX_EXAGGERATION", 0.25)
CHATTERBOX_CFG_WEIGHT = _float("CHATTERBOX_CFG_WEIGHT", 1.0)
CHATTERBOX_TEMPERATURE = _float("CHATTERBOX_TEMPERATURE", 0.05)
CHATTERBOX_TIMEOUT = _float("CHATTERBOX_TIMEOUT", 60.0)
CHATTERBOX_MAX_CONNECTIONS = _int("CHATTERBOX_MAX_CONNECTIONS", 20)
CHATTERBOX_MAX_KEEPALIVE = _int("CHATTERBOX_MAX_KEEPALIVE", 20)
CHATTERBOX_STREAM_CHUNK_SIZE = _int("CHATTERBOX_STREAM_CHUNK_SIZE", 8192)

PIPER_MODEL_DIR = _str(
    "PIPER_MODEL_DIR",
    str(_SRC_ROOT / "model" / "piper" / "id" / "id_ID" / "news_tts" / "medium"),
)
PIPER_MODEL_NAME = _str("PIPER_MODEL_NAME", "")
PIPER_BIN = _str("PIPER_BIN", "")
PIPER_LENGTH_SCALE = _float("PIPER_LENGTH_SCALE", 1.0)
PIPER_TIMEOUT = _int("PIPER_TIMEOUT", 30)

# ============================================================
# WHISPER (STT)
# ============================================================
WHISPER_MODEL = _str("WHISPER_MODEL", "large-v3")
WHISPER_DEVICE = _str("WHISPER_DEVICE", "cuda")
WHISPER_COMPUTE_TYPE = _str("WHISPER_COMPUTE_TYPE", "float16")
WHISPER_LANGUAGE = _str("WHISPER_LANGUAGE", "id")
WHISPER_BEAM_SIZE = _int("WHISPER_BEAM_SIZE", 5)
WHISPER_VAD_FILTER = _bool("WHISPER_VAD_FILTER", False)

# ============================================================
# VAD (Silero)
# ============================================================
VAD_SAMPLE_RATE = _int("VAD_SAMPLE_RATE", 16000)
VAD_FORCE_CPU = _bool("VAD_FORCE_CPU", True)
VAD_MIN_SPEECH_DURATION = _float("VAD_MIN_SPEECH_DURATION", 0.05)
VAD_MIN_SILENCE_DURATION = _float("VAD_MIN_SILENCE_DURATION", 1.5)
VAD_PREFIX_PADDING_DURATION = _float("VAD_PREFIX_PADDING_DURATION", 0.5)
VAD_ACTIVATION_THRESHOLD = _float("VAD_ACTIVATION_THRESHOLD", 0.35)

BARGEIN_START_MIN_DURATION = _float("BARGEIN_START_MIN_DURATION", 0.10)
BARGEIN_START_MIN_INTERVAL = _float("BARGEIN_START_MIN_INTERVAL", 0.25)
BARGEIN_MIN_SPEECH_DURATION = _float("BARGEIN_MIN_SPEECH_DURATION", 0.35)
BARGEIN_EOS_MIN_INTERVAL = _float("BARGEIN_EOS_MIN_INTERVAL", 0.3)

# ============================================================
# AUDIO OUTPUT
# ============================================================
OUTPUT_SAMPLE_RATE = _int("OUTPUT_SAMPLE_RATE", 24000)
OUTPUT_CHANNELS = _int("OUTPUT_CHANNELS", 1)
OUTPUT_SAMPLES_PER_FRAME = _int("OUTPUT_SAMPLES_PER_FRAME", 480)

# ============================================================
# AUDIO STREAM (input)
# ============================================================
AUDIO_INPUT_SAMPLE_RATE = _int("AUDIO_INPUT_SAMPLE_RATE", 48000)
AUDIO_INPUT_CHANNELS = _int("AUDIO_INPUT_CHANNELS", 2)

# ============================================================
# WEBHOOK (outgoing — sentiment analysis)
# ============================================================
WEBHOOK_ENABLED = _bool("WEBHOOK_ENABLED", True)
WEBHOOK_URL = _str(
    "WEBHOOK_URL",
    "https://n8n8.collab-bap-int.org/webhook/sentiment-analysis-idevo",
)
WEBHOOK_TIMEOUT = _float("WEBHOOK_TIMEOUT", 3.0)

# ============================================================
# WEBHOOK RECEIVER (incoming — dari backend ACD)
# ============================================================
WEBHOOK_RECEIVER_HOST = _str("WEBHOOK_RECEIVER_HOST", "0.0.0.0")
WEBHOOK_RECEIVER_PORT = _int("WEBHOOK_RECEIVER_PORT", 8082)
WEBHOOK_RECEIVER_TOKEN = _str("WEBHOOK_RECEIVER_TOKEN", "")
WEBHOOK_RECEIVER_LOG_DIR = _SRC_ROOT / "resources" / "data" / "webhook_incoming"
WEBHOOK_RECEIVER_LOG_ENABLED = _bool("WEBHOOK_RECEIVER_LOG_ENABLED", True)

# ============================================================
# REDIS (untuk webhook pub/sub)
# ============================================================
REDIS_HOST = _str("REDIS_HOST", "localhost")
REDIS_PORT = _int("REDIS_PORT", 6379)
REDIS_DB = _int("REDIS_DB", 0)
REDIS_PASSWORD = _str("REDIS_PASSWORD", "")

# ============================================================
# LIVEKIT WORKER
# ============================================================
WORKER_INITIALIZE_TIMEOUT = _int("WORKER_INITIALIZE_TIMEOUT", 60)
WORKER_NUM_IDLE_PROCESSES = _int("WORKER_NUM_IDLE_PROCESSES", 1)

# ============================================================
# WEBHOOK LISTENER (waiting for agent)
# ============================================================
POLLING_INTERVAL_SECONDS = _float("POLLING_INTERVAL_SECONDS", 5.0)
POLLING_TIMEOUT_SECONDS = _float("POLLING_TIMEOUT_SECONDS", 180.0)
POLLING_USE_ADAPTIVE = _bool("POLLING_USE_ADAPTIVE", False)

# ============================================================
# SENTIMENT ANALYSIS
# ============================================================
SENTIMENT_ENABLED = _bool("SENTIMENT_ENABLED", True)
SENTIMENT_MODEL = _str("SENTIMENT_MODEL", "gemma4:e4b")
SENTIMENT_TIMEOUT = _float("SENTIMENT_TIMEOUT", 15.0)
SENTIMENT_CONTEXT_MESSAGES = _int("SENTIMENT_CONTEXT_MESSAGES", 5)
SENTIMENT_COOLDOWN_SECONDS = _float("SENTIMENT_COOLDOWN_SECONDS", 5.0)
SENTIMENT_MIN_CHARS = _int("SENTIMENT_MIN_CHARS", 10)

SENTIMENT_DURATION_LEVEL1_MIN = _int("SENTIMENT_DURATION_LEVEL1_MIN", 0)
SENTIMENT_DURATION_LEVEL2_MIN = _int("SENTIMENT_DURATION_LEVEL2_MIN", 120)
SENTIMENT_DURATION_LEVEL3_MIN = _int("SENTIMENT_DURATION_LEVEL3_MIN", 180)


# ============================================================
# FUNGSI PUBLIK
# ============================================================
def urgency_to_priority(urgency: int) -> int:
    urgency = max(1, min(3, int(urgency)))
    return {
        1: ACD_PRIORITY_DEFAULT,
        2: ACD_PRIORITY_VIP,
        3: ACD_PRIORITY_URGENT,
    }[urgency]


def _load_ignored_speech_phrases(path: Path) -> list[str]:
    if not path.exists():
        print(f"[settings] WARNING: ignored speech file not found: {path}")
        return []
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        raw = data.get("phrases", [])
        return [p.strip().lower() for p in raw if isinstance(p, str) and p.strip()]
    except Exception as exc:
        print(f"[settings] ERROR: failed to load ignored speech phrases: {exc}")
        return []


def load_ignored_speech_phrases() -> list[str]:
    return _load_ignored_speech_phrases(IGNORED_SPEECH_FILE)


def _load_transfer_keywords(path: Path) -> list[str]:
    if not path.exists():
        print(f"[settings] WARNING: transfer keywords file not found: {path}")
        return []
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        raw = data.get("keywords", [])
        return [k.strip().lower() for k in raw if isinstance(k, str) and k.strip()]
    except Exception as exc:
        print(f"[settings] ERROR: failed to load transfer keywords: {exc}")
        return []


def load_transfer_keywords() -> list[str]:
    return _load_transfer_keywords(TRANSFER_KEYWORDS_FILE)