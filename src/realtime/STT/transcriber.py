import asyncio
import threading
import time

from faster_whisper import WhisperModel
from livekit.agents import vad

from config.settings import (
    VAD_ACTIVATION_THRESHOLD,
    WHISPER_BEAM_SIZE,
    WHISPER_COMPUTE_TYPE,
    WHISPER_DEVICE,
    WHISPER_LANGUAGE,
    WHISPER_MODEL,
    WHISPER_VAD_FILTER,
)
from observability.logging import get_logger

logger = get_logger(__name__)

_WHISPER_MODEL: WhisperModel | None = None
_WHISPER_LOAD_LOCK = threading.Lock()
_WHISPER_INFER_LOCK = threading.Lock()


def _get_whisper_model() -> WhisperModel:
    global _WHISPER_MODEL
    if _WHISPER_MODEL is None:
        with _WHISPER_LOAD_LOCK:
            if _WHISPER_MODEL is None:
                logger.info(
                    "Loading Whisper model (global, once) | model=%s | device=%s | compute=%s",
                    WHISPER_MODEL, WHISPER_DEVICE, WHISPER_COMPUTE_TYPE,
                )
                _WHISPER_MODEL = WhisperModel(
                    WHISPER_MODEL,
                    device=WHISPER_DEVICE,
                    compute_type=WHISPER_COMPUTE_TYPE,
                )
                logger.info("Whisper model loaded (global)")
    return _WHISPER_MODEL


def preload_whisper_model() -> None:
    model = _get_whisper_model()
    logger.info(
        "Whisper model warm-up completed | model=%s",
        getattr(model, "model", None) or type(model).__name__,
    )


def prewarm_whisper(process: object) -> None:
    preload_whisper_model()


class AudioTranscriber:
    def __init__(self, transcriptions, merge_frames_to_float32):
        self._transcriptions = transcriptions
        self._merge_frames_to_float32 = merge_frames_to_float32
        self._whisper = _get_whisper_model()
        self._whisper_language = WHISPER_LANGUAGE

    async def transcribe_segment(self, event: vad.VADEvent):
        frames = event.frames
        if not frames:
            logger.warning("Empty speech segment, skip transcription")
            return

        try:
            audio_float = self._merge_frames_to_float32(frames)
            if audio_float is None or len(audio_float) == 0:
                logger.warning("Failed to merge frames or empty audio")
                return
        except Exception:
            logger.exception("Failed to merge audio frames")
            return

        try:
            t0 = time.perf_counter()
            text = await asyncio.to_thread(self._transcribe_sync, audio_float)
            stt_ms = (time.perf_counter() - t0) * 1000.0
            if text:
                await self._transcriptions.put(text)
                logger.info("Transcribed | stt_ms=%.0f | text=%s", stt_ms, text)
            else:
                logger.debug("No speech recognized in segment | stt_ms=%.0f", stt_ms)
        except Exception:
            logger.exception("Whisper transcription failed")

    def _transcribe_sync(self, audio_float) -> str:
        kwargs = {
            "language": self._whisper_language,
            "beam_size": WHISPER_BEAM_SIZE,
            "vad_filter": WHISPER_VAD_FILTER,
            "condition_on_previous_text": False,
            "no_speech_threshold": 0.6,
        }
        if WHISPER_VAD_FILTER:
            kwargs["vad_parameters"] = {
                "threshold": VAD_ACTIVATION_THRESHOLD,
                "min_speech_duration_ms": 150,
            }
        with _WHISPER_INFER_LOCK:
            segments, info = self._whisper.transcribe(
                audio_float,
                **kwargs,
            )
            return "".join(seg.text for seg in segments).strip()