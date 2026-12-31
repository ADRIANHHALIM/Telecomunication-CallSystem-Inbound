import asyncio
import json
import re
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional

from config.settings import (
    OLLAMA_BASE_URL,
    OLLAMA_MAX_HISTORY_MESSAGES,
    OLLAMA_MODEL,
    OLLAMA_NUM_PREDICT,
    OLLAMA_STREAM,
    OLLAMA_THINK,
    OLLAMA_TIMEOUT,
    PIPER_LENGTH_SCALE,
    PROMPTS_DIR,
)
from observability.logging import get_logger
from realtime.TTS.piper_tts import PiperTTS
from realtime.TTS.chatterbox_tts import ChatterboxTTS

logger = get_logger(__name__)

DEFAULT_PROMPT_FILE = PROMPTS_DIR / "default.txt"

DEFAULT_SYSTEM_PROMPT = (
    "Kamu adalah asisten customer service bank yang ramah, profesional, "
    "dan membantu. Jawab pertanyaan nasabah dengan singkat, jelas, dan "
    "mudah dipahami. Gunakan Bahasa Indonesia. Jangan memberikan informasi "
    "palsu atau menebak-nebak. Jika tidak tahu, katakan dengan sopan bahwa "
    "kamu akan menghubungkan ke petugas. Jawab dengan sangat singkat."
)


def _read_prompt_file(file_path: Path) -> Optional[str]:
    try:
        if not file_path.exists():
            return None
        prompt = file_path.read_text(encoding="utf-8").strip()
        if prompt:
            return prompt
        logger.warning("Prompt file empty: %s", file_path)
    except Exception as e:
        logger.warning("Failed to read prompt file %s | error=%s", file_path, str(e))
    return None


def load_system_prompt(caller_extension: Optional[str] = None) -> str:
    if caller_extension:
        ext_file = PROMPTS_DIR / f"{caller_extension}.txt"
        prompt = _read_prompt_file(ext_file)
        if prompt:
            logger.info(
                "System prompt loaded for extension=%s | file=%s | len=%d",
                caller_extension, ext_file.name, len(prompt),
            )
            return prompt
        logger.info(
            "No custom prompt for extension=%s - falling back to default",
            caller_extension,
        )

    prompt = _read_prompt_file(DEFAULT_PROMPT_FILE)
    if prompt:
        logger.info(
            "System prompt loaded from default | file=%s | len=%d",
            DEFAULT_PROMPT_FILE.name, len(prompt),
        )
        return prompt

    logger.warning("No prompt file found - using hardcoded default prompt")
    return DEFAULT_SYSTEM_PROMPT


_WIB_TZ = timezone(timedelta(hours=7))


def format_wib_time_context(now: Optional[datetime] = None) -> str:
    dt = (now or datetime.now(_WIB_TZ)).astimezone(_WIB_TZ)
    hour = dt.hour
    if 4 <= hour < 11:
        period = "pagi"
    elif 11 <= hour < 15:
        period = "siang"
    elif 15 <= hour < 18:
        period = "sore"
    else:
        period = "malam"
    return (
        f"WAKTU SAAT INI\n"
        f"Sekarang pukul {dt.strftime('%H:%M')} WIB ({period}). "
        f"Jika perlu menyapa dan nasabah belum menyebutkan sapaan waktu, "
        f"gunakan \"Selamat {period}\"."
    )


def format_policy_context(policy: Optional[dict]) -> str:
    if not policy:
        return ""
    field_labels = [
        ("NamaNasabah", "Nama Nasabah"),
        ("NomorPolis", "Nomor Polis"),
        ("JenisAsuransi", "Jenis Asuransi"),
        ("Premi", "Premi"),
        ("TanggalMulaiPolis", "Tanggal Mulai Polis"),
    ]
    lines = []
    for key, label in field_labels:
        val = policy.get(key)
        if val is not None and str(val).strip():
            lines.append(f"- {label}: {str(val).strip()}")
    if not lines:
        return ""
    return "DATA PELANGGAN\n" + "\n".join(lines)


_SENTENCE_SPLIT_RE = re.compile(r"(?<=[.!?])\s+|\n+")
_ABBREV_ENDINGS = ("no.", "rp.", "bpk.", "sdr.", "pt.", "cv.", "jl.", "dr.")


def extract_complete_sentences(buf: str, min_chars: int = 12) -> tuple[list[str], str]:
    """Split completed sentences out of a streaming token buffer."""
    parts = _SENTENCE_SPLIT_RE.split(buf)
    if len(parts) <= 1:
        return [], buf

    complete: list[str] = []
    carry = ""
    for piece in parts[:-1]:
        candidate = (carry + " " + piece).strip() if carry else piece.strip()
        if not candidate:
            continue
        low = candidate.lower()
        if len(candidate) < min_chars or any(low.endswith(ab) for ab in _ABBREV_ENDINGS):
            carry = candidate
        else:
            complete.append(candidate)
            carry = ""

    tail = parts[-1]
    remainder = (carry + " " + tail).strip() if carry else tail
    return complete, remainder


class AIAgent:
    def __init__(
        self,
        tts_engine: str = "piper",
        piper: Optional[PiperTTS] = None,
        chatterbox: Optional[ChatterboxTTS] = None,
        ollama_base_url: str = OLLAMA_BASE_URL,
        ollama_model: str = OLLAMA_MODEL,
        caller_extension: Optional[str] = None,
        length_scale: float = PIPER_LENGTH_SCALE,
        policy: Optional[dict] = None,
    ):
        engine = (tts_engine or "piper").lower()
        if engine not in ("piper", "chatterbox"):
            logger.warning("Unknown tts_engine=%s - falling back to 'piper'", engine)
            engine = "piper"
        self._tts_engine = engine

        if engine == "chatterbox":
            self._tts = chatterbox or ChatterboxTTS()
        else:
            self._tts = piper or PiperTTS(length_scale=length_scale)

        self._ollama_base_url = ollama_base_url.rstrip("/")
        self._ollama_model = ollama_model
        self._caller_extension = caller_extension
        base_prompt = load_system_prompt(caller_extension)
        sections = [base_prompt, format_wib_time_context()]
        policy_block = format_policy_context(policy)
        if policy_block:
            sections.append(policy_block)
        self._system_prompt = "\n\n".join(sections)
        self._enabled = True
        self._http_client = None
        self._conversation_history: list[dict] = [
            {"role": "system", "content": self._system_prompt},
        ]

        logger.info(
            "AIAgent initialized | ollama=%s | model=%s | tts_engine=%s | has_policy=%s",
            self._ollama_base_url,
            self._ollama_model,
            self._tts_engine,
            bool(policy_block),
        )

    @property
    def enabled(self) -> bool:
        return self._enabled

    @property
    def tts_engine(self) -> str:
        return self._tts_engine

    def disable(self):
        if self._enabled:
            self._enabled = False
            logger.info("AIAgent disabled - pindah ke agent human")

    def enable(self):
        if not self._enabled:
            self._enabled = True
            logger.info("AIAgent enabled")

    async def _get_http_client(self):
        if self._http_client is None:
            import httpx

            self._http_client = httpx.AsyncClient(
                timeout=OLLAMA_TIMEOUT,
                limits=httpx.Limits(
                    max_keepalive_connections=5,
                    max_connections=10,
                ),
            )
        return self._http_client

    async def aclose(self):
        if self._http_client is not None:
            try:
                await self._http_client.aclose()
            except Exception:
                logger.exception("Failed to close Ollama HTTP client")
            finally:
                self._http_client = None

        close_fn = getattr(self._tts, "close", None)
        if close_fn is not None:
            try:
                result = close_fn()
                if asyncio.iscoroutine(result):
                    await result
            except Exception:
                logger.exception("Failed to close TTS engine")

    async def close(self):
        await self.aclose()

    async def _synthesize(self, text: str) -> bytes:
        if self._tts_engine == "chatterbox":
            return await self._tts.synthesize_async(text)
        return await asyncio.to_thread(self._tts.synthesize, text)

    def _trim_history(self) -> None:
        max_msgs = max(2, OLLAMA_MAX_HISTORY_MESSAGES)
        if len(self._conversation_history) > 1 + max_msgs:
            self._conversation_history = (
                [self._conversation_history[0]]
                + self._conversation_history[-max_msgs:]
            )

    def _rollback_pending_user(self, user_entry: dict) -> None:
        if (
            len(self._conversation_history) > 1
            and self._conversation_history[-1] is user_entry
        ):
            self._conversation_history.pop()

    async def ask(self, question: str) -> Optional[str]:
        if not self._enabled:
            logger.debug("AIAgent disabled - ignoring question")
            return None

        question = question.strip()
        if not question:
            return None

        try:
            import httpx  # noqa: F401
        except ImportError:
            logger.error("httpx is required for Ollama API. pip install httpx")
            return None

        user_entry = {"role": "user", "content": question}
        self._conversation_history.append(user_entry)
        self._trim_history()

        url = f"{self._ollama_base_url}/api/chat"
        payload = {
            "model": self._ollama_model,
            "stream": False,
            "think": OLLAMA_THINK,
            "messages": self._conversation_history,
            "options": {
                "num_predict": OLLAMA_NUM_PREDICT,
            },
        }

        try:
            client = await self._get_http_client()
            resp = await client.post(url, json=payload)
            resp.raise_for_status()
            data = resp.json()

            answer = data.get("message", {}).get("content", "").strip()
            if answer:
                self._conversation_history.append(
                    {"role": "assistant", "content": answer}
                )
                self._trim_history()
                logger.info(
                    "LLM answered | q_len=%d | a_len=%d | history=%d",
                    len(question), len(answer), len(self._conversation_history),
                )
                return answer

            logger.warning("LLM returned empty answer")
            self._rollback_pending_user(user_entry)
            return None

        except asyncio.CancelledError:
            self._rollback_pending_user(user_entry)
            raise
        except Exception:
            self._rollback_pending_user(user_entry)
            logger.exception("Failed to get answer from LLM")
            return None

    async def ask_and_speak(self, question: str) -> Optional[tuple[str, bytes]]:
        answer = await self.ask(question)
        if not answer:
            return None

        logger.info("AI AGENT ANSWER | question=%r | answer=%r", question, answer)
        try:
            wav_bytes = await self._synthesize(answer)
            return answer, wav_bytes
        except Exception:
            logger.exception(
                "Failed to synthesize LLM answer with engine=%s",
                self._tts_engine,
            )
            return None

    async def ask_stream_sentences(self, question: str):
        """Stream LLM tokens from Ollama and yield complete sentences ASAP."""
        if not self._enabled:
            logger.debug("AIAgent disabled - ignoring question")
            return

        question = question.strip()
        if not question:
            return

        user_entry = {"role": "user", "content": question}
        self._conversation_history.append(user_entry)
        self._trim_history()

        url = f"{self._ollama_base_url}/api/chat"
        payload = {
            "model": self._ollama_model,
            "stream": True,
            "think": OLLAMA_THINK,
            "messages": self._conversation_history,
            "options": {
                "num_predict": OLLAMA_NUM_PREDICT,
            },
        }

        t_start = time.perf_counter()
        first_sentence_ms: Optional[float] = None
        buf = ""
        full_parts: list[str] = []

        try:
            client = await self._get_http_client()
            async with client.stream("POST", url, json=payload) as resp:
                resp.raise_for_status()
                async for line in resp.aiter_lines():
                    if not line:
                        continue
                    try:
                        chunk = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    token = chunk.get("message", {}).get("content", "")
                    if token:
                        buf += token
                        sentences, buf = extract_complete_sentences(buf)
                        for s in sentences:
                            if first_sentence_ms is None:
                                first_sentence_ms = (time.perf_counter() - t_start) * 1000.0
                            full_parts.append(s)
                            yield s
                    if chunk.get("done"):
                        break

            tail = buf.strip()
            if tail:
                if first_sentence_ms is None:
                    first_sentence_ms = (time.perf_counter() - t_start) * 1000.0
                full_parts.append(tail)
                yield tail

            full_answer = " ".join(full_parts).strip()
            if full_answer:
                self._conversation_history.append(
                    {"role": "assistant", "content": full_answer}
                )
                self._trim_history()
                total_ms = (time.perf_counter() - t_start) * 1000.0
                logger.info(
                    "LLM streamed | q_len=%d | a_len=%d | sentences=%d | "
                    "first_sentence_ms=%.0f | total_ms=%.0f | history=%d",
                    len(question),
                    len(full_answer),
                    len(full_parts),
                    first_sentence_ms or total_ms,
                    total_ms,
                    len(self._conversation_history),
                )
            else:
                logger.warning("LLM stream returned empty answer")
                self._rollback_pending_user(user_entry)
        except asyncio.CancelledError:
            full_answer = " ".join(full_parts).strip()
            if full_answer:
                self._conversation_history.append(
                    {"role": "assistant", "content": full_answer}
                )
                self._trim_history()
            else:
                self._rollback_pending_user(user_entry)
            raise
        except Exception:
            self._rollback_pending_user(user_entry)
            logger.exception("Failed to stream answer from LLM")

    async def ask_and_stream(self, question: str):
        t_turn = time.perf_counter()
        if OLLAMA_STREAM and self._tts_engine == "chatterbox":
            sentence_q: asyncio.Queue[Optional[str]] = asyncio.Queue()

            async def _produce():
                try:
                    async for sent in self.ask_stream_sentences(question):
                        await sentence_q.put(sent)
                finally:
                    await sentence_q.put(None)

            producer = asyncio.create_task(_produce())
            first_audio_logged = False
            try:
                while True:
                    sent = await sentence_q.get()
                    if sent is None:
                        break
                    logger.info(
                        "AI AGENT ANSWER (stream sentence) | sentence=%r", sent
                    )
                    t_tts = time.perf_counter()
                    try:
                        async for pcm_chunk in self._tts.synthesize_stream_pcm(sent):
                            if pcm_chunk:
                                if not first_audio_logged:
                                    first_audio_logged = True
                                    tts_ttfa_ms = (time.perf_counter() - t_tts) * 1000.0
                                    total_ttfa_ms = (time.perf_counter() - t_turn) * 1000.0
                                    logger.info(
                                        "Turn latency | tts_ttfa_ms=%.0f | total_ttfa_ms=%.0f",
                                        tts_ttfa_ms, total_ttfa_ms,
                                    )
                                yield sent, pcm_chunk
                    except Exception:
                        logger.exception("Failed to stream TTS sentence")
            finally:
                if not producer.done():
                    producer.cancel()
                try:
                    await producer
                except asyncio.CancelledError:
                    pass
            return

        answer = await self.ask(question)
        if not answer:
            return

        logger.info(
            "AI AGENT ANSWER (stream) | question=%r | answer=%r", question, answer,
        )

        if self._tts_engine != "chatterbox":
            try:
                wav_bytes = await asyncio.to_thread(self._tts.synthesize, answer)
                yield answer, wav_bytes
            except Exception:
                logger.exception("Failed to synthesize (batch fallback)")
            return

        t_tts = time.perf_counter()
        first_audio_logged = False
        try:
            async for pcm_chunk in self._tts.synthesize_stream_pcm(answer):
                if pcm_chunk:
                    if not first_audio_logged:
                        first_audio_logged = True
                        tts_ttfa_ms = (time.perf_counter() - t_tts) * 1000.0
                        total_ttfa_ms = (time.perf_counter() - t_turn) * 1000.0
                        logger.info(
                            "Turn latency | tts_ttfa_ms=%.0f | total_ttfa_ms=%.0f",
                            tts_ttfa_ms, total_ttfa_ms,
                        )
                    yield answer, pcm_chunk
        except Exception:
            logger.exception("Failed to stream TTS chunks")

    async def speak_text(self, text: str) -> Optional[bytes]:
        if not text or not text.strip():
            logger.warning("speak_text called with empty text")
            return None
        try:
            wav_bytes = await self._synthesize(text)
            logger.info("AI AGENT SPEAK (direct) | text=%r", text)
            return wav_bytes
        except Exception:
            logger.exception(
                "Failed to synthesize direct text with engine=%s",
                self._tts_engine,
            )
            return None