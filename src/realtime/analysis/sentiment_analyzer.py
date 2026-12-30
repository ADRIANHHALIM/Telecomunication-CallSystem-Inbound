"""Analisis sentimen percakapan nasabah via Ollama.

Menghasilkan URGENCY level 1/2/3 berdasarkan kekesalan nasabah:
    1 = biasa / santai
    2 = mulai kesal / tidak sabar
    3 = sangat kesal / marah

Nilai urgency ini BUKAN priority ACD. Di ACD:
    1 & 2 = VIP / didahulukan
    3     = normal / FIFO

Konversi urgency → priority dilakukan oleh
`config.settings.urgency_to_priority()` saat mengirim request
ke `next-agent`. Modul ini tidak tahu-menahu soal priority ACD.
"""

import asyncio
import re
from typing import Optional

import httpx

from config.settings import (
    OLLAMA_BASE_URL,
    SENTIMENT_CONTEXT_MESSAGES,
    SENTIMENT_COOLDOWN_SECONDS,
    SENTIMENT_DURATION_LEVEL2_MIN,
    SENTIMENT_DURATION_LEVEL3_MIN,
    SENTIMENT_ENABLED,
    SENTIMENT_MIN_CHARS,
    SENTIMENT_MODEL,
    SENTIMENT_PROMPT_FILE,
    SENTIMENT_TIMEOUT,
)
from observability.logging import get_logger

logger = get_logger(__name__)

_DEFAULT_PROMPT = (
    "Analisis percakapan berikut. Tentukan tingkat kekesalan nasabah: "
    "1 = biasa, 2 = mulai kesal, 3 = sangat kesal. "
    "Jawab HANYA dengan angka 1, 2, atau 3.\n\n{conversation}"
)


def _load_prompt_template() -> str:
    try:
        if SENTIMENT_PROMPT_FILE.exists():
            return SENTIMENT_PROMPT_FILE.read_text(encoding="utf-8")
    except Exception:
        logger.exception("Failed to read sentiment prompt file")
    return _DEFAULT_PROMPT


class SentimentAnalyzer:
    """Analisis sentimen → URGENCY level 1/2/3.

    1 = biasa / santai
    2 = mulai kesal / tidak sabar
    3 = sangat kesal / marah

    Nilai urgency dipetakan ke `priority` ACD via
    `config.settings.urgency_to_priority()`. Di ACD:
    1 = VIP tertinggi, 2 = VIP, 3 = normal/FIFO.
    """

    def __init__(self):
        self._prompt_template = _load_prompt_template()
        self._last_analyzed_at: float = 0.0
        self._last_urgency: int = 1
        self._client: Optional[httpx.AsyncClient] = None

    @property
    def enabled(self) -> bool:
        return SENTIMENT_ENABLED

    @property
    def last_urgency(self) -> int:
        """Level urgensi terakhir (1=santai, 2=kesal, 3=marah)."""
        return self._last_urgency

    # Alias untuk kompatibilitas dengan kode lama yang memakai `last_level`.
    @property
    def last_level(self) -> int:
        return self._last_urgency

    async def close(self):
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def _get_client(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(timeout=SENTIMENT_TIMEOUT)
        return self._client

    def _build_conversation_block(self, messages: list[dict]) -> str:
        """Bangun teks percakapan dari N pesan terakhir."""
        recent = messages[-SENTIMENT_CONTEXT_MESSAGES:]
        lines = []
        for m in recent:
            speaker = m.get("speaker") or m.get("role") or "?"
            text = (m.get("text") or m.get("content") or "").strip()
            if not text:
                continue
            if speaker in ("nasabah", "user"):
                label = "Nasabah"
            elif speaker in ("agent", "assistant", "Agent AI", "Agent Human"):
                label = "AI"
            else:
                label = str(speaker)
            lines.append(f"- {label}: {text}")
        return "\n".join(lines)

    @staticmethod
    def _parse_urgency(raw: str) -> Optional[int]:
        """Parse angka 1/2/3 dari output LLM. Return None jika tidak valid."""
        if not raw:
            return None
        m = re.search(r"\b([123])\b", raw)
        if not m:
            return None
        return int(m.group(1))

    def _duration_urgency(self, elapsed_seconds: float) -> int:
        """Pengaman: nasabah menunggu lama → urgency naik.

        Bukan berdasarkan sentimen teks, melainkan durasi tunggu:
        - >= LEVEL3_MIN detik → urgency 3
        - >= LEVEL2_MIN detik → urgency 2
        - selain itu          → urgency 1
        """
        if elapsed_seconds >= SENTIMENT_DURATION_LEVEL3_MIN:
            return 3
        if elapsed_seconds >= SENTIMENT_DURATION_LEVEL2_MIN:
            return 2
        return 1

    def _combined_urgency(self, elapsed_seconds: float) -> int:
        """Urgency saat ini = max(urgency terakhir, urgency durasi)."""
        return max(self._last_urgency, self._duration_urgency(elapsed_seconds))

    async def analyze(
        self,
        messages: list[dict],
        elapsed_seconds: float,
    ) -> int:
        """Analisis sentimen → return URGENCY level 1/2/3.

        Nilai yang dikembalikan sudah digabung dengan faktor durasi.

        Args:
            messages: daftar pesan {"speaker": ..., "text": ...}.
            elapsed_seconds: total durasi fase polling (detik).

        Returns:
            1 = biasa, 2 = mulai kesal, 3 = sangat kesal.
        """
        if not self.enabled:
            self._last_urgency = self._combined_urgency(elapsed_seconds)
            return self._last_urgency

        # Cooldown: jangan analisis terlalu sering.
        now = asyncio.get_event_loop().time()
        if now - self._last_analyzed_at < SENTIMENT_COOLDOWN_SECONDS:
            self._last_urgency = self._combined_urgency(elapsed_seconds)
            return self._last_urgency

        # Minimal ada cukup data untuk dianalisis.
        total_chars = sum(
            len((m.get("text") or m.get("content") or ""))
            for m in messages[-SENTIMENT_CONTEXT_MESSAGES:]
        )
        if total_chars < SENTIMENT_MIN_CHARS:
            self._last_urgency = self._combined_urgency(elapsed_seconds)
            return self._last_urgency

        self._last_analyzed_at = now

        conversation_block = self._build_conversation_block(messages)
        if not conversation_block:
            self._last_urgency = self._combined_urgency(elapsed_seconds)
            return self._last_urgency

        prompt = self._prompt_template.replace(
            "{conversation}", conversation_block
        )

        url = f"{OLLAMA_BASE_URL.rstrip('/')}/api/chat"
        payload = {
            "model": SENTIMENT_MODEL,
            "stream": False,
            "messages": [{"role": "user", "content": prompt}],
        }

        urgency_from_llm: Optional[int] = None
        try:
            client = await self._get_client()
            resp = await client.post(url, json=payload)
            resp.raise_for_status()
            data = resp.json()
            raw = data.get("message", {}).get("content", "")
            urgency_from_llm = self._parse_urgency(raw)
            if urgency_from_llm is None:
                logger.warning(
                    "Sentiment parse failed | raw=%r", raw[:200]
                )
        except Exception:
            logger.exception("Sentiment analysis failed")

        # Gabungkan dengan faktor durasi.
        duration_urgency = self._duration_urgency(elapsed_seconds)
        if urgency_from_llm is None:
            final = max(self._last_urgency, duration_urgency)
        else:
            final = max(urgency_from_llm, duration_urgency)

        # Clamp ke rentang 1..3.
        final = max(1, min(3, final))
        self._last_urgency = final

        logger.info(
            "Sentiment updated | llm=%s | duration=%d | final_urgency=%d | elapsed=%.1fs",
            urgency_from_llm, duration_urgency, final, elapsed_seconds,
        )
        return final