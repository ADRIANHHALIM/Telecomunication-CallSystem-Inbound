"""Ekstraksi identitas penelepon dari transkrip percakapan sebelum transfer ACD.

Menggabungkan ekstraksi regex deterministik (<1 ms) dengan refinement opsional
ke Ollama (/api/chat JSON, non-streaming, think=false, hard timeout <= 2.5s)
agar callVariable2 (NomorPolis/pelanggan) & callVariable3 (NamaNasabah) yang
dikirim ke ACD mencerminkan identitas aktual dari percakapan, bukan sekadar
row statis Caller-ID.
"""

import asyncio
import json
import re
import time
from typing import Any, Optional

import httpx

from config.settings import (
    CALLER_EXTRACT_ENABLED,
    CALLER_EXTRACT_TIMEOUT,
    OLLAMA_BASE_URL,
    OLLAMA_MODEL,
)
from observability.logging import get_logger

logger = get_logger(__name__)

_HARD_MAX_TIMEOUT = 2.5

# Kata-kata umum yang tidak boleh dianggap sebagai nama orang
_NON_NAME_WORDS = {
    "mau", "ingin", "sudah", "belum", "tidak", "gak", "nggak", "enggak",
    "bisa", "perlu", "akan", "sedang", "lagi", "kok", "tadi", "sini",
    "disini", "yang", "ini", "itu", "ada", "punya", "komplain", "tanya",
    "cek", "bayar", "hubungkan", "sambungkan", "bicara", "ngomong",
    "pelanggan", "nasabah", "nomor", "polis", "tagihan", "dengan",
}

_NAME_STOP_RE = re.compile(
    r"(?:,|;|\.|\b(?:dengan|nomor|no|pelanggan|polis|kelangganan|mau|ingin|dari|yang|untuk|komplain|tanya|cek)\b)",
    re.IGNORECASE,
)

_NAME_PATTERNS = [
    re.compile(
        r"\bnama(?:\s+lengkap|\s+panjang)?\s+saya(?:\s+adalah)?\s+([A-Za-z][A-Za-z'\-\s]{1,40})",
        re.IGNORECASE,
    ),
    re.compile(
        r"\b(?:halo|hai|selamat\s+(?:pagi|siang|sore|malam))[\s,]+saya\s+([A-Za-z][A-Za-z'\-\s]{1,30})",
        re.IGNORECASE,
    ),
    re.compile(
        r"\bdengan\s+(?:bapak|ibu|pak|bu|mas|mbak|sdr\.?)\s+([A-Za-z][A-Za-z'\-\s]{1,30})",
        re.IGNORECASE,
    ),
]

_POLICY_CODE_RE = re.compile(r"\b(POL[- ]?\d{2,6}[- ]?\d{2,8})\b", re.IGNORECASE)

_CUSTOMER_NUM_PATTERNS = [
    re.compile(
        r"\b(?:nomor|no\.?)\s+(?:pelanggan|polis|kelangganan|layanan|id|akun|rekening|bagian)(?:nya)?\s*(?:adalah|itu|:)?\s*([A-Za-z0-9][A-Za-z0-9\- ]{3,24})",
        re.IGNORECASE,
    ),
    re.compile(
        r"\b(?:id|pelanggan)\s+saya\s*(?:adalah|:)?\s*([A-Za-z0-9][A-Za-z0-9\-]{3,20})",
        re.IGNORECASE,
    ),
]

_EMAIL_RE = re.compile(
    r"\b([A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,})\b"
)

_EXTRACT_PROMPT = """Ekstrak identitas dan ringkasan masalah NASABAH dari transkrip call center berikut.
Aturan:
- Fokus pada pernyataan TERBARU/TERAKHIR dari nasabah jika nasabah meralat nama atau nomor.
- Kembalikan HANYA JSON valid dengan tepat 4 key:
  {"nama": "", "nomor_pelanggan": "", "email": "", "ringkasan": ""}
- Kosongkan ("") jika tidak disebutkan secara eksplisit oleh nasabah. Jangan mengarang.
- "ringkasan" maksimal 1 kalimat pendek Bahasa Indonesia.

TRANSKRIP:
"""


def _clean_name_candidate(raw: str) -> str:
    chunk = _NAME_STOP_RE.split(raw, maxsplit=1)[0].strip(" .,!?;:\"'")
    tokens = [t for t in chunk.split() if t]
    kept: list[str] = []
    for tok in tokens[:4]:
        if tok.lower().strip(".,!?") in _NON_NAME_WORDS:
            break
        kept.append(tok)
    if not kept:
        return ""
    name = " ".join(kept)
    if len(name) < 2:
        return ""
    return name


def _clean_number_candidate(raw: str) -> str:
    # Ambil hanya token alfanumerik/angka di awal sebelum kata non-kode
    m = re.match(r"([A-Za-z]{0,5}[- ]?\d[\d\- ]{2,20})", raw.strip())
    if not m:
        return ""
    candidate = m.group(1).strip()
    if re.fullmatch(r"[\d ]+", candidate):
        candidate = candidate.replace(" ", "")
    else:
        candidate = re.sub(r"\s+", "", candidate).upper()
    return candidate if len(candidate) >= 4 else ""


def extract_identity_regex(messages: list[dict]) -> dict[str, str]:
    """Ekstraksi deterministik (<1 ms) dari ucapan nasabah (chronological, latest wins)."""
    result = {
        "nama": "",
        "nomor_pelanggan": "",
        "email": "",
        "ringkasan": "",
    }
    if not messages:
        return result

    customer_texts: list[str] = []
    for m in messages:
        speaker = str(m.get("speaker") or m.get("role") or "").strip().lower()
        if speaker not in ("nasabah", "user"):
            continue
        text = str(m.get("text") or m.get("content") or "").strip()
        if not text:
            continue
        customer_texts.append(text)

        for pat in _NAME_PATTERNS:
            for match in pat.finditer(text):
                cand = _clean_name_candidate(match.group(1))
                if cand:
                    result["nama"] = cand

        for match in _POLICY_CODE_RE.finditer(text):
            result["nomor_pelanggan"] = re.sub(r"\s+", "", match.group(1)).upper()

        for pat in _CUSTOMER_NUM_PATTERNS:
            for match in pat.finditer(text):
                cand = _clean_number_candidate(match.group(1))
                if cand:
                    result["nomor_pelanggan"] = cand

        email_match = _EMAIL_RE.search(text)
        if email_match:
            result["email"] = email_match.group(1).lower()

    if customer_texts:
        # Ringkasan singkat fallback dari ucapan nasabah (dibatasi 160 karakter)
        joined = " | ".join(customer_texts[-3:])
        result["ringkasan"] = joined[:160]

    return result


def merge_policy_with_identity(
    base_policy: Optional[dict[str, Any]],
    extracted: Optional[dict[str, str]],
) -> dict[str, Any]:
    """Gabungkan DataPolis statis dengan identitas hasil percakapan.

    Identitas dari percakapan (nama, nomor_pelanggan, email) SELALU
    meng-override field NamaNasabah / NomorPolis / Email dari DataPolis statis.
    """
    effective: dict[str, Any] = dict(base_policy or {})
    if not extracted:
        return effective

    nama = (extracted.get("nama") or "").strip()
    nomor = (extracted.get("nomor_pelanggan") or "").strip()
    email = (extracted.get("email") or "").strip()

    if nama:
        effective["NamaNasabah"] = nama
    if nomor:
        effective["NomorPolis"] = nomor
    if email:
        effective["Email"] = email

    return effective


def _parse_json_object(raw: str) -> Optional[dict[str, Any]]:
    text = (raw or "").strip()
    if not text:
        return None
    if text.startswith("```"):
        text = re.sub(r"^```(?:json)?\s*|\s*```$", "", text, flags=re.IGNORECASE).strip()
    try:
        obj = json.loads(text)
        return obj if isinstance(obj, dict) else None
    except json.JSONDecodeError:
        m = re.search(r"\{.*\}", text, flags=re.DOTALL)
        if not m:
            return None
        try:
            obj = json.loads(m.group(0))
            return obj if isinstance(obj, dict) else None
        except json.JSONDecodeError:
            return None


class CallerIdentityExtractor:
    """Ekstraktor identitas penelepon (regex cepat + refinement Ollama ber-timeout)."""

    def __init__(
        self,
        ollama_base_url: str = OLLAMA_BASE_URL,
        ollama_model: str = OLLAMA_MODEL,
        enabled: bool = CALLER_EXTRACT_ENABLED,
        timeout: float = CALLER_EXTRACT_TIMEOUT,
    ):
        self._ollama_base_url = ollama_base_url.rstrip("/")
        self._ollama_model = ollama_model
        self._enabled = bool(enabled)
        self._timeout = min(max(0.2, float(timeout)), _HARD_MAX_TIMEOUT)
        self._client: Optional[httpx.AsyncClient] = None

    async def _get_client(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(
                timeout=self._timeout,
                limits=httpx.Limits(max_keepalive_connections=4, max_connections=8),
            )
        return self._client

    async def aclose(self) -> None:
        if self._client is not None:
            try:
                await self._client.aclose()
            except Exception:
                logger.debug("Failed to close CallerIdentityExtractor HTTP client")
            finally:
                self._client = None

    @staticmethod
    def _build_transcript_block(messages: list[dict]) -> str:
        lines: list[str] = []
        for m in messages[-12:]:
            speaker = str(m.get("speaker") or m.get("role") or "").strip().lower()
            text = str(m.get("text") or m.get("content") or "").strip()
            if not text:
                continue
            label = "Nasabah" if speaker in ("nasabah", "user") else "AI"
            lines.append(f"- {label}: {text}")
        return "\n".join(lines)

    async def extract(
        self,
        messages: list[dict],
        *,
        enabled: Optional[bool] = None,
        timeout: Optional[float] = None,
        client: Optional[httpx.AsyncClient] = None,
    ) -> dict[str, str]:
        t0 = time.perf_counter()
        regex_res = extract_identity_regex(messages)

        use_llm = self._enabled if enabled is None else bool(enabled)
        has_customer_msg = any(
            str(m.get("speaker") or m.get("role") or "").strip().lower()
            in ("nasabah", "user")
            and str(m.get("text") or m.get("content") or "").strip()
            for m in (messages or [])
        )
        if not use_llm or not has_customer_msg:
            return regex_res

        eff_timeout = min(
            max(0.2, float(self._timeout if timeout is None else timeout)),
            _HARD_MAX_TIMEOUT,
        )
        transcript = self._build_transcript_block(messages)
        if not transcript:
            return regex_res

        url = f"{self._ollama_base_url}/api/chat"
        payload = {
            "model": self._ollama_model,
            "stream": False,
            "think": False,
            "format": "json",
            "messages": [
                {"role": "user", "content": _EXTRACT_PROMPT + transcript}
            ],
            "options": {
                "num_predict": 120,
                "temperature": 0,
            },
        }

        try:
            http_client = client if client is not None else await self._get_client()

            async def _call_ollama() -> dict[str, Any]:
                resp = await http_client.post(url, json=payload, timeout=eff_timeout)
                resp.raise_for_status()
                return resp.json()

            data = await asyncio.wait_for(_call_ollama(), timeout=eff_timeout)
            raw_content = data.get("message", {}).get("content", "")
            parsed = _parse_json_object(raw_content)
            if not parsed:
                logger.warning(
                    "Caller extractor LLM returned non-JSON; using regex fallback"
                )
                return regex_res

            merged = dict(regex_res)
            for key in ("nama", "nomor_pelanggan", "email", "ringkasan"):
                val = parsed.get(key)
                if isinstance(val, (str, int, float)):
                    s_val = str(val).strip()
                    if s_val and s_val.lower() not in ("null", "none", "-", "n/a"):
                        merged[key] = s_val

            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            logger.info(
                "Caller identity extracted (LLM+regex) | elapsed_ms=%.0f | "
                "nama=%s | nomor_pelanggan=%s | email=%s",
                elapsed_ms,
                merged["nama"] or "-",
                merged["nomor_pelanggan"] or "-",
                merged["email"] or "-",
            )
            return merged
        except asyncio.TimeoutError:
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            logger.warning(
                "Caller extractor timed out after %.0fms (limit=%.1fs); "
                "using regex fallback | nama=%s | nomor_pelanggan=%s",
                elapsed_ms,
                eff_timeout,
                regex_res["nama"] or "-",
                regex_res["nomor_pelanggan"] or "-",
            )
            return regex_res
        except Exception as exc:
            logger.warning(
                "Caller extractor failed (%s: %s); using regex fallback",
                type(exc).__name__,
                str(exc)[:160],
            )
            return regex_res
