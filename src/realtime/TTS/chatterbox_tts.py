"""Text-to-speech menggunakan server Chatterbox (HTTP API)."""

import io
import time
import wave
from typing import Optional

from config.settings import (
    CHATTERBOX_BASE_URL,
    CHATTERBOX_CFG_WEIGHT,
    CHATTERBOX_EXAGGERATION,
    CHATTERBOX_MAX_CONNECTIONS,
    CHATTERBOX_MAX_KEEPALIVE,
    CHATTERBOX_SPEED,
    CHATTERBOX_STREAM_CHUNK_SIZE,
    CHATTERBOX_TEMPERATURE,
    CHATTERBOX_TIMEOUT,
    CHATTERBOX_VOICE,
    OUTPUT_CHANNELS,
    OUTPUT_SAMPLE_RATE,
)
from observability.logging import get_logger

logger = get_logger(__name__)

DEFAULT_BASE_URL = CHATTERBOX_BASE_URL
DEFAULT_VOICE = CHATTERBOX_VOICE
DEFAULT_EXAGGERATION = CHATTERBOX_EXAGGERATION
DEFAULT_CFG_WEIGHT = CHATTERBOX_CFG_WEIGHT
DEFAULT_TEMPERATURE = CHATTERBOX_TEMPERATURE


class ChatterboxTTS:
    """Text-to-speech via server Chatterbox HTTP API."""

    def __init__(
        self,
        base_url: str = DEFAULT_BASE_URL,
        voice: str = DEFAULT_VOICE,
        speed: float = CHATTERBOX_SPEED,
        exaggeration: float = DEFAULT_EXAGGERATION,
        cfg_weight: float = DEFAULT_CFG_WEIGHT,
        temperature: float = DEFAULT_TEMPERATURE,
        timeout: float = CHATTERBOX_TIMEOUT,
    ):
        self._base_url = base_url.rstrip("/")
        self._voice = voice
        self._speed = speed
        self._exaggeration = exaggeration
        self._cfg_weight = cfg_weight
        self._temperature = temperature
        self._timeout = timeout
        self._client = None

        logger.info(
            "ChatterboxTTS initialized | url=%s | voice=%s | "
            "exaggeration=%s | cfg_weight=%s | temperature=%s | speed=%s",
            self._base_url, self._voice, self._exaggeration,
            self._cfg_weight, self._temperature, self._speed,
        )

    def _build_payload(self, text: str) -> dict:
        return {
            "input": text,
            "voice": self._voice,
            "response_format": "wav",
            "speed": self._speed,
            "stream_format": "audio",
            "exaggeration": self._exaggeration,
            "cfg_weight": self._cfg_weight,
            "temperature": self._temperature,
        }

    async def _get_client(self):
        if self._client is None:
            import httpx

            self._client = httpx.AsyncClient(
                timeout=self._timeout,
                limits=httpx.Limits(
                    max_connections=CHATTERBOX_MAX_CONNECTIONS,
                    max_keepalive_connections=CHATTERBOX_MAX_KEEPALIVE,
                ),
            )
            logger.info("Chatterbox HTTP client created")
        return self._client

    async def close(self):
        if self._client is not None:
            await self._client.aclose()
            self._client = None
            logger.info("Chatterbox HTTP client closed")

    async def synthesize_async(self, text: str) -> bytes:
        if not text or not text.strip():
            raise ValueError("Text to synthesize cannot be empty")

        pcm_parts: list[bytes] = []
        async for chunk in self.synthesize_stream(text):
            pcm_parts.append(chunk)

        pcm = b"".join(pcm_parts)
        if not pcm:
            raise RuntimeError("Chatterbox returned empty PCM stream")

        wav_bytes = self._pcm_to_wav(
            pcm, sample_rate=OUTPUT_SAMPLE_RATE, channels=OUTPUT_CHANNELS
        )
        logger.info(
            "Chatterbox synthesize_async done | pcm_bytes=%d | wav_bytes=%d",
            len(pcm), len(wav_bytes),
        )
        return wav_bytes

    async def synthesize_stream_pcm(self, text: str):
        async for pcm_chunk in self.synthesize_stream(text):
            yield pcm_chunk

    def synthesize(self, text: str, output_wav: Optional[str] = None) -> bytes:
        if not text or not text.strip():
            raise ValueError("Text to synthesize cannot be empty")

        text = text.strip()

        try:
            import httpx
        except ImportError as exc:
            raise RuntimeError(
                "httpx is required for Chatterbox API. pip install httpx"
            ) from exc

        url = f"{self._base_url}/audio/speech"
        payload = self._build_payload(text)

        logger.info(
            "Chatterbox request (sync) | text_len=%d | voice=%s",
            len(text), self._voice,
        )

        try:
            with httpx.Client(timeout=self._timeout) as client:
                resp = client.post(url, json=payload)
                resp.raise_for_status()
                wav_bytes = resp.content
        except httpx.TimeoutException as exc:
            raise TimeoutError("Chatterbox synthesis timed out") from exc
        except httpx.HTTPStatusError as exc:
            body = exc.response.text[:500] if exc.response is not None else ""
            raise RuntimeError(
                f"Chatterbox HTTP error {exc.response.status_code}: {body}"
            ) from exc
        except httpx.HTTPError as exc:
            raise RuntimeError(f"Chatterbox request failed: {exc}") from exc

        if not wav_bytes:
            raise RuntimeError("Chatterbox returned empty audio")

        if len(wav_bytes) < 12 or wav_bytes[:4] != b"RIFF" or wav_bytes[8:12] != b"WAVE":
            wav_bytes = self._pcm_to_wav(
                wav_bytes, OUTPUT_SAMPLE_RATE, OUTPUT_CHANNELS
            )

        if output_wav:
            with open(output_wav, "wb") as f:
                f.write(wav_bytes)

        logger.info("Chatterbox synthesized | bytes=%d", len(wav_bytes))
        return wav_bytes

    async def synthesize_stream(self, text: str):
        if not text or not text.strip():
            raise ValueError("Text to synthesize cannot be empty")

        text = text.strip()

        try:
            import httpx
        except ImportError as exc:
            raise RuntimeError(
                "httpx is required for Chatterbox API. pip install httpx"
            ) from exc

        url = f"{self._base_url}/audio/speech/stream"
        payload = self._build_payload(text)

        t_start = time.perf_counter()
        logger.info(
            "Chatterbox STREAM request | text_len=%d | voice=%s",
            len(text), self._voice,
        )

        buffer = b""
        header_done = False
        src_rate = OUTPUT_SAMPLE_RATE
        src_channels = OUTPUT_CHANNELS
        src_width = 2
        pcm_pending = b""

        first_network_chunk = True
        first_pcm_chunk = True
        first_yield = True

        network_bytes = 0
        pcm_bytes = 0
        output_bytes = 0
        chunk_count = 0
        output_chunk_count = 0

        client = await self._get_client()

        try:
            async with client.stream("POST", url, json=payload) as resp:
                t_headers = time.perf_counter()
                logger.info(
                    "Chatterbox STREAM response headers | status=%d | tt_headers=%.3fs",
                    resp.status_code, t_headers - t_start,
                )

                if resp.status_code >= 400:
                    body = (await resp.aread())[:500]
                    raise RuntimeError(
                        f"Chatterbox HTTP error {resp.status_code}: {body!r}"
                    )

                async for chunk in resp.aiter_bytes(chunk_size=CHATTERBOX_STREAM_CHUNK_SIZE):
                    if not chunk:
                        continue

                    chunk_count += 1
                    network_bytes += len(chunk)
                    now = time.perf_counter()

                    if first_network_chunk:
                        first_network_chunk = False
                        logger.info(
                            "Chatterbox FIRST NETWORK CHUNK | bytes=%d | ttfa_network=%.3fs",
                            len(chunk), now - t_start,
                        )

                    buffer += chunk

                    if not header_done:
                        parsed = self._try_parse_wav_header(buffer)
                        if parsed is None:
                            continue
                        header_len, src_rate, src_channels, src_width = parsed
                        buffer = buffer[header_len:]
                        header_done = True
                        logger.info(
                            "Chatterbox STREAM header | rate=%d | ch=%d | width=%d | t_header=%.3fs",
                            src_rate, src_channels, src_width, now - t_start,
                        )

                    if not buffer:
                        continue

                    pcm_pending += buffer
                    buffer = b""

                    frame_bytes = src_width * src_channels
                    usable = (len(pcm_pending) // frame_bytes) * frame_bytes
                    if usable <= 0:
                        continue

                    pcm_chunk = pcm_pending[:usable]
                    pcm_pending = pcm_pending[usable:]
                    pcm_bytes += len(pcm_chunk)

                    if first_pcm_chunk:
                        first_pcm_chunk = False
                        logger.info(
                            "Chatterbox FIRST PCM CHUNK | bytes=%d | ttfa_pcm=%.3fs",
                            len(pcm_chunk), time.perf_counter() - t_start,
                        )

                    out = self._convert_to_target(
                        pcm_chunk, src_rate, src_channels, src_width
                    )
                    if out:
                        output_bytes += len(out)
                        output_chunk_count += 1
                        if first_yield:
                            first_yield = False
                            logger.info(
                                "Chatterbox FIRST YIELD | bytes=%d | ttfa_yield=%.3fs",
                                len(out), time.perf_counter() - t_start,
                            )
                        yield out

        except httpx.TimeoutException as exc:
            raise TimeoutError("Chatterbox synthesis timed out") from exc
        except httpx.HTTPError as exc:
            raise RuntimeError(f"Chatterbox request failed: {exc}") from exc

        if pcm_pending:
            out = self._convert_to_target(
                pcm_pending, src_rate, src_channels, src_width
            )
            if out:
                output_bytes += len(out)
                output_chunk_count += 1
                if first_yield:
                    first_yield = False
                    logger.info(
                        "Chatterbox FIRST YIELD (final buffer) | bytes=%d | ttfa_yield=%.3fs",
                        len(out), time.perf_counter() - t_start,
                    )
                yield out

        total_time = time.perf_counter() - t_start
        logger.info(
            "Chatterbox STREAM finished | text_len=%d | total=%.3fs | "
            "network_bytes=%d | pcm_bytes=%d | output_bytes=%d | "
            "network_chunks=%d | output_chunks=%d",
            len(text), total_time, network_bytes, pcm_bytes,
            output_bytes, chunk_count, output_chunk_count,
        )

    @staticmethod
    def _pcm_to_wav(pcm_bytes: bytes, sample_rate: int = OUTPUT_SAMPLE_RATE,
                    channels: int = OUTPUT_CHANNELS) -> bytes:
        buf = io.BytesIO()
        with wave.open(buf, "wb") as wf:
            wf.setnchannels(channels)
            wf.setsampwidth(2)
            wf.setframerate(sample_rate)
            wf.writeframes(pcm_bytes)
        return buf.getvalue()

    @staticmethod
    def _try_parse_wav_header(buf: bytes):
        if len(buf) < 12:
            return None
        if buf[:4] != b"RIFF" or buf[8:12] != b"WAVE":
            return (0, OUTPUT_SAMPLE_RATE, OUTPUT_CHANNELS, 2)

        pos = 12
        sample_rate = OUTPUT_SAMPLE_RATE
        channels = OUTPUT_CHANNELS
        bits = 16

        while True:
            if len(buf) < pos + 8:
                return None
            chunk_id = buf[pos:pos + 4]
            chunk_size = int.from_bytes(buf[pos + 4:pos + 8], "little")
            pos += 8
            if chunk_id == b"fmt ":
                if len(buf) < pos + 16:
                    return None
                channels = int.from_bytes(buf[pos + 2:pos + 4], "little")
                sample_rate = int.from_bytes(buf[pos + 4:pos + 8], "little")
                bits = int.from_bytes(buf[pos + 14:pos + 16], "little")
                pos += chunk_size
            elif chunk_id == b"data":
                return (pos, sample_rate, channels, max(1, bits // 8))
            else:
                if chunk_size == 0xFFFFFFFF or len(buf) < pos + chunk_size:
                    return None
                pos += chunk_size

    @staticmethod
    def _convert_to_target(pcm: bytes, src_rate: int, src_channels: int,
                           src_width: int) -> bytes:
        import numpy as np

        if src_width == 2:
            samples = np.frombuffer(pcm, dtype=np.int16)
        elif src_width == 1:
            samples = (np.frombuffer(pcm, dtype=np.uint8).astype(np.int16) - 128) * 256
        elif src_width == 4:
            samples = (np.frombuffer(pcm, dtype=np.int32) // 65536).astype(np.int16)
        else:
            return b""

        if src_channels > 1:
            samples = samples.reshape(-1, src_channels).mean(axis=1).astype(np.int16)

        target_rate = OUTPUT_SAMPLE_RATE
        if src_rate != target_rate and samples.size > 0:
            n_out = int(round(samples.size * target_rate / src_rate))
            if n_out > 0:
                x_old = np.linspace(0, 1, samples.size, endpoint=False)
                x_new = np.linspace(0, 1, n_out, endpoint=False)
                samples = np.interp(x_new, x_old, samples).astype(np.int16)

        return samples.astype(np.int16).tobytes()

    async def __aenter__(self):
        await self._get_client()
        return self

    async def __aexit__(self, exc_type, exc, tb):
        await self.close()