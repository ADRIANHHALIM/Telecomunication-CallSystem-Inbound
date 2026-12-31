import asyncio
import io
import wave
from typing import Optional

import numpy as np
from livekit import rtc
from livekit.agents import JobContext
from livekit.agents.utils.audio import audio_frames_from_file

from config.settings import (
    OUTPUT_CHANNELS,
    OUTPUT_SAMPLES_PER_FRAME,
    OUTPUT_SAMPLE_RATE,
)
from observability.logging import get_logger

logger = get_logger(__name__)

TARGET_SAMPLE_RATE = OUTPUT_SAMPLE_RATE
TARGET_CHANNELS = OUTPUT_CHANNELS


class VoiceOutput:
    def __init__(self, ctx: JobContext):
        self._source = rtc.AudioSource(
            sample_rate=TARGET_SAMPLE_RATE,
            num_channels=TARGET_CHANNELS,
        )
        self._track = rtc.LocalAudioTrack.create_audio_track("voice", self._source)
        self._ctx = ctx
        self._play_task: Optional[asyncio.Task] = None
        self._interrupt_event: Optional[asyncio.Event] = None

    async def start(self):
        await self._ctx.room.local_participant.publish_track(
            self._track,
            rtc.TrackPublishOptions(source=rtc.TrackSource.SOURCE_MICROPHONE),
        )

    async def play_wav(self, path: str):
        async for frame in audio_frames_from_file(
            path, sample_rate=TARGET_SAMPLE_RATE, num_channels=TARGET_CHANNELS,
        ):
            await self._source.capture_frame(frame)
        logger.info("Finished playing %s", path)

    async def play_wav_bytes(self, wav_bytes: bytes):
        """Putar WAV dari bytes in-memory (blocking sampai selesai).

        Dipakai untuk memutar hasil TTS yang dikembalikan Chatterbox
        (ai_agent.speak_text). Format WAV harus 24000 Hz, mono, 16-bit PCM
        agar sesuai dengan AudioSource yang sudah dikonfigurasi.

        Barge-in didukung lewat interrupt(): jika interrupt() dipanggil
        saat method ini sedang berjalan, pemutaran dihentikan dan method
        return lebih awal.
        """
        if not wav_bytes:
            logger.warning("play_wav_bytes called with empty bytes")
            return

        try:
            with wave.open(io.BytesIO(wav_bytes), "rb") as wf:
                sample_rate = wf.getframerate()
                num_channels = wf.getnchannels()
                sample_width = wf.getsampwidth()
                frames = wf.readframes(wf.getnframes())
        except Exception:
            logger.exception("Failed to parse WAV bytes")
            return

        if sample_rate != TARGET_SAMPLE_RATE or num_channels != TARGET_CHANNELS:
            logger.warning(
                "WAV format mismatch | got=%dHz/%dch | expected=%dHz/%dch",
                sample_rate, num_channels,
                TARGET_SAMPLE_RATE, TARGET_CHANNELS,
            )

        if sample_width != 2:
            logger.warning(
                "WAV sample width not 16-bit | got=%d bytes", sample_width
            )
            return

        bytes_per_sample = sample_width * num_channels
        frame_bytes = OUTPUT_SAMPLES_PER_FRAME * bytes_per_sample

        # Reset interrupt event agar pemutaran ini bisa dihentikan
        await self.interrupt()
        self._interrupt_event = asyncio.Event()
        interrupt_event = self._interrupt_event

        offset = 0
        total = len(frames)
        try:
            while offset < total:
                if interrupt_event.is_set():
                    logger.info("play_wav_bytes interrupted")
                    return

                piece = frames[offset:offset + frame_bytes]
                offset += frame_bytes

                if len(piece) < frame_bytes:
                    piece = piece + b"\x00" * (frame_bytes - len(piece))

                samples = np.frombuffer(piece, dtype=np.int16)
                if samples.size != OUTPUT_SAMPLES_PER_FRAME * num_channels:
                    # Amankan jika numpy memotong karena padding aneh
                    continue

                try:
                    frame = rtc.AudioFrame(
                        data=piece,
                        sample_rate=TARGET_SAMPLE_RATE,
                        num_channels=TARGET_CHANNELS,
                        samples_per_channel=OUTPUT_SAMPLES_PER_FRAME,
                    )
                    await self._source.capture_frame(frame)
                except Exception:
                    logger.exception("Failed to capture WAV frame")
                    return

            logger.info("Finished playing WAV bytes | bytes=%d", total)
        except asyncio.CancelledError:
            logger.info("play_wav_bytes cancelled")
            raise
        finally:
            # Lepas interrupt event agar tidak "nyangkut" untuk playback berikutnya
            if self._interrupt_event is interrupt_event:
                self._interrupt_event = None

    async def start_playback(self, path: str):
        await self.interrupt()
        self._interrupt_event = asyncio.Event()
        self._play_task = asyncio.create_task(
            self._play_wav_interruptible(path, self._interrupt_event)
        )
        return self._play_task

    async def _play_wav_interruptible(self, path: str, interrupt_event: asyncio.Event):
        try:
            async for frame in audio_frames_from_file(
                path, sample_rate=TARGET_SAMPLE_RATE, num_channels=TARGET_CHANNELS,
            ):
                if interrupt_event.is_set():
                    logger.info("Playback interrupted | path=%s", path)
                    return
                await self._source.capture_frame(frame)
            logger.info("Finished playing %s", path)
        except asyncio.CancelledError:
            logger.info("Playback cancelled | path=%s", path)
            raise

    async def interrupt(self):
        if self._interrupt_event is not None:
            self._interrupt_event.set()
            self._interrupt_event = None

        if self._play_task is not None and not self._play_task.done():
            self._play_task.cancel()
            try:
                await self._play_task
            except asyncio.CancelledError:
                pass
            self._play_task = None

        if hasattr(self._source, "clear_queue"):
            try:
                self._source.clear_queue()
            except Exception:
                logger.debug("Failed to clear AudioSource queue on interrupt")

    async def play_pcm_stream(
        self,
        pcm_iterator,
        sample_rate: int = TARGET_SAMPLE_RATE,
        num_channels: int = TARGET_CHANNELS,
        samples_per_channel: int = OUTPUT_SAMPLES_PER_FRAME,
    ):
        bytes_per_sample = 2
        frame_bytes = samples_per_channel * num_channels * bytes_per_sample
        leftover = b""

        await self.interrupt()
        self._interrupt_event = asyncio.Event()
        interrupt_event = self._interrupt_event

        async def _run():
            nonlocal leftover
            try:
                async for chunk in pcm_iterator:
                    if interrupt_event.is_set():
                        logger.info("PCM stream interrupted (outer)")
                        return
                    if not chunk:
                        continue

                    data = leftover + chunk
                    offset = 0

                    while offset + frame_bytes <= len(data):
                        if interrupt_event.is_set():
                            logger.info("PCM stream interrupted (inner)")
                            return

                        piece = data[offset:offset + frame_bytes]
                        offset += frame_bytes

                        samples = np.frombuffer(piece, dtype=np.int16)
                        if samples.size != samples_per_channel * num_channels:
                            leftover = piece
                            break

                        try:
                            frame = rtc.AudioFrame(
                                data=piece,
                                sample_rate=sample_rate,
                                num_channels=num_channels,
                                samples_per_channel=samples_per_channel,
                            )
                            await self._source.capture_frame(frame)
                        except Exception:
                            logger.exception("Failed to capture PCM frame")
                            return

                    leftover = data[offset:]

                if leftover and not interrupt_event.is_set():
                    pad = (-len(leftover)) % frame_bytes
                    if pad:
                        leftover = leftover + b"\x00" * pad
                    try:
                        frame = rtc.AudioFrame(
                            data=leftover,
                            sample_rate=sample_rate,
                            num_channels=num_channels,
                            samples_per_channel=len(leftover) // (bytes_per_sample * num_channels),
                        )
                        await self._source.capture_frame(frame)
                    except Exception:
                        logger.exception("Failed to flush final PCM frame")
                    leftover = b""

                logger.info("PCM stream playback finished")

            except asyncio.CancelledError:
                logger.info("PCM stream playback cancelled")
                raise

        self._play_task = asyncio.create_task(_run())
        return self._play_task

    async def wait_for_playback(self):
        if self._play_task is not None and not self._play_task.done():
            try:
                await self._play_task
            except asyncio.CancelledError:
                pass