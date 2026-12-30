import asyncio
import math
import time
from typing import Optional

import numpy as np
from livekit import rtc
from livekit.agents import vad
from livekit.plugins import silero
from realtime.STT.transcriber import AudioTranscriber

from config.settings import (
    AUDIO_INPUT_CHANNELS,
    AUDIO_INPUT_SAMPLE_RATE,
    BARGEIN_EOS_MIN_INTERVAL,
    BARGEIN_MIN_SPEECH_DURATION,
    BARGEIN_START_MIN_DURATION,
    BARGEIN_START_MIN_INTERVAL,
    VAD_ACTIVATION_THRESHOLD,
    VAD_FORCE_CPU,
    VAD_MIN_SILENCE_DURATION,
    VAD_MIN_SPEECH_DURATION,
    VAD_PREFIX_PADDING_DURATION,
    VAD_SAMPLE_RATE,
)
from observability.logging import get_logger

logger = get_logger(__name__)

VAD_CHANNELS = 1


class AudioListener:
    def __init__(self, participant: rtc.RemoteParticipant):
        self._participant = participant
        self._transcriptions: asyncio.Queue[str] = asyncio.Queue()
        self._transcriber = AudioTranscriber(
            transcriptions=self._transcriptions,
            merge_frames_to_float32=self._merge_frames_to_float32,
        )
        self._vad: Optional[vad.VAD] = None
        self._vad_stream: Optional[vad.VADStream] = None
        self._listen_task: Optional[asyncio.Task] = None
        self._vad_event_task: Optional[asyncio.Task] = None
        self._frame_count = 0

        self._last_eos_monotonic = 0.0
        self._eos_min_interval = BARGEIN_EOS_MIN_INTERVAL
        self._last_start_monotonic = 0.0
        self._start_min_interval = BARGEIN_START_MIN_INTERVAL
        self._start_min_duration = BARGEIN_START_MIN_DURATION
        self._min_speech_duration = BARGEIN_MIN_SPEECH_DURATION
        self._running = False
        self.speech_started_event = asyncio.Event()
        self._telemetry_last_log = 0.0
        self._telemetry_peak = 0
        self._telemetry_sq_sum = 0.0
        self._telemetry_samples = 0

    async def start(self):
        if self._running:
            logger.warning("AudioListener already running")
            return

        self._running = True

        self._vad = silero.VAD.load(
            sample_rate=VAD_SAMPLE_RATE,
            force_cpu=VAD_FORCE_CPU,
            min_speech_duration=VAD_MIN_SPEECH_DURATION,
            min_silence_duration=VAD_MIN_SILENCE_DURATION,
            prefix_padding_duration=VAD_PREFIX_PADDING_DURATION,
            activation_threshold=VAD_ACTIVATION_THRESHOLD,
        )
        self._vad_stream = self._vad.stream()
        self._telemetry_last_log = time.monotonic()

        logger.info(
            "AudioListener started | participant=%s | vad_activation_threshold=%.2f",
            self._participant.identity,
            VAD_ACTIVATION_THRESHOLD,
        )

        for pub in self._participant.track_publications.values():
            if pub.kind == rtc.TrackKind.KIND_AUDIO:
                pub.set_subscribed(True)

        track = None
        for _ in range(50):
            track = self._get_audio_track()
            if track is not None:
                break
            await asyncio.sleep(0.1)

        if track is None:
            logger.error("No audio track found for participant %s", self._participant.identity)
            self._running = False
            return

        self._vad_event_task = asyncio.create_task(self._consume_vad_events())

        audio_stream = rtc.AudioStream(
            track=track,
            sample_rate=AUDIO_INPUT_SAMPLE_RATE,
            num_channels=AUDIO_INPUT_CHANNELS,
        )

        try:
            frame_count = 0
            async for frame_event in audio_stream:
                if not self._running:
                    break
                frame = frame_event.frame
                self._frame_count += 1
                await self._handle_frame(frame)
                frame_count += 1
        except asyncio.CancelledError:
            logger.info("AudioListener task cancelled")
        except Exception:
            logger.exception("AudioListener loop error")
        finally:
            self._running = False
            logger.info("AudioListener stopped | total_frames=%d", self._frame_count)

    def _get_audio_track(self) -> Optional[rtc.RemoteAudioTrack]:
        for pub in self._participant.track_publications.values():
            if pub.kind == rtc.TrackKind.KIND_AUDIO and pub.subscribed:
                track = pub.track
                if isinstance(track, rtc.RemoteAudioTrack):
                    logger.info(
                        "Found audio track | sid=%s | name=%s | muted=%s",
                        track.sid, track.name, track.muted,
                    )
                    return track
        return None

    async def _handle_frame(self, frame: rtc.AudioFrame):
        try:
            pcm = np.frombuffer(frame.data, dtype=np.int16)
            if frame.num_channels > 1:
                pcm = pcm.reshape(-1, frame.num_channels)[:, 0].copy()
            if frame.sample_rate != VAD_SAMPLE_RATE:
                pcm = self._resample_to_16k(pcm, frame.sample_rate)

            if pcm.size > 0:
                frame_peak = int(np.max(np.abs(pcm.astype(np.int32))))
                if frame_peak > self._telemetry_peak:
                    self._telemetry_peak = frame_peak
                pcm_f = pcm.astype(np.float64) / 32768.0
                self._telemetry_sq_sum += float(np.dot(pcm_f, pcm_f))
                self._telemetry_samples += pcm.size

                now = time.monotonic()
                if now - self._telemetry_last_log >= 2.0:
                    rms = (
                        math.sqrt(self._telemetry_sq_sum / self._telemetry_samples)
                        if self._telemetry_samples > 0
                        else 0.0
                    )
                    rms_dbfs = 20.0 * math.log10(rms) if rms > 1e-9 else -96.0
                    logger.info(
                        "Audio level | participant=%s | peak=%d | rms_dbfs=%.1f",
                        self._participant.identity,
                        self._telemetry_peak,
                        rms_dbfs,
                    )
                    self._telemetry_last_log = now
                    self._telemetry_peak = 0
                    self._telemetry_sq_sum = 0.0
                    self._telemetry_samples = 0

            vad_frame = rtc.AudioFrame(
                data=pcm.tobytes(),
                sample_rate=VAD_SAMPLE_RATE,
                num_channels=1,
                samples_per_channel=len(pcm),
            )
            self._vad_stream.push_frame(vad_frame)
        except Exception:
            logger.exception("Frame processing failed")

    @staticmethod
    def _resample_to_16k(pcm: np.ndarray, source_rate: int) -> np.ndarray:
        if not len(pcm):
            return pcm
        duration = len(pcm) / source_rate
        target_len = int(round(duration * VAD_SAMPLE_RATE))
        if target_len <= 0:
            return pcm
        x_old = np.linspace(0.0, 1.0, len(pcm), endpoint=False)
        x_new = np.linspace(0.0, 1.0, target_len, endpoint=False)
        return np.interp(x_new, x_old, pcm).astype(np.int16)

    async def _consume_vad_events(self):
        try:
            async for event in self._vad_stream:
                if not self._running:
                    break

                if event.type == vad.VADEventType.START_OF_SPEECH:
                    now = time.monotonic()
                    delta = now - self._last_start_monotonic
                    self._last_start_monotonic = now

                    if event.speech_duration < self._start_min_duration:
                        logger.debug(
                            "VAD START_OF_SPEECH ignored as too short | dur=%.3f | threshold=%.3f",
                            event.speech_duration, self._start_min_duration,
                        )
                        continue

                    if delta < self._start_min_interval:
                        logger.info(
                            "VAD START_OF_SPEECH ignored as noise | delta=%.3f | speech_duration=%.3f",
                            delta, event.speech_duration,
                        )
                        continue

                    logger.info(
                        "VAD START_OF_SPEECH | speech_duration=%.3f",
                        event.speech_duration,
                    )
                    self.speech_started_event.set()

                elif event.type == vad.VADEventType.END_OF_SPEECH:
                    now = time.monotonic()
                    if now - self._last_eos_monotonic < self._eos_min_interval:
                        logger.info(
                            "VAD END_OF_SPEECH ignored as duplicate | delta=%.3f",
                            now - self._last_eos_monotonic,
                        )
                        continue
                    self._last_eos_monotonic = now

                    if event.speech_duration < self._min_speech_duration:
                        logger.info(
                            "VAD END_OF_SPEECH ignored as too short | speech_duration=%.3f | threshold=%.3f | frames=%d",
                            event.speech_duration, self._min_speech_duration, len(event.frames),
                        )
                        continue

                    logger.info(
                        "VAD END_OF_SPEECH | speech_duration=%.3f | frames=%d",
                        event.speech_duration, len(event.frames),
                    )
                    asyncio.create_task(self._transcriber.transcribe_segment(event))
                elif event.type == vad.VADEventType.INFERENCE_DONE:
                    pass
        except asyncio.CancelledError:
            logger.info("VAD event consumer cancelled")
        except Exception:
            logger.exception("VAD event consumer error")

    def _merge_frames_to_float32(self, frames: list[rtc.AudioFrame]) -> Optional[np.ndarray]:
        if not frames:
            return None

        pcm_list = []
        for f in frames:
            try:
                pcm = np.frombuffer(f.data, dtype=np.int16)
                if f.num_channels > 1:
                    pcm = pcm.reshape(-1, f.num_channels)[:, 0].copy()
                if f.sample_rate != VAD_SAMPLE_RATE:
                    duration = len(pcm) / f.sample_rate
                    target_len = int(duration * VAD_SAMPLE_RATE)
                    x_old = np.linspace(0, 1, len(pcm))
                    x_new = np.linspace(0, 1, target_len)
                    pcm = np.interp(x_new, x_old, pcm).astype(np.int16)
                pcm_list.append(pcm)
            except Exception:
                logger.warning("Failed to process frame during merge")
                continue

        if not pcm_list:
            return None

        combined = np.concatenate(pcm_list)
        return combined.astype(np.float32) / 32767.0

    async def get_transcription(self) -> str:
        return await self._transcriptions.get()

    def get_participant_identity(self) -> str:
        return self._participant.identity

    def get_participant_attributes(self) -> dict:
        return dict(getattr(self._participant, "attributes", {}) or {})

    def stop(self):
        self._running = False
        if self._listen_task and not self._listen_task.done():
            self._listen_task.cancel()
        if self._vad_event_task and not self._vad_event_task.done():
            self._vad_event_task.cancel()
        if self._vad_stream:
            self._vad_stream.end_input()
        logger.info("AudioListener stop requested")