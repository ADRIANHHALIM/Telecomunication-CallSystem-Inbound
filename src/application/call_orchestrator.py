import asyncio
import re
import time

import httpx
import redis.asyncio as redis
from livekit.agents import JobContext

from config.settings import (
    ACD_TIMEOUT,
    AGENT_BUSY_PATH,
    GREETING_PATH,
    GREETINGS_DIR,
    PIPER_LENGTH_SCALE,
    POLLING_INTERVAL_SECONDS,
    POLLING_TIMEOUT_SECONDS,
    REDIS_DB,
    REDIS_HOST,
    REDIS_PASSWORD,
    REDIS_PORT,
    SENTIMENT_ENABLED,
    SIP_CUCM_IP,
    SIP_DIALTONE,
    SIP_TRUNK_ID,
    TTS_ENGINE,
    load_ignored_speech_phrases,
    load_transfer_keywords,
    urgency_to_priority,
)
from observability.conversation_logger import ConversationLogger
from observability.logging import get_logger
from observability.webhook_notifier import WebhookNotifier
from realtime.analysis.caller_extractor import (
    CallerIdentityExtractor,
    merge_policy_with_identity,
)
from realtime.analysis.sentiment_analyzer import SentimentAnalyzer
from realtime.TTS.ai_agent import AIAgent
from realtime.livekit.audio.voice_output import VoiceOutput
from realtime.livekit.listener.audio_listener import AudioListener
from realtime.livekit.room import wait_for_sip_participant
from realtime.livekit.transfer import SIPTransferHandler
from telephony.sip.agent_allocator import (
    notify_agent_state,
    request_next_agent,
)
from telephony.sip.call import extract_caller_info
from telephony.sip.policy_lookup import lookup_policy_by_phone

logger = get_logger(__name__)


class CallOrchestrator:
    def __init__(self):
        self._ignored_phrases: set[str] = set()

    def _is_ignored_speech(self, text: str) -> bool:
        normalized = " ".join((text or "").lower().split())
        if not normalized:
            return True
        normalized = normalized.rstrip(".,!?;:")
        if not normalized:
            return True
        return normalized in self._ignored_phrases

    async def _rollback_failed_transfer(
        self,
        *,
        agent_id: str,
        extension: str,
        room_name: str,
        ai_agent: AIAgent,
        conversation_logger: ConversationLogger,
        acd_client: httpx.AsyncClient,
        reason: str,
    ) -> None:
        logger.warning(
            "Rolling back failed transfer | reason=%s | agentId=%s | "
            "extension=%s | room=%s",
            reason, agent_id, extension, room_name,
        )
        try:
            await notify_agent_state(
                state="DROPPED",
                agent_id=agent_id,
                extension=extension,
                session_id=room_name,
                dialog_id=room_name,
                client=acd_client,
            )
        except Exception:
            logger.exception(
                "Failed to notify DROPPED state during transfer rollback"
            )
        conversation_logger.set_transfer_requested(False)
        ai_agent.enable()

    @staticmethod
    def _compile_transfer_patterns(keywords: list[str]) -> list[re.Pattern]:
        patterns = []
        for kw in keywords:
            kw_clean = (kw or "").strip()
            if kw_clean:
                patterns.append(
                    re.compile(r"\b" + re.escape(kw_clean) + r"\b", re.IGNORECASE)
                )
        return patterns

    @staticmethod
    def _matches_transfer_keyword(
        text: str, patterns: list[re.Pattern]
    ) -> bool:
        if not text:
            return False
        return any(p.search(text) for p in patterns)

    async def handle_call(self, ctx: JobContext):
        logger.info("Handling call | room=%s", ctx.room.name)

        transfer_keywords = load_transfer_keywords()
        transfer_patterns = self._compile_transfer_patterns(transfer_keywords)
        logger.info("Transfer keywords loaded | count=%d", len(transfer_patterns))

        self._ignored_phrases = set(load_ignored_speech_phrases())
        logger.info(
            "Ignored speech phrases loaded | count=%d", len(self._ignored_phrases)
        )

        participant = await wait_for_sip_participant(ctx)
        caller = extract_caller_info(participant)

        logger.info(
            "Caller detected | identity=%s | name=%s | phone=%s | attributes=%s",
            caller.identity, caller.name, caller.phone_number, participant.attributes,
        )

        policy = await lookup_policy_by_phone(caller.phone_number or "")
        if policy:
            logger.info(
                "Policy data loaded | nomorPolis=%s | nama=%s | jenis=%s",
                policy.get("NomorPolis"), policy.get("NamaNasabah"),
                policy.get("JenisAsuransi"),
            )
        else:
            logger.warning(
                "No policy data for phone=%s; proceeding with empty call variables",
                caller.phone_number,
            )

        conversation_logger = ConversationLogger(
            room_id=ctx.room.name,
            session_id=ctx.room.name,
            transfer_extension="",
        )
        webhook_notifier = WebhookNotifier(
            room_id=ctx.room.name,
            session_id=ctx.room.name,
            phone_number=caller.phone_number,
            extension="",
        )

        greeting_path = GREETING_PATH
        if caller.phone_number:
            ext_greeting = GREETINGS_DIR / f"{caller.phone_number}.wav"
            if ext_greeting.exists():
                greeting_path = ext_greeting

        output = VoiceOutput(ctx)
        await output.start()

        logger.info("Playing greeting | path=%s", greeting_path)
        await output.play_wav(str(greeting_path))

        ai_agent = AIAgent(
            tts_engine=TTS_ENGINE,
            caller_extension=caller.phone_number,
            length_scale=PIPER_LENGTH_SCALE,
            policy=policy,
        )

        # Warm-up Chatterbox: kirim request TTS kosong (fire-and-forget)
        # supaya model "panas" saat AI pertama menjawab.
        # Tidak di-await agar tidak memblokir alur call.
        async def _warmup_tts():
            try:
                await ai_agent.speak_text("Halo")
                logger.info("Chatterbox warm-up completed")
            except Exception:
                logger.debug("Chatterbox warm-up failed (ignored)")

        asyncio.create_task(_warmup_tts())

        sentiment_analyzer = SentimentAnalyzer()
        caller_extractor = CallerIdentityExtractor()

        acd_client = httpx.AsyncClient(
            timeout=ACD_TIMEOUT,
            limits=httpx.Limits(
                max_keepalive_connections=10,
                max_connections=20,
                keepalive_expiry=30.0,
            ),
        )

        logger.info("CALL ACTIVE - Starting audio listener")

        listener = AudioListener(participant=participant)
        listen_task = asyncio.create_task(listener.start())

        transfer_triggered = False
        agent_listener = None
        agent_listen_task = None

        webhook_active = False
        webhook_task: asyncio.Task | None = None
        sentiment_task: asyncio.Task | None = None
        agent_ready_event = asyncio.Event()
        agent_ready_info: dict | None = None
        webhook_timeout_event = asyncio.Event()
        webhook_started_at: float = 0.0
        customer_disconnected_event = asyncio.Event()

        def _on_participant_disconnected(p) -> None:
            if getattr(p, "identity", None) == participant.identity:
                logger.info(
                    "Customer participant disconnected | identity=%s | room=%s",
                    participant.identity, ctx.room.name,
                )
                customer_disconnected_event.set()

        if hasattr(ctx.room, "on"):
            ctx.room.on("participant_disconnected", _on_participant_disconnected)

        conversation_messages: list[dict] = []

        def _append_message(speaker: str, text: str) -> None:
            if text and text.strip():
                conversation_messages.append(
                    {"speaker": speaker, "text": text.strip()}
                )

        async def _webhook_listener() -> None:
            nonlocal agent_ready_info
            channel = f"agent_ready:{ctx.room.name}"
            r: redis.Redis | None = None
            pubsub = None
            try:
                r = redis.Redis(
                    host=REDIS_HOST,
                    port=REDIS_PORT,
                    db=REDIS_DB,
                    password=REDIS_PASSWORD or None,
                    decode_responses=True,
                )
                pubsub = r.pubsub()
                await pubsub.subscribe(channel)
                logger.info(
                    "Webhook subscribed | channel=%s | timeout=%.0fs",
                    channel, POLLING_TIMEOUT_SECONDS,
                )

                deadline = time.monotonic() + POLLING_TIMEOUT_SECONDS
                while webhook_active and not customer_disconnected_event.is_set():
                    if time.monotonic() > deadline:
                        logger.warning("Webhook timeout | channel=%s", channel)
                        webhook_timeout_event.set()
                        return

                    msg = await pubsub.get_message(
                        ignore_subscribe_messages=True,
                        timeout=1.0,
                    )
                    if not msg:
                        continue

                    if msg.get("type") != "message":
                        continue

                    try:
                        import json as _json
                        payload = _json.loads(msg["data"])
                    except Exception:
                        logger.exception("Failed to parse webhook payload")
                        continue

                    event_type = payload.get("event")
                    logger.info(
                        "Webhook event received | session=%s | event=%s",
                        ctx.room.name, event_type,
                    )

                    if event_type == "assigned":
                        data = payload.get("data") or {}
                        ext = data.get("extension") or data.get("agentId")
                        if ext:
                            agent_ready_info = {
                                "extension": str(ext),
                                "agentId": str(data.get("agentId") or ext),
                                "sessionId": payload.get("sessionId"),
                                "teamName": None,
                                "reason": "webhook_assigned",
                            }
                            logger.info(
                                "Webhook assigned | extension=%s | agentId=%s",
                                agent_ready_info["extension"],
                                agent_ready_info["agentId"],
                            )
                            agent_ready_event.set()
                            return
                        else:
                            logger.warning(
                                "assigned event missing extension | payload=%s",
                                payload,
                            )
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Webhook listener error")
            finally:
                try:
                    if pubsub is not None:
                        await pubsub.unsubscribe(channel)
                        await pubsub.close()
                except Exception:
                    pass
                try:
                    if r is not None:
                        await r.close()
                except Exception:
                    pass

        async def _sentiment_loop() -> None:
            if not SENTIMENT_ENABLED:
                return
            start = time.monotonic()
            last_count = 0
            while webhook_active:
                try:
                    await asyncio.sleep(1.0)
                except asyncio.CancelledError:
                    raise
                if not webhook_active:
                    return
                if len(conversation_messages) == last_count:
                    continue
                last_count = len(conversation_messages)
                elapsed = time.monotonic() - start
                try:
                    await sentiment_analyzer.analyze(
                        messages=conversation_messages,
                        elapsed_seconds=elapsed,
                    )
                except Exception:
                    logger.exception("Sentiment loop error")

        async def _start_webhook() -> None:
            nonlocal webhook_active, webhook_task, sentiment_task, webhook_started_at
            if webhook_active:
                return
            webhook_active = True
            webhook_started_at = time.monotonic()
            agent_ready_event.clear()
            webhook_timeout_event.clear()
            webhook_task = asyncio.create_task(_webhook_listener())
            if SENTIMENT_ENABLED:
                sentiment_task = asyncio.create_task(_sentiment_loop())
            else:
                sentiment_task = None
            logger.info(
                "Webhook listener started | sentiment=%s | timeout=%.0fs",
                "enabled (1.0s)" if SENTIMENT_ENABLED else "disabled",
                POLLING_TIMEOUT_SECONDS,
            )

        async def _stop_webhook() -> None:
            nonlocal webhook_active, webhook_task, sentiment_task
            webhook_active = False
            for t in (webhook_task, sentiment_task):
                if t is not None and not t.done():
                    t.cancel()
                    try:
                        await t
                    except asyncio.CancelledError:
                        pass
            webhook_task = None
            sentiment_task = None
            logger.info("Webhook listener stopped")

        def _assign_agent_listener(al: AudioListener) -> None:
            nonlocal agent_listener, agent_listen_task
            agent_listener = al
            agent_listen_task = asyncio.create_task(al.start())

        async def _do_transfer(agent_info: dict) -> bool:
            assigned_extension = agent_info["extension"]
            assigned_agent_id = str(
                agent_info.get("agentId") or assigned_extension
            )
            logger.info(
                "Transferring to agent | agentId=%s | extension=%s | "
                "team=%s | sessionId=%s",
                assigned_agent_id, assigned_extension,
                agent_info.get("teamName"), agent_info.get("sessionId"),
            )
            conversation_logger.set_transfer_extension(assigned_extension)
            webhook_notifier.set_extension(assigned_extension)

            transfer_handler = SIPTransferHandler(
                ctx=ctx,
                participant=participant,
                trunk_id=SIP_TRUNK_ID,
                cucm_ip=SIP_CUCM_IP,
                extension=assigned_extension,
                dialtone=SIP_DIALTONE,
            )
            ai_agent.disable()
            result = await transfer_handler.transfer_to_agent_with_monitoring()
            if not result.get("success"):
                logger.error(
                    "Transfer failed | extension=%s | message=%s",
                    assigned_extension, result.get("message"),
                )
                await self._rollback_failed_transfer(
                    agent_id=assigned_agent_id,
                    extension=assigned_extension,
                    room_name=ctx.room.name,
                    ai_agent=ai_agent,
                    conversation_logger=conversation_logger,
                    acd_client=acd_client,
                    reason="sip_transfer_failed",
                )
                return False

            logger.info(
                "Transfer successful | agent=%s | confirmed=%s",
                result["participant_identity"], result.get("confirmed", False),
            )

            agent_participant = None
            for p in ctx.room.remote_participants.values():
                if p.identity == result["participant_identity"]:
                    agent_participant = p
                    break
            if not agent_participant:
                logger.warning(
                    "Agent participant not found; rolling back transfer "
                    "and keeping customer listener"
                )
                await self._rollback_failed_transfer(
                    agent_id=assigned_agent_id,
                    extension=assigned_extension,
                    room_name=ctx.room.name,
                    ai_agent=ai_agent,
                    conversation_logger=conversation_logger,
                    acd_client=acd_client,
                    reason="agent_participant_not_found",
                )
                return False

            logger.info(
                "Starting agent audio listener | identity=%s",
                agent_participant.identity,
            )
            al = AudioListener(participant=agent_participant)
            _assign_agent_listener(al)

            conversation_logger.set_human_agent_active(
                agent_participant.identity
            )

            try:
                await notify_agent_state(
                    state="TALKING",
                    agent_id=str(agent_info.get("agentId") or assigned_extension),
                    extension=assigned_extension,
                    session_id=ctx.room.name,
                    dialog_id=ctx.room.name,
                    client=acd_client,
                )
            except Exception:
                logger.exception("Failed to notify TALKING state")

            await self._monitor_both(
                customer_listener=listener,
                agent_listener=al,
                transfer_handler=transfer_handler,
                customer_identity=participant.identity,
                agent_identity=agent_participant.identity,
                conversation_logger=conversation_logger,
                webhook_notifier=webhook_notifier,
                assigned_extension=assigned_extension,
                assigned_agent_id=str(agent_info.get("agentId") or assigned_extension),
                acd_client=acd_client,
            )
            return True

        try:
            while not customer_disconnected_event.is_set():
                if webhook_active and agent_ready_event.is_set():
                    await _stop_webhook()
                    info = agent_ready_info
                    agent_ready_info = None
                    if info and not customer_disconnected_event.is_set():
                        try:
                            await output.interrupt()
                        except Exception:
                            logger.exception("Failed to interrupt AI")

                        logger.info(
                            "Webhook assigned — langsung transfer | extension=%s",
                            info.get("extension"),
                        )
                        transfer_triggered = True
                        ok = await _do_transfer(info)
                        if ok:
                            break
                        transfer_triggered = False
                        continue

                if webhook_active and webhook_timeout_event.is_set():
                    await _stop_webhook()
                    transfer_triggered = False
                    logger.warning("Webhook timeout reached; informing customer")
                    if ai_agent.enabled and not customer_disconnected_event.is_set():
                        try:
                            wav = await ai_agent.speak_text(
                                "Mohon maaf Bapak, agent kami masih sibuk. "
                                "Silakan hubungi kami kembali beberapa saat lagi. "
                                "Terima kasih."
                            )
                            if wav:
                                await output.play_wav_bytes(wav)
                        except Exception:
                            logger.exception("Failed to play timeout message")
                    continue

                # Tunggu salah satu dari: transkripsi baru, webhook assigned,
                # webhook timeout, atau nasabah disconnect.
                transcript_task = asyncio.create_task(
                    listener.get_transcription()
                )
                ready_task = asyncio.create_task(agent_ready_event.wait())
                timeout_task = asyncio.create_task(
                    webhook_timeout_event.wait()
                )
                disconnect_task = asyncio.create_task(
                    customer_disconnected_event.wait()
                )

                done, _ = await asyncio.wait(
                    {transcript_task, ready_task, timeout_task, disconnect_task},
                    return_when=asyncio.FIRST_COMPLETED,
                )

                # Batalkan task yang belum selesai
                for t in (transcript_task, ready_task, timeout_task, disconnect_task):
                    if t not in done and not t.done():
                        t.cancel()
                        try:
                            await t
                        except asyncio.CancelledError:
                            pass

                # Prioritas 0: nasabah hangup → keluar bersih
                if disconnect_task in done or customer_disconnected_event.is_set():
                    logger.info(
                        "Customer hung up in main loop; ending call cleanly | room=%s",
                        ctx.room.name,
                    )
                    break

                # Prioritas 1: webhook assigned → transfer segera
                if ready_task in done and agent_ready_event.is_set():
                    logger.info(
                        "Webhook assigned detected without transcription; "
                        "transferring immediately"
                    )
                    continue

                # Prioritas 2: webhook timeout → beri tahu nasabah
                if timeout_task in done and webhook_timeout_event.is_set():
                    logger.info(
                        "Webhook timeout detected without transcription"
                    )
                    continue

                # Prioritas 3: transkripsi baru → proses normal
                if transcript_task in done:
                    try:
                        transcription = transcript_task.result()
                    except Exception:
                        logger.exception("Failed to get transcription")
                        continue
                else:
                    # Tidak ada yang selesai (harusnya tidak terjadi)
                    continue

                logger.info("CUSTOMER TRANSCRIPTION: %s", transcription)

                if self._is_ignored_speech(transcription):
                    logger.info(
                        "Ignored speech (main loop) | text=%s", transcription
                    )
                    continue

                conversation_logger.log_customer(transcription)
                webhook_notifier.send_customer(transcription)
                _append_message("nasabah", transcription)

                if not transfer_triggered and self._matches_transfer_keyword(
                    transcription, transfer_patterns
                ):
                    logger.info("Transfer keyword detected: %s", transcription)
                    transfer_triggered = True
                    conversation_logger.set_transfer_requested(True)

                    extracted_identity = await caller_extractor.extract(
                        conversation_messages
                    )
                    effective_policy = merge_policy_with_identity(
                        policy, extracted_identity
                    )
                    if any(extracted_identity.values()):
                        conversation_logger.set_extracted_identity(
                            extracted_identity
                        )
                    logger.info(
                        "Reconciled caller identity for ACD | nama=%s | "
                        "nomor_pelanggan=%s | email=%s | ringkasan=%s",
                        effective_policy.get("NamaNasabah") or "-",
                        effective_policy.get("NomorPolis") or "-",
                        effective_policy.get("Email") or "-",
                        extracted_identity.get("ringkasan") or "-",
                    )

                    agent_info = await request_next_agent(
                        room_name=ctx.room.name,
                        caller_identity=caller.identity,
                        caller_phone=caller.phone_number,
                        policy=effective_policy,
                        client=acd_client,
                    )

                    if agent_info is None:
                        logger.warning(
                            "ACD next-agent failed (network/DNS/HTTP error); "
                            "resetting transfer_triggered to allow retry | room=%s",
                            ctx.room.name,
                        )
                        transfer_triggered = False
                        conversation_logger.set_transfer_requested(False)

                        if AGENT_BUSY_PATH.exists():
                            try:
                                listener.speech_started_event.clear()
                                await output.play_wav(str(AGENT_BUSY_PATH))
                            except Exception:
                                logger.exception("Failed to play agent_busy.wav")
                        continue

                    if not agent_info.get("available"):
                        queued = bool(agent_info.get("queued", True))
                        logger.warning(
                            "No agent available | queued=%s | position=%s | "
                            "reason=%s | room=%s",
                            queued,
                            agent_info.get("position"),
                            agent_info.get("reason"),
                            ctx.room.name,
                        )
                        conversation_logger.set_transfer_requested(False)

                        if AGENT_BUSY_PATH.exists():
                            try:
                                listener.speech_started_event.clear()
                                await output.play_wav(str(AGENT_BUSY_PATH))
                            except Exception:
                                logger.exception("Failed to play agent_busy.wav")
                        else:
                            logger.warning(
                                "agent_busy.wav not found | path=%s",
                                AGENT_BUSY_PATH,
                            )

                        if queued:
                            await _start_webhook()
                        else:
                            transfer_triggered = False
                        continue

                    ok = await _do_transfer(agent_info)
                    if ok:
                        break
                    transfer_triggered = False
                    continue

                if ai_agent.enabled:
                    listener.speech_started_event.clear()

                    async def _pcm_from_ai():
                        got_any = False
                        spoken_sentences: list[str] = []
                        try:
                            async for _answer, pcm_chunk in ai_agent.ask_and_stream(
                                transcription
                            ):
                                got_any = True
                                if _answer and (
                                    not spoken_sentences
                                    or spoken_sentences[-1] != _answer
                                ):
                                    spoken_sentences.append(_answer)
                                yield pcm_chunk
                        finally:
                            if spoken_sentences:
                                full_answer = " ".join(spoken_sentences).strip()
                                if full_answer:
                                    conversation_logger.log_ai(full_answer)
                                    webhook_notifier.send_ai(full_answer)
                                    _append_message("agent", full_answer)
                        if not got_any:
                            fallback = (
                                "Mohon maaf, bisa diulangi kembali pertanyaannya?"
                            )
                            logger.warning(
                                "AI returned no audio; playing fallback response"
                            )
                            try:
                                async for chunk in ai_agent._tts.synthesize_stream_pcm(
                                    fallback
                                ):
                                    if chunk:
                                        yield chunk
                            except Exception:
                                logger.debug("Fallback TTS failed (ignored)")

                    try:
                        play_task = await output.play_pcm_stream(_pcm_from_ai())
                        barge_in_task = asyncio.create_task(
                            listener.speech_started_event.wait()
                        )
                        agent_ready_task = asyncio.create_task(
                            agent_ready_event.wait()
                        )
                        play_disconnect_task = asyncio.create_task(
                            customer_disconnected_event.wait()
                        )

                        done, _ = await asyncio.wait(
                            {
                                play_task,
                                barge_in_task,
                                agent_ready_task,
                                play_disconnect_task,
                            },
                            return_when=asyncio.FIRST_COMPLETED,
                        )

                        for t in (barge_in_task, agent_ready_task, play_disconnect_task):
                            if t not in done and not t.done():
                                t.cancel()
                                try:
                                    await t
                                except asyncio.CancelledError:
                                    pass

                        if play_disconnect_task in done or customer_disconnected_event.is_set():
                            logger.info(
                                "Customer disconnected during AI speech; stopping playback"
                            )
                            await output.interrupt()
                            break

                        if agent_ready_task in done:
                            logger.info(
                                "Webhook assigned during AI speech; "
                                "interrupting AI to transfer immediately"
                            )
                            await output.interrupt()
                            continue

                        if barge_in_task in done:
                            logger.info(
                                "Barge-in detected: interrupting TTS "
                                "stream so customer speech can be processed"
                            )
                            await output.interrupt()
                    except Exception:
                        logger.exception("Streaming playback failed")

        except asyncio.CancelledError:
            logger.info("Transcription loop cancelled")
        finally:
            if hasattr(ctx.room, "off"):
                try:
                    ctx.room.off(
                        "participant_disconnected",
                        _on_participant_disconnected,
                    )
                except Exception:
                    pass
            await _stop_webhook()
            listener.stop()
            listen_task.cancel()
            if agent_listener is not None:
                agent_listener.stop()
                agent_listen_task.cancel()
            await asyncio.gather(
                listen_task,
                agent_listen_task if agent_listen_task else asyncio.sleep(0),
                return_exceptions=True,
            )

            try:
                await ai_agent.aclose()
            except Exception:
                logger.exception("Failed to close AIAgent")
            try:
                await sentiment_analyzer.close()
            except Exception:
                logger.exception("Failed to close SentimentAnalyzer")
            try:
                await caller_extractor.aclose()
            except Exception:
                logger.exception("Failed to close CallerIdentityExtractor")
            try:
                await acd_client.aclose()
            except Exception:
                logger.exception("Failed to close ACD client")

            conversation_logger.save()

    async def _monitor_both(
        self,
        customer_listener: AudioListener,
        agent_listener: AudioListener,
        transfer_handler: SIPTransferHandler,
        customer_identity: str,
        agent_identity: str,
        conversation_logger: ConversationLogger,
        webhook_notifier: WebhookNotifier,
        assigned_extension: str,
        assigned_agent_id: str,
        acd_client: httpx.AsyncClient,
    ) -> None:
        async def _monitor_customer():
            while True:
                text = await customer_listener.get_transcription()
                logger.info(
                    "CUSTOMER TRANSCRIPTION | identity=%s | text=%s",
                    customer_listener.get_participant_identity(), text,
                )
                if self._is_ignored_speech(text):
                    logger.debug(
                        "Ignored speech (monitor customer) | text=%s", text
                    )
                    continue
                conversation_logger.log_customer(text)
                webhook_notifier.send_customer(text)

        async def _monitor_agent():
            while True:
                text = await agent_listener.get_transcription()
                logger.info(
                    "AGENT TRANSCRIPTION | identity=%s | text=%s",
                    agent_listener.get_participant_identity(), text,
                )
                if self._is_ignored_speech(text):
                    logger.debug(
                        "Ignored speech (monitor agent) | text=%s", text
                    )
                    continue
                conversation_logger.log_human_agent(text)
                webhook_notifier.send_human_agent(text)

        async def _notify_dropped(reason: str) -> None:
            room_name = transfer_handler.ctx.room.name
            try:
                await notify_agent_state(
                    state="DROPPED",
                    agent_id=assigned_agent_id,
                    extension=assigned_extension,
                    session_id=room_name,
                    dialog_id=room_name,
                    client=acd_client,
                )
                logger.info(
                    "Notified DROPPED | reason=%s | room=%s",
                    reason, room_name,
                )
            except Exception:
                logger.exception("Failed to notify DROPPED state")

        async def _monitor_customer_disconnect():
            room = transfer_handler.ctx.room
            while True:
                await asyncio.sleep(0.5)
                if not any(
                    p.identity == customer_identity
                    for p in room.remote_participants.values()
                ):
                    logger.info(
                        "Customer disconnected | hanging up agent=%s",
                        agent_identity,
                    )
                    await _notify_dropped("customer_disconnected")
                    await transfer_handler.hangup_agent(agent_identity)
                    return

        async def _monitor_agent_disconnect():
            room = transfer_handler.ctx.room
            while True:
                await asyncio.sleep(0.5)
                if not any(
                    p.identity == agent_identity
                    for p in room.remote_participants.values()
                ):
                    logger.info(
                        "Agent disconnected | hanging up customer=%s",
                        customer_identity,
                    )
                    await _notify_dropped("agent_disconnected")
                    await transfer_handler.hangup_customer(customer_identity)
                    return

        monitor_cust_task = asyncio.create_task(_monitor_customer())
        monitor_agent_task = asyncio.create_task(_monitor_agent())
        cust_disc_task = asyncio.create_task(_monitor_customer_disconnect())
        agent_disc_task = asyncio.create_task(_monitor_agent_disconnect())

        try:
            await asyncio.wait(
                {cust_disc_task, agent_disc_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
        finally:
            for t in (
                monitor_cust_task,
                monitor_agent_task,
                cust_disc_task,
                agent_disc_task,
            ):
                if not t.done():
                    t.cancel()
            await asyncio.gather(
                monitor_cust_task,
                monitor_agent_task,
                cust_disc_task,
                agent_disc_task,
                return_exceptions=True,
            )