"""Offline unit test suite for CT 5526 Inbound AI Voice Agent."""

import asyncio
import json
import sys
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from unittest import mock

import httpx

SRC_DIR = Path(__file__).resolve().parents[1] / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from application.call_orchestrator import CallOrchestrator  # noqa: E402
from config.settings import load_transfer_keywords  # noqa: E402
from observability.conversation_logger import ConversationLogger  # noqa: E402
from observability.webhook_notifier import WebhookNotifier  # noqa: E402
from realtime.STT.transcriber import AudioTranscriber  # noqa: E402
from realtime.TTS.ai_agent import (  # noqa: E402
    AIAgent,
    extract_complete_sentences,
    format_policy_context,
    format_wib_time_context,
)
from realtime.analysis.caller_extractor import (  # noqa: E402
    CallerIdentityExtractor,
    extract_identity_regex,
    merge_policy_with_identity,
)
from realtime.livekit.audio.voice_output import VoiceOutput  # noqa: E402
from realtime.livekit.transfer import SIPTransferHandler  # noqa: E402
from telephony.sip import policy_lookup  # noqa: E402
from telephony.sip.agent_allocator import (  # noqa: E402
    notify_agent_state,
    request_next_agent,
)


class TestWebhookNotifier(unittest.TestCase):
    def test_disabled_noop_and_nonblocking_submit(self):
        with tempfile.TemporaryDirectory() as tmp:
            w_off = WebhookNotifier(
                room_id="ava-call_1017_abc",
                url="https://nonexistent.invalid/hook",
                output_dir=Path(tmp),
                enabled=False,
            )
            t0 = time.perf_counter()
            w_off.send_customer("Halo")
            w_off.send_ai("Selamat siang")
            self.assertLess((time.perf_counter() - t0) * 1000, 50.0)
            self.assertEqual(list(Path(tmp).glob("*.json")), [])

            w_on = WebhookNotifier(
                room_id="ava-call_1017_xyz",
                url="https://nonexistent.invalid/hook",
                output_dir=Path(tmp),
                timeout=0.5,
                enabled=True,
            )
            t1 = time.perf_counter()
            w_on.send_customer("Halo tes")
            self.assertLess((time.perf_counter() - t1) * 1000, 50.0)


class TestAgentAllocator(unittest.IsolatedAsyncioTestCase):
    async def test_network_error_returns_none(self):
        def err_handler(request):
            raise httpx.ConnectError("DNS failed")

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(err_handler)
        ) as client:
            res = await request_next_agent(
                room_name="room-err", caller_identity="sip_1017", client=client
            )
        self.assertIsNone(res)

    async def test_busy_returns_queued_dict(self):
        def busy_handler(request):
            return httpx.Response(
                200,
                json={"available": False, "position": 1, "reason": "all_busy"},
            )

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(busy_handler)
        ) as client:
            res = await request_next_agent(
                room_name="room-busy", caller_identity="sip_1017", client=client
            )
        self.assertIsNotNone(res)
        self.assertFalse(res["available"])
        self.assertTrue(res["queued"])

    async def test_allocated_and_409_and_notify_state(self):
        def ok_handler(request):
            if request.url.path.endswith("next-agent"):
                return httpx.Response(
                    200,
                    json={"available": True, "agentId": "4032", "extension": "4032"},
                )
            body = json.loads(request.content.decode())
            return httpx.Response(200, json={"received": body})

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(ok_handler)
        ) as client:
            res = await request_next_agent(
                room_name="room-ok", caller_identity="sip_1017", client=client
            )
            self.assertTrue(res["available"])
            self.assertEqual(res["extension"], "4032")

            ok = await notify_agent_state(
                state="DROPPED",
                agent_id="4032",
                extension="4032",
                session_id="room-ok",
                dialog_id="room-ok",
                client=client,
            )
            self.assertTrue(ok)


class TestCallOrchestratorLogic(unittest.IsolatedAsyncioTestCase):
    def test_word_boundary_transfer_keywords(self):
        patterns = CallOrchestrator._compile_transfer_patterns(
            load_transfer_keywords()
        )
        self.assertTrue(
            CallOrchestrator._matches_transfer_keyword(
                "Tolong sambungkan ke agent ya", patterns
            )
        )
        self.assertTrue(
            CallOrchestrator._matches_transfer_keyword(
                "Saya mau bicara dengan orang", patterns
            )
        )
        self.assertFalse(
            CallOrchestrator._matches_transfer_keyword(
                "Dia adalah seorang nasabah baru", patterns
            )
        )
        self.assertFalse(
            CallOrchestrator._matches_transfer_keyword(
                "Tolong cek docs tagihan saya", patterns
            )
        )

    async def test_rollback_failed_transfer(self):
        captured = []

        def handler(req):
            captured.append(json.loads(req.content.decode()))
            return httpx.Response(200, json={"ok": True})

        class DummyAI:
            def __init__(self):
                self.enabled = False

            def enable(self):
                self.enabled = True

        class DummyLogger:
            def __init__(self):
                self.transfer_requested = True

            def set_transfer_requested(self, v):
                self.transfer_requested = v

        orch = CallOrchestrator()
        ai = DummyAI()
        clog = DummyLogger()
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(handler)
        ) as client:
            await orch._rollback_failed_transfer(
                agent_id="4032",
                extension="4032",
                room_name="ava-call_test",
                ai_agent=ai,
                conversation_logger=clog,
                acd_client=client,
                reason="sip_404",
            )

        self.assertEqual(len(captured), 1)
        self.assertEqual(captured[0]["state"], "DROPPED")
        self.assertEqual(captured[0]["sessionId"], "ava-call_test")
        self.assertEqual(captured[0]["dialogId"], "ava-call_test")
        self.assertTrue(ai.enabled)
        self.assertFalse(clog.transfer_requested)


class TestAIAgentStreamingAndContext(unittest.IsolatedAsyncioTestCase):
    def test_wib_time_and_policy_context(self):
        wib = timezone(timedelta(hours=7))
        self.assertIn(
            "Selamat pagi",
            format_wib_time_context(datetime(2026, 12, 31, 8, 15, tzinfo=wib)),
        )
        self.assertIn(
            "Selamat siang",
            format_wib_time_context(datetime(2026, 12, 31, 13, 0, tzinfo=wib)),
        )
        self.assertIn(
            "Selamat sore",
            format_wib_time_context(datetime(2026, 12, 31, 16, 30, tzinfo=wib)),
        )
        self.assertIn(
            "Selamat malam",
            format_wib_time_context(datetime(2026, 12, 31, 20, 0, tzinfo=wib)),
        )

        pol = format_policy_context(
            {
                "NamaNasabah": "Test Nasabah",
                "NomorPolis": "POL-999",
                "JenisAsuransi": "Asuransi Jiwa",
            }
        )
        self.assertIn("DATA PELANGGAN", pol)
        self.assertIn("POL-999", pol)

    def test_sentence_splitter(self):
        sents, rem = extract_complete_sentences(
            "Baik Bapak, polis Anda aktif. Ada lagi yang bisa dibantu? Sebentar"
        )
        self.assertEqual(
            sents,
            [
                "Baik Bapak, polis Anda aktif.",
                "Ada lagi yang bisa dibantu?",
            ],
        )
        self.assertEqual(rem, "Sebentar")

        # Should not split on short abbreviation "No."
        sents2, rem2 = extract_complete_sentences("Polis No. 12345 masih")
        self.assertEqual(sents2, [])
        self.assertIn("No.", rem2)

    async def test_ask_stream_sentences_and_history_rollback(self):
        lines = [
            json.dumps({"message": {"content": "Baik Bapak, "}, "done": False}),
            json.dumps({"message": {"content": "polis Anda aktif. "}, "done": False}),
            json.dumps({"message": {"content": "Ada yang lain?"}, "done": False}),
            json.dumps({"message": {"content": ""}, "done": True}),
        ]
        body = ("\n".join(lines) + "\n").encode("utf-8")

        def stream_handler(req):
            return httpx.Response(200, content=body)

        agent = AIAgent(
            tts_engine="chatterbox",
            policy={"NamaNasabah": "Demo", "NomorPolis": "P-1"},
        )
        agent._http_client = httpx.AsyncClient(
            transport=httpx.MockTransport(stream_handler)
        )
        try:
            got = []
            async for sent in agent.ask_stream_sentences("Cek polis saya"):
                got.append(sent)
            self.assertEqual(
                got, ["Baik Bapak, polis Anda aktif.", "Ada yang lain?"]
            )
            self.assertEqual(len(agent._conversation_history), 3)
            self.assertEqual(agent._conversation_history[-1]["role"], "assistant")
        finally:
            await agent.aclose()


class TestSIPTransferMonitoring(unittest.IsolatedAsyncioTestCase):
    async def test_active_confirmation_and_early_disconnect(self):
        class FakeParticipant:
            def __init__(self, identity, status):
                self.identity = identity
                self.attributes = {"sip.callStatus": status}
                self.state = "ACTIVE"

        class FakeRoom:
            def __init__(self):
                self.name = "ava-call_test"
                self.remote_participants = {}

        class FakeCtx:
            def __init__(self, status):
                self.room = FakeRoom()
                self._status = status

            async def add_sip_participant(self, **kw):
                if self._status is not None:
                    self.room.remote_participants[kw["participant_identity"]] = (
                        FakeParticipant(kw["participant_identity"], self._status)
                    )
                return {"ok": True}

        # Active status confirms immediately
        th_ok = SIPTransferHandler(
            ctx=FakeCtx("active"), participant=None, extension="4032"
        )
        res_ok = await th_ok.transfer_to_agent_with_monitoring(ring_timeout=3.0)
        self.assertTrue(res_ok["success"])
        self.assertTrue(res_ok["confirmed"])
        self.assertEqual(res_ok["call_status"], "active")

        # Hangup status fails fast
        th_fail = SIPTransferHandler(
            ctx=FakeCtx("hangup"), participant=None, extension="4032"
        )
        res_fail = await th_fail.transfer_to_agent_with_monitoring(ring_timeout=3.0)
        self.assertFalse(res_fail["success"])
        self.assertFalse(res_fail["confirmed"])


class TestAudioAndLogger(unittest.IsolatedAsyncioTestCase):
    async def test_whisper_vad_alignment_and_voice_output_clear_queue(self):
        class FakeWhisper:
            def __init__(self):
                self.last_kwargs = None

            def transcribe(self, audio, **kw):
                self.last_kwargs = kw
                return [], None

        tr = object.__new__(AudioTranscriber)
        tr._whisper = FakeWhisper()
        tr._whisper_language = "id"
        tr._transcribe_sync([0.0] * 1600)
        self.assertFalse(tr._whisper.last_kwargs["condition_on_previous_text"])
        self.assertIn("vad_parameters", tr._whisper.last_kwargs)

        class FakeSource:
            def __init__(self):
                self.cleared = False

            def clear_queue(self):
                self.cleared = True

        vo = object.__new__(VoiceOutput)
        vo._source = FakeSource()
        vo._interrupt_event = None
        vo._play_task = None
        await vo.interrupt()
        self.assertTrue(vo._source.cleared)

    def test_conversation_logger_atomic_save(self):
        with tempfile.TemporaryDirectory() as tmp:
            clog = ConversationLogger(
                room_id="ava-call_test",
                session_id="ava-call_test",
                output_dir=Path(tmp),
            )
            clog.log_customer("Halo")
            clog.log_ai("Selamat siang")
            clog.set_extracted_identity({"nama": "Oscar", "nomor_pelanggan": "232256"})
            saved = clog.save()
            data = json.loads(saved.read_text(encoding="utf-8"))
            self.assertEqual(len(data["conversation"]), 2)
            self.assertEqual(data["extracted_identity"]["nama"], "Oscar")
            self.assertEqual(list(Path(tmp).glob("*.tmp")), [])


class TestCallerIdentityAndPolicyOverride(unittest.IsolatedAsyncioTestCase):
    async def test_regex_and_llm_override_static_policy_in_acd_payload(self):
        messages = [
            {"speaker": "nasabah", "text": "Halo saya Felix mau komplain tagihan."},
            {"speaker": "agent", "text": "Boleh sebutkan nama lengkap dan nomor pelanggan?"},
            {"speaker": "nasabah", "text": "Nama saya Oscar, nomor pelanggannya 232256."},
            {"speaker": "nasabah", "text": "Tagihan 236.000 sudah dibayar tapi belum update."},
        ]

        # Regex alone extracts latest name & customer number in <1ms
        t0 = time.perf_counter()
        rx = extract_identity_regex(messages)
        self.assertLess((time.perf_counter() - t0) * 1000, 50.0)
        self.assertEqual(rx["nama"], "Oscar")
        self.assertEqual(rx["nomor_pelanggan"], "232256")

        # Mocked Ollama refines summary & confirms identity
        def ollama_handler(req):
            return httpx.Response(
                200,
                json={
                    "message": {
                        "content": json.dumps(
                            {
                                "nama": "Oscar",
                                "nomor_pelanggan": "232256",
                                "email": "",
                                "ringkasan": "Tagihan 236.000 sudah dibayar namun status belum diperbarui.",
                            }
                        )
                    }
                },
            )

        extractor = CallerIdentityExtractor(enabled=True, timeout=2.0)
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(ollama_handler)
        ) as ollama_client:
            extracted = await extractor.extract(messages, client=ollama_client)

        self.assertEqual(extracted["nama"], "Oscar")
        self.assertEqual(extracted["nomor_pelanggan"], "232256")
        self.assertIn("236.000", extracted["ringkasan"])

        # Static DataPolis dummy row gets overridden before ACD next-agent POST
        static_policy = {
            "NomorTelepon": "1017",
            "NomorPolis": "POL-2026-0001",
            "NamaNasabah": "Budi Santoso",
            "JenisAsuransi": "Asuransi Jiwa",
        }
        effective_policy = merge_policy_with_identity(static_policy, extracted)

        captured_acd = []

        def acd_handler(req):
            captured_acd.append(json.loads(req.content.decode()))
            return httpx.Response(
                200, json={"available": True, "agentId": "4032", "extension": "4032"}
            )

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(acd_handler)
        ) as acd_client:
            await request_next_agent(
                room_name="ava-call_1017_test",
                caller_identity="sip_1017",
                caller_phone="1017",
                policy=effective_policy,
                client=acd_client,
            )

        self.assertEqual(len(captured_acd), 1)
        self.assertEqual(captured_acd[0]["callVariable2"], "232256")
        self.assertEqual(captured_acd[0]["callVariable3"], "Oscar")

    async def test_ollama_timeout_falls_back_to_regex_fast(self):
        messages = [
            {"speaker": "nasabah", "text": "Nama saya Oscar, nomor pelanggannya 232256."}
        ]

        class SlowClient:
            async def post(self, *args, **kwargs):
                await asyncio.sleep(5.0)

        extractor = CallerIdentityExtractor(enabled=True, timeout=0.25)
        t0 = time.perf_counter()
        res = await extractor.extract(messages, client=SlowClient())
        elapsed = time.perf_counter() - t0

        self.assertLess(elapsed, 1.0)
        self.assertEqual(res["nama"], "Oscar")
        self.assertEqual(res["nomor_pelanggan"], "232256")

    async def test_policy_lookup_skip_extensions(self):
        with mock.patch.object(
            policy_lookup,
            "_lookup_sync",
            return_value={"NomorPolis": "POL-EXT-1", "NamaNasabah": "External User"},
        ) as mock_db:
            skipped = await policy_lookup.lookup_policy_by_phone(
                "1017", skip_extensions={"1017"}
            )
            self.assertIsNone(skipped)
            mock_db.assert_not_called()

            found = await policy_lookup.lookup_policy_by_phone(
                "08123456789", skip_extensions={"1017"}
            )
            self.assertIsNotNone(found)
            self.assertEqual(found["NomorPolis"], "POL-EXT-1")
            mock_db.assert_called_once_with("08123456789")


if __name__ == "__main__":
    unittest.main()
