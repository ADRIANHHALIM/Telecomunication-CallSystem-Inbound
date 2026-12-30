"""
Script pengecekan API LiveKit untuk transfer agent.
Jalankan di SERVER tempat aplikasi livekit-telphony berjalan.

Cara pakai:
    python check_livekit_api.py
"""

import inspect
import sys


def section(title: str):
    print("\n" + "=" * 70)
    print(title)
    print("=" * 70)


def check_versions():
    section("1. VERSI PACKAGE")
    print(f"Python: {sys.version}")
    try:
        import livekit
        print(f"livekit: {getattr(livekit, '__version__', 'unknown')}")
    except Exception as e:
        print(f"livekit: GAGAL import -> {e}")
    try:
        from livekit import agents
        print(f"livekit-agents: {getattr(agents, '__version__', 'unknown')}")
    except Exception as e:
        print(f"livekit-agents: GAGAL import -> {e}")


def check_rtc_participant_methods():
    section("2. METHOD RTC PARTICIPANT (RemoteParticipant)")
    try:
        from livekit import rtc
        methods = [m for m in dir(rtc.RemoteParticipant) if not m.startswith("_")]
        print("Total method/attr:", len(methods))
        print("\n".join(methods))
    except Exception as e:
        print(f"GAGAL -> {e}")


def check_sip_participant():
    section("3. SIP PARTICIPANT (jika tersedia)")
    try:
        from livekit import rtc
        sip_candidates = [
            name for name in dir(rtc)
            if "sip" in name.lower() or "transfer" in name.lower()
        ]
        print("Kandidat class/fungsi SIP di rtc:")
        if sip_candidates:
            print("\n".join(sip_candidates))
        else:
            print("(tidak ada yang mengandung 'sip'/'transfer' di livekit.rtc)")
    except Exception as e:
        print(f"GAGAL -> {e}")


def check_transfer_signature():
    section("4. SIGNATURE METHOD TRANSFER (jika ada)")
    try:
        from livekit import rtc
        for cls_name in ["RemoteParticipant", "Participant", "SIPParticipant"]:
            cls = getattr(rtc, cls_name, None)
            if cls is None:
                continue
            for method_name in dir(cls):
                if any(k in method_name.lower() for k in ["transfer", "outbound", "refer"]):
                    method = getattr(cls, method_name, None)
                    if callable(method):
                        try:
                            sig = inspect.signature(method)
                            print(f"\n{cls_name}.{method_name}{sig}")
                            doc = inspect.getdoc(method)
                            if doc:
                                print(f"  Doc: {doc[:300]}")
                        except (TypeError, ValueError):
                            print(f"\n{cls_name}.{method_name} (signature tidak tersedia)")
    except Exception as e:
        print(f"GAGAL -> {e}")


def check_room_api():
    section("5. API ROOM / JOB CONTEXT")
    try:
        from livekit.agents import JobContext
        methods = [m for m in dir(JobContext) if not m.startswith("_")]
        print("JobContext methods:")
        print("\n".join(methods))
    except Exception as e:
        print(f"GAGAL -> {e}")


def check_api_class():
    section("6. LIVEKIT API (untuk outbound call / token)")
    try:
        from livekit import api
        methods = [m for m in dir(api) if not m.startswith("_")]
        print("livekit.api members:")
        print("\n".join(methods))

        # Cek khusus LiveKitAPI / SipAPI
        for cls_name in dir(api):
            if "sip" in cls_name.lower() or "api" in cls_name.lower():
                cls = getattr(api, cls_name, None)
                if cls is not None and inspect.isclass(cls):
                    methods = [m for m in dir(cls) if not m.startswith("_")]
                    print(f"\n{cls_name} methods:")
                    print("\n".join(methods))
    except Exception as e:
        print(f"GAGAL -> {e}")


def main():
    check_versions()
    check_rtc_participant_methods()
    check_sip_participant()
    check_transfer_signature()
    check_room_api()
    check_api_class()

    section("SELESAI")
    print("Kirimkan output lengkap ini ke saya untuk analisis.")


if __name__ == "__main__":
    main()
