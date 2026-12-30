#!/usr/bin/env python3
"""
Debug script untuk mengetahui API LiveKit yang tersedia.
Jalankan di SERVER tempat agent berjalan.

Cara jalankan:
    python debug_api.py
"""

import asyncio
import inspect


def inspect_available_apis():
    print("=" * 70)
    print("LIVEKIT API INSPECTION")
    print("=" * 70)

    # 1. JobContext
    try:
        from livekit.agents import JobContext
        print("\n[1] JobContext methods:")
        methods = [m for m in dir(JobContext) if not m.startswith("_")]
        for m in methods:
            print(f"  - {m}")

        # Cek JobContext.api
        print("\n[2] JobContext.api (if exists):")
        try:
            # JobContext adalah class, kita coba instance mock
            # Kita cek melalui atribut class
            if hasattr(JobContext, "api"):
                print("  - JobContext has 'api' attribute")
                # Cek tipe
                api_obj = getattr(JobContext, "api", None)
                if api_obj is not None:
                    print(f"  - api type: {type(api_obj)}")
                    api_methods = [m for m in dir(api_obj) if not m.startswith("_")]
                    print("  - api methods:")
                    for am in api_methods:
                        print(f"      - {am}")
            else:
                print("  - JobContext does NOT have 'api' attribute")
        except Exception as e:
            print(f"  - Error checking JobContext.api: {e}")

        # Cek method add_sip_participant / transfer_sip_participant
        print("\n[3] SIP-related methods:")
        sip_methods = [m for m in methods if "sip" in m.lower() or "transfer" in m.lower() or "add" in m.lower()]
        for m in sip_methods:
            sig = inspect.signature(getattr(JobContext, m)) if hasattr(JobContext, m) else "(no signature)"
            print(f"  - {m}{sig}")

    except ImportError as e:
        print(f"ERROR: Cannot import livekit.agents.JobContext: {e}")

    # 2. Room (rtc.Room)
    try:
        from livekit import rtc
        print("\n[4] rtc.Room methods:")
        room_methods = [m for m in dir(rtc.Room) if not m.startswith("_")]
        for m in room_methods:
            print(f"  - {m}")

        # Cek Room.api
        print("\n[5] rtc.Room.api (if exists):")
        try:
            room = rtc.Room()
            if hasattr(room, "api"):
                print("  - Room has 'api' attribute")
                api_obj = room.api
                api_methods = [m for m in dir(api_obj) if not m.startswith("_")]
                print("  - Room.api methods:")
                for am in api_methods:
                    print(f"      - {am}")
            else:
                print("  - Room does NOT have 'api' attribute")
        except Exception as e:
            print(f"  - Error checking Room.api: {e}")

    except ImportError as e:
        print(f"ERROR: Cannot import livekit.rtc: {e}")

    # 3. livekit.api (RoomServiceClient, SipService)
    try:
        from livekit import api
        print("\n[6] livekit.api available:")

        # Cek RoomServiceClient
        if hasattr(api, "RoomServiceClient"):
            print("  - RoomServiceClient exists")
            rsc_methods = [m for m in dir(api.RoomServiceClient) if not m.startswith("_")]
            print("  - RoomServiceClient methods:")
            for m in rsc_methods:
                if "remove" in m.lower() or "delete" in m.lower() or "room" in m.lower():
                    print(f"      - {m}")

        # Cek SipService
        if hasattr(api, "SipService"):
            print("  - SipService exists")
            sip_methods = [m for m in dir(api.SipService) if not m.startswith("_")]
            print("  - SipService methods:")
            for m in sip_methods:
                if "remove" in m.lower() or "delete" in m.lower() or "participant" in m.lower():
                    print(f"      - {m}")

        # Cek apa yang ada di livekit.api (top-level)
        print("\n[7] livekit.api top-level members:")
        top_api = [m for m in dir(api) if not m.startswith("_")]
        for m in top_api:
            print(f"  - {m}")

    except ImportError as e:
        print(f"ERROR: Cannot import livekit.api: {e}")

    # 4. livekit.agents (untuk AgentSession dll)
    try:
        from livekit import agents
        print("\n[8] livekit.agents modules:")
        print(f"  - {dir(agents)}")
    except ImportError as e:
        print(f"ERROR: Cannot import livekit.agents: {e}")

    print("\n" + "=" * 70)
    print("SELESAI. Kirimkan output ini ke saya.")
    print("=" * 70)


if __name__ == "__main__":
    inspect_available_apis()
