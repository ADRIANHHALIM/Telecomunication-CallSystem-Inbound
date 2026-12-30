"""
Cek daftar SIP trunk (inbound & outbound) di server LiveKit.
Jalankan di SERVER tempat aplikasi livekit-telphony berjalan.

Cara pakai:
    python check_sip_trunks.py

Script ini menggunakan LiveKitAPI yang sudah tersedia lewat JobContext
atau bisa juga via environment variable LIVEKIT_URL, LIVEKIT_API_KEY,
LIVEKIT_API_SECRET.
"""

import asyncio
import os

from livekit import api


async def list_trunks():
    print("=" * 70)
    print("ENVIRONMENT VARIABLES YANG TERBACA")
    print("=" * 70)
    url = os.getenv("LIVEKIT_URL", "")
    key = os.getenv("LIVEKIT_API_KEY", "")
    secret = os.getenv("LIVEKIT_API_SECRET", "")
    print(f"LIVEKIT_URL       : {url or '(kosong)'}")
    print(f"LIVEKIT_API_KEY   : {key[:8] + '...' if key else '(kosong)'}")
    print(f"LIVEKIT_API_SECRET: {secret[:8] + '...' if secret else '(kosong)'}")

    if not url or not key or not secret:
        print("\nPERINGATAN: Environment variable belum lengkap.")
        print("Kalau script ini dijalankan dari dalam agent, pakai ctx.api.sip.")
        print("Kalau standalone, set LIVEKIT_URL, LIVEKIT_API_KEY, LIVEKIT_API_SECRET.")
        return

    lkapi = api.LiveKitAPI(url, api_key=key, api_secret=secret)

    print("\n" + "=" * 70)
    print("DAFTAR SEMUA SIP TRUNK")
    print("=" * 70)

    try:
        # List semua trunk (inbound + outbound + campuran)
        resp = await lkapi.sip.list_trunk(api.ListSIPTrunkRequest())
        items = getattr(resp, "items", []) or []
        if not items:
            print("(tidak ada trunk)")
        else:
            for i, t in enumerate(items, 1):
                print(f"\n[{i}] SIP Trunk")
                print(f"    sip_trunk_id   : {getattr(t, 'sip_trunk_id', '')}")
                print(f"    name           : {getattr(t, 'name', '')}")
                print(f"    kind           : {getattr(t, 'kind', '')}")
                print(f"    inbound_addr   : {getattr(t, 'inbound_addresses', '')}")
                print(f"    outbound_number: {getattr(t, 'outbound_number', '')}")
    except Exception as e:
        print(f"GAGAL list_trunk: {type(e).__name__}: {e}")

    print("\n" + "=" * 70)
    print("DAFTAR INBOUND TRUNK")
    print("=" * 70)
    try:
        resp = await lkapi.sip.list_inbound_trunk(api.ListSIPInboundTrunkRequest())
        items = getattr(resp, "items", []) or []
        if not items:
            print("(tidak ada inbound trunk)")
        else:
            for i, t in enumerate(items, 1):
                print(f"\n[{i}] Inbound Trunk")
                print(f"    sip_trunk_id   : {getattr(t, 'sip_trunk_id', '')}")
                print(f"    name           : {getattr(t, 'name', '')}")
                print(f"    numbers        : {getattr(t, 'numbers', '')}")
                print(f"    allowed_address: {getattr(t, 'allowed_addresses', '')}")
    except Exception as e:
        print(f"GAGAL list_inbound_trunk: {type(e).__name__}: {e}")

    print("\n" + "=" * 70)
    print("DAFTAR OUTBOUND TRUNK")
    print("=" * 70)
    try:
        resp = await lkapi.sip.list_outbound_trunk(api.ListSIPOutboundTrunkRequest())
        items = getattr(resp, "items", []) or []
        if not items:
            print("(tidak ada outbound trunk)")
            print("\nPERINGATAN: Untuk outbound call ke CIPC, kamu PERLU outbound trunk.")
            print("Buat via LiveKit dashboard (SIP > Trunks) atau API CreateSIPOutboundTrunkRequest.")
        else:
            for i, t in enumerate(items, 1):
                print(f"\n[{i}] Outbound Trunk")
                print(f"    sip_trunk_id   : {getattr(t, 'sip_trunk_id', '')}")
                print(f"    name           : {getattr(t, 'name', '')}")
                print(f"    address        : {getattr(t, 'address', '')}")
                print(f"    numbers        : {getattr(t, 'numbers', '')}")
    except Exception as e:
        print(f"GAGAL list_outbound_trunk: {type(e).__name__}: {e}")

    print("\n" + "=" * 70)
    print("SELESAI")
    print("=" * 70)

    await lkapi.aclose()


async def main():
    await list_trunks()


if __name__ == "__main__":
    asyncio.run(main())
