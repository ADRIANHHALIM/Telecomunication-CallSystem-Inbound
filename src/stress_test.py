"""
Stress test AIAgent - Piper atau Chatterbox.

Usage:
    python stress_test.py piper 5
    python stress_test.py chatterbox 10
    python stress_test.py piper 20

Atau tanpa argumen:
    python stress_test.py  (default: piper, 5)
"""
import asyncio
import sys
import time

from realtime.TTS.ai_agent import AIAgent


# 30 pertanyaan variatif untuk stress test
PERTANYAAN_POOL = [
    "Halo, saya ingin tanya tagihan bulan ini.",
    "Bagaimana cara bayar lewat minimarket?",
    "Berapa jatuh tempo saya?",
    "Kalau pakai virtual account bagaimana?",
    "Saya ingin bicara dengan petugas.",
    "Apakah bisa bayar lewat mobile banking?",
    "Bagaimana cara cek status pembayaran saya?",
    "Kalau telat bayar ada denda?",
    "Saya mau ubah paket internet.",
    "Kenapa internet saya lambat?",
    "Bagaimana cara reset password wifi?",
    "Apakah ada promo bulan ini?",
    "Saya mau pasang baru, berapa biayanya?",
    "Bagaimana cara lapor gangguan?",
    "Apakah bisa bayar setengah dulu?",
    "Kapan layanan saya aktif kembali?",
    "Saya mau pindah alamat, bagaimana caranya?",
    "Apakah bisa tambah channel TV?",
    "Bagaimana cara melihat tagihan terakhir?",
    "Saya ingin upgrade ke paket lebih besar.",
    "Apakah bisa bayar lewat QRIS?",
    "Berapa lama proses verifikasi pembayaran?",
    "Bagaimana cara komplain layanan?",
    "Apakah ada biaya administrasi?",
    "Saya ingin berhenti berlangganan.",
    "Bagaimana cara cek kuota internet saya?",
    "Kenapa TV saya tidak ada sinyal?",
    "Apakah bisa request teknisi ke rumah?",
    "Berapa lama garansi perangkat?",
    "Bagaimana cara mendapatkan invoice?",
]


async def jalankan_satu(index: int, pertanyaan: str, tts_engine: str) -> dict:
    """Jalankan satu panggilan virtual."""
    try:
        agent = AIAgent(tts_engine=tts_engine)
    except TypeError:
        agent = AIAgent()

    t0 = time.perf_counter()
    first_chunk_at = None
    total_bytes = 0
    answer_text = ""
    chunk_count = 0
    error = None

    try:
        if hasattr(agent, "ask_and_stream"):
            async for ans, pcm in agent.ask_and_stream(pertanyaan):
                if first_chunk_at is None:
                    first_chunk_at = time.perf_counter() - t0
                answer_text = ans
                total_bytes += len(pcm)
                chunk_count += 1
        else:
            result = await agent.ask_and_speak(pertanyaan)
            if result:
                answer_text, wav = result
                total_bytes = len(wav)
                chunk_count = 1
                first_chunk_at = time.perf_counter() - t0
    except Exception as e:
        error = repr(e)
    finally:
        if hasattr(agent, "close"):
            try:
                await agent.close()
            except Exception:
                pass

    t_total = time.perf_counter() - t0
    return {
        "index": index,
        "question": pertanyaan,
        "answer": answer_text,
        "first_chunk_at": first_chunk_at,
        "total_s": t_total,
        "pcm_bytes": total_bytes,
        "chunks": chunk_count,
        "error": error,
    }


def percentile(values, p):
    """Hitung persentil p (0-100)."""
    if not values:
        return 0
    s = sorted(values)
    idx = int(round((p / 100) * (len(s) - 1)))
    return s[idx]


async def run_test(tts_engine: str, n: int):
    questions = [PERTANYAAN_POOL[i % len(PERTANYAAN_POOL)] for i in range(n)]
    print(f"\n{'=' * 78}")
    print(f"STRESS TEST | tts_engine={tts_engine} | n={n}")
    print('=' * 78)

    t0 = time.perf_counter()
    results = await asyncio.gather(
        *[jalankan_satu(i + 1, q, tts_engine) for i, q in enumerate(questions)],
        return_exceptions=True
    )
    wall = time.perf_counter() - t0

    # Filter error
    ok = [r for r in results if isinstance(r, dict) and not r.get("error") and r.get("first_chunk_at")]
    err = [r for r in results if isinstance(r, dict) and r.get("error")]

    if not ok:
        print(f"❌ Tidak ada yang sukses. Errors: {len(err)}")
        for e in err[:3]:
            print(f"   {e.get('error')}")
        return

    first_chunks = [r["first_chunk_at"] for r in ok]
    totals = [r["total_s"] for r in ok]

    print(f"\n✅ Sukses: {len(ok)}/{n} | Errors: {len(err)}/{n}")
    print(f"\nFirst-chunk latency:")
    print(f"  min  = {min(first_chunks):.2f}s")
    print(f"  p50  = {percentile(first_chunks, 50):.2f}s")
    print(f"  p95  = {percentile(first_chunks, 95):.2f}s")
    print(f"  max  = {max(first_chunks):.2f}s")
    print(f"  avg  = {sum(first_chunks)/len(first_chunks):.2f}s")
    print(f"\nTotal per panggilan:")
    print(f"  min  = {min(totals):.2f}s")
    print(f"  max  = {max(totals):.2f}s")
    print(f"  avg  = {sum(totals)/len(totals):.2f}s")
    print(f"\n⏱️  Wall time (semua paralel): {wall:.2f}s")
    print(f"📊 Efektif per panggilan: {wall/n:.2f}s")


async def main():
    tts_engine = sys.argv[1] if len(sys.argv) > 1 else "piper"
    n = int(sys.argv[2]) if len(sys.argv) > 2 else 5

    if tts_engine not in ("piper", "chatterbox"):
        print("Usage: python stress_test.py <piper|chatterbox> <jumlah>")
        sys.exit(1)

    await run_test(tts_engine, n)


if __name__ == "__main__":
    asyncio.run(main())
