"""
Simulasi paralel AIAgent dengan TTS engine CHATTERBOX.

Sama seperti simulate_agent_piper.py, tapi pakai tts_engine="chatterbox".
Mengukur: LLM (qwen2.5:3b) + Chatterbox streaming + timing.
TIDAK mengukur: STT, playback ke SIP.
"""
import asyncio
import time

from realtime.TTS.ai_agent import AIAgent

PERTANYAAN = [
    "Halo, saya ingin tanya tagihan bulan ini.",
    "Bagaimana cara bayar lewat minimarket?",
    "Berapa jatuh tempo saya?",
    "Kalau pakai virtual account bagaimana?",
    "Saya ingin bicara dengan petugas.",
]


async def jalankan_satu(index: int, pertanyaan: str) -> dict:
    """Jalankan satu 'panggilan' virtual dengan Chatterbox."""
    try:
        agent = AIAgent(tts_engine="chatterbox")
    except TypeError as e:
        return {
            "index": index,
            "question": pertanyaan,
            "answer": "",
            "first_chunk_at": None,
            "total_s": 0,
            "pcm_bytes": 0,
            "chunks": 0,
            "error": f"AIAgent tidak punya tts_engine: {e}",
        }

    t0 = time.perf_counter()
    first_chunk_at = None
    total_bytes = 0
    answer_text = ""
    chunk_count = 0
    error = None

    try:
        async for ans, pcm in agent.ask_and_stream(pertanyaan):
            if first_chunk_at is None:
                first_chunk_at = time.perf_counter() - t0
            answer_text = ans
            total_bytes += len(pcm)
            chunk_count += 1
    except Exception as e:
        error = repr(e)
    finally:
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


async def main():
    n = len(PERTANYAAN)
    print(f"Menjalankan {n} panggilan paralel (TTS=CHATTERBOX)...\n")

    t0 = time.perf_counter()
    hasil = await asyncio.gather(
        *[jalankan_satu(i + 1, q) for i, q in enumerate(PERTANYAAN)]
    )
    total = time.perf_counter() - t0

    print("=" * 78)
    for h in hasil:
        print(f"[Call {h['index']}] {h['question']}")
        if h["error"]:
            print(f"           ERROR: {h['error']}")
        else:
            ans = h["answer"][:100].replace("\n", " ")
            print(f"           answer : {ans}...")
            fc = h["first_chunk_at"] or 0
            print(
                f"           timing : first_chunk={fc:.2f}s | "
                f"total={h['total_s']:.2f}s | "
                f"chunks={h['chunks']} | "
                f"pcm={h['pcm_bytes']} bytes"
            )
        print()

    valid = [h for h in hasil if not h["error"] and h["first_chunk_at"]]
    if valid:
        fc = [h["first_chunk_at"] for h in valid]
        tt = [h["total_s"] for h in valid]
        print("-" * 78)
        print(
            f"First-chunk latency : "
            f"min={min(fc):.2f}s | max={max(fc):.2f}s | avg={sum(fc)/len(fc):.2f}s"
        )
        print(
            f"Total per panggilan : "
            f"min={min(tt):.2f}s | max={max(tt):.2f}s | avg={sum(tt)/len(tt):.2f}s"
        )
        print(f"Total wall time     : {total:.2f}s ({n} panggilan paralel)")
    else:
        print("Tidak ada panggilan yang sukses.")


if __name__ == "__main__":
    asyncio.run(main())
