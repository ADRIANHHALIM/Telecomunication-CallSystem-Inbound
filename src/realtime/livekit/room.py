from livekit.agents import JobContext
from livekit import rtc


async def wait_for_sip_participant(ctx: JobContext) -> rtc.RemoteParticipant:
    participant = await ctx.wait_for_participant()
    return participant
