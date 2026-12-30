from livekit.agents import (
    JobContext,
    JobExecutorType,
    WorkerOptions,
    cli,
    AutoSubscribe,
)

from application.call_orchestrator import CallOrchestrator
from config.settings import (
    WORKER_INITIALIZE_TIMEOUT,
    WORKER_NUM_IDLE_PROCESSES,
)
from realtime.STT.transcriber import prewarm_whisper


async def entrypoint(ctx: JobContext):
    await ctx.connect(auto_subscribe=AutoSubscribe.AUDIO_ONLY)

    orchestrator = CallOrchestrator()
    await orchestrator.handle_call(ctx)


if __name__ == "__main__":
    cli.run_app(
        WorkerOptions(
            entrypoint_fnc=entrypoint,
            prewarm_fnc=prewarm_whisper,
            job_executor_type=JobExecutorType.THREAD,
            initialize_process_timeout=WORKER_INITIALIZE_TIMEOUT,
            num_idle_processes=WORKER_NUM_IDLE_PROCESSES,
        )
    )