"""SIP transfer handler untuk LiveKit."""

import asyncio
import time
from typing import Optional

from livekit.agents import JobContext
from livekit import rtc

from config.settings import (
    SIP_CUCM_IP,
    SIP_DEFAULT_EXTENSION,
    SIP_DIALTONE,
    SIP_TRANSFER_RING_TIMEOUT,
    SIP_TRUNK_ID,
)
from observability.logging import get_logger

logger = get_logger(__name__)


class SIPTransferHandler:
    def __init__(
        self,
        ctx: JobContext,
        participant: rtc.RemoteParticipant,
        trunk_id: str = SIP_TRUNK_ID,
        cucm_ip: str = SIP_CUCM_IP,
        extension: str = SIP_DEFAULT_EXTENSION,
        dialtone: bool = SIP_DIALTONE,
    ):
        self.ctx = ctx
        self.participant = participant
        self.trunk_id = trunk_id
        self.cucm_ip = cucm_ip
        self.extension = extension
        self.dialtone = dialtone
        self._transfer_task: Optional[asyncio.Task] = None

    def set_agent_extension(self, extension: str) -> "SIPTransferHandler":
        self.extension = extension
        return self

    def _build_call_to(self) -> str:
        return self.extension

    def _build_participant_identity(self) -> str:
        return f"agent_{self.extension}"

    def _build_participant_name(self) -> str:
        return f"Agent {self.extension}"

    async def transfer_to_agent(self) -> dict:
        call_to = self._build_call_to()
        participant_identity = self._build_participant_identity()
        participant_name = self._build_participant_name()

        logger.info(
            "Initiating outbound call to agent | call_to=%s | trunk_id=%s | identity=%s",
            call_to, self.trunk_id, participant_identity,
        )

        try:
            result = await self.ctx.add_sip_participant(
                call_to=call_to,
                trunk_id=self.trunk_id,
                participant_identity=participant_identity,
                participant_name=participant_name,
            )
            logger.info(
                "Agent joined successfully | identity=%s | info=%s",
                participant_identity, result,
            )
            return {
                "success": True,
                "message": f"Agent {self.extension} joined the room",
                "participant_identity": participant_identity,
                "sip_participant_info": result,
            }
        except Exception as e:
            detail = getattr(e, "message", None) or str(e)
            metadata = getattr(e, "metadata", None)
            logger.error(
                "Failed to transfer to agent | extension=%s | error_type=%s | error=%s | metadata=%s | call_to=%s | trunk_id=%s",
                self.extension, type(e).__name__, detail, metadata,
                call_to, self.trunk_id, exc_info=True,
            )
            return {
                "success": False,
                "message": f"Transfer failed: {detail}",
                "participant_identity": participant_identity,
                "sip_participant_info": None,
            }

    async def _remove_participant_only(self, identity: str) -> None:
        room = self.ctx.room
        ctx_api = getattr(self.ctx, "api", None)
        if ctx_api is None:
            return
        for method_name in ("RemoveParticipant", "remove_participant"):
            fn = getattr(ctx_api, method_name, None)
            if fn is not None:
                try:
                    await fn(room=room.name, identity=identity)
                    logger.info(
                        "Removed unanswered agent participant | identity=%s",
                        identity,
                    )
                    return
                except Exception as exc:
                    logger.warning(
                        "%s failed | identity=%s | error=%s",
                        method_name, identity, exc,
                    )

    async def transfer_to_agent_with_monitoring(
        self,
        ring_timeout: float = SIP_TRANSFER_RING_TIMEOUT,
    ) -> dict:
        result = await self.transfer_to_agent()
        if not result["success"]:
            return result

        target_id = result["participant_identity"]
        deadline = time.monotonic() + max(2.0, ring_timeout)
        appear_deadline = time.monotonic() + 2.5
        seen_in_room = False
        first_seen_at = 0.0

        try:
            while time.monotonic() < deadline:
                agent_participant = None
                for p in self.ctx.room.remote_participants.values():
                    if p.identity == target_id:
                        agent_participant = p
                        break

                if agent_participant is None:
                    if seen_in_room:
                        logger.warning(
                            "Agent disconnected before answering | identity=%s",
                            target_id,
                        )
                        result["success"] = False
                        result["confirmed"] = False
                        result["message"] = "Agent disconnected before answering"
                        return result
                    if time.monotonic() >= appear_deadline:
                        logger.warning(
                            "Agent participant not found in room after transfer | identity=%s",
                            target_id,
                        )
                        result["success"] = False
                        result["confirmed"] = False
                        result["message"] = "Agent participant did not join room"
                        return result
                    await asyncio.sleep(0.25)
                    continue

                if not seen_in_room:
                    seen_in_room = True
                    first_seen_at = time.monotonic()

                attrs = getattr(agent_participant, "attributes", None) or {}
                call_status = str(attrs.get("sip.callStatus") or "").strip().lower()

                if call_status == "active":
                    logger.info(
                        "Agent answered and active in room | identity=%s | callStatus=%s",
                        agent_participant.identity, call_status,
                    )
                    result["confirmed"] = True
                    result["call_status"] = call_status
                    return result

                if call_status in ("hangup", "disconnected", "failed"):
                    logger.warning(
                        "Agent call ended before active | identity=%s | callStatus=%s",
                        agent_participant.identity, call_status,
                    )
                    result["success"] = False
                    result["confirmed"] = False
                    result["call_status"] = call_status
                    result["message"] = f"Agent SIP status: {call_status}"
                    return result

                if not call_status and (time.monotonic() - first_seen_at) >= 1.5:
                    logger.info(
                        "Agent participant confirmed in room (no sip.callStatus attr) | identity=%s",
                        agent_participant.identity,
                    )
                    result["confirmed"] = True
                    return result

                await asyncio.sleep(0.25)

            logger.warning(
                "Agent ring timeout reached (%.1fs) without answer | identity=%s",
                ring_timeout, target_id,
            )
            await self._remove_participant_only(target_id)
            result["success"] = False
            result["confirmed"] = False
            result["message"] = f"Agent did not answer within {ring_timeout:.0f}s"
            return result
        except Exception as e:
            logger.warning("Error monitoring agent transfer: %s", e)
            result["success"] = False
            result["confirmed"] = False
            result["message"] = f"Transfer monitor error: {e}"
            return result

    async def transfer_via_refer(self, transfer_to: str) -> dict:
        logger.warning(
            "Using SIP REFER transfer (Jalur A) - audio will leave LiveKit | transfer_to=%s",
            transfer_to,
        )
        try:
            result = await self.ctx.transfer_sip_participant(
                participant=self.participant,
                transfer_to=transfer_to,
                play_dialtone=self.dialtone,
            )
            logger.info(
                "SIP REFER transfer initiated | participant=%s | transfer_to=%s | result=%s",
                self.participant.identity, transfer_to, result,
            )
            return {
                "success": True,
                "message": f"Transfer initiated to {transfer_to}",
                "method": "refer",
                "result": result,
            }
        except Exception as e:
            logger.error(
                "SIP REFER transfer failed | transfer_to=%s | error=%s",
                transfer_to, str(e), exc_info=True,
            )
            return {
                "success": False,
                "message": f"Transfer failed: {str(e)}",
                "method": "refer",
                "result": None,
            }

    async def hangup_agent(self, agent_identity: str) -> bool:
        logger.info("Hanging up agent | agent_identity=%s", agent_identity)
        room = self.ctx.room

        try:
            await self.ctx.delete_room()
            logger.info(
                "Agent hangup via ctx.delete_room | identity=%s | room=%s",
                agent_identity, room.name,
            )
            return True
        except Exception as e:
            logger.warning("ctx.delete_room failed | error=%s", str(e))

        try:
            ctx_api = self.ctx.api
            if hasattr(ctx_api, "RemoveParticipant"):
                await ctx_api.RemoveParticipant(room=room.name, identity=agent_identity)
                logger.info("Agent removed via ctx.api.RemoveParticipant | identity=%s", agent_identity)
                return True
        except Exception as e:
            logger.warning("ctx.api.RemoveParticipant failed | error=%s", str(e))

        try:
            ctx_api = self.ctx.api
            if hasattr(ctx_api, "remove_participant"):
                await ctx_api.remove_participant(room=room.name, identity=agent_identity)
                logger.info("Agent removed via ctx.api.remove_participant | identity=%s", agent_identity)
                return True
        except Exception as e:
            logger.warning("ctx.api.remove_participant failed | error=%s", str(e))

        logger.error(
            "All hangup methods failed | agent_identity=%s | room=%s",
            agent_identity, room.name,
        )
        return False

    async def hangup_customer(self, customer_identity: str) -> bool:
        logger.info("Hanging up customer | customer_identity=%s", customer_identity)
        room = self.ctx.room

        try:
            ctx_api = self.ctx.api
            if hasattr(ctx_api, "RemoveParticipant"):
                await ctx_api.RemoveParticipant(room=room.name, identity=customer_identity)
                logger.info("Customer removed via ctx.api.RemoveParticipant | identity=%s", customer_identity)
                return True
        except Exception as e:
            logger.warning("ctx.api.RemoveParticipant failed | error=%s", str(e))

        try:
            ctx_api = self.ctx.api
            if hasattr(ctx_api, "remove_participant"):
                await ctx_api.remove_participant(room=room.name, identity=customer_identity)
                logger.info("Customer removed via ctx.api.remove_participant | identity=%s", customer_identity)
                return True
        except Exception as e:
            logger.warning("ctx.api.remove_participant failed | error=%s", str(e))

        try:
            await self.ctx.delete_room()
            logger.info(
                "Customer hangup via ctx.delete_room | identity=%s | room=%s",
                customer_identity, room.name,
            )
            return True
        except Exception as e:
            logger.warning("ctx.delete_room failed | error=%s", str(e))

        logger.error(
            "All customer hangup methods failed | customer_identity=%s | room=%s",
            customer_identity, room.name,
        )
        return False