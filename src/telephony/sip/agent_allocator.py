import asyncio

import httpx

from config.settings import (
    ACD_AGENT_STATE_URL,
    ACD_BEARER_TOKEN,
    ACD_NEXT_AGENT_URL,
    ACD_PRIORITY_DEFAULT,
    ACD_TEAM_NAME,
    ACD_TIMEOUT,
)
from observability.logging import get_logger

logger = get_logger(__name__)

CALL_VARIABLE_MAP = {
    "callVariable1": "NomorTelepon",
    "callVariable2": "NomorPolis",
    "callVariable3": "NamaNasabah",
    "callVariable4": "JenisAsuransi",
    "callVariable5": "Premi",
    "callVariable6": "Email",
    "callVariable7": "Alamat",
    "callVariable8": "NomorKTP",
    "callVariable9": "TanggalMulaiPolis",
    "callVariable10": "ID",
}

_TRANSIENT_ERRORS = (
    httpx.ReadError,
    httpx.RemoteProtocolError,
    httpx.ConnectError,
    httpx.ReadTimeout,
    httpx.WriteError,
    httpx.ConnectTimeout,
)


def _build_call_variables(policy: dict | None) -> dict[str, str]:
    policy = policy or {}
    return {
        var: "" if policy.get(field) is None else str(policy.get(field))
        for var, field in CALL_VARIABLE_MAP.items()
    }


def _build_payload(
    room_name: str,
    caller_identity: str,
    caller_phone: str | None,
    policy: dict | None,
    team_name: str | None,
    priority: int,
) -> dict:
    call_vars = _build_call_variables(policy)
    return {
        "roomName": room_name,
        "roomSid": room_name,
        "callerIdentity": caller_identity,
        "callId": room_name,
        "teamName": team_name or ACD_TEAM_NAME,
        "priority": priority,
        "callVariable1": call_vars["callVariable1"] or caller_phone or caller_identity,
        "callVariable2": call_vars["callVariable2"],
        "callVariable3": call_vars["callVariable3"],
        "callVariable4": call_vars["callVariable4"],
        "callVariable5": call_vars["callVariable5"],
        "callVariable6": call_vars["callVariable6"],
        "callVariable7": call_vars["callVariable7"],
        "callVariable8": call_vars["callVariable8"],
        "callVariable9": call_vars["callVariable9"],
        "callVariable10": call_vars["callVariable10"],
    }


def _parse_409_session_exists(body: dict | None) -> dict | None:
    if not isinstance(body, dict):
        return None
    if body.get("error") != "session_already_exists":
        return None

    agent_id = body.get("agentId")
    if not agent_id:
        return None

    return {
        "available": True,
        "agentId": str(agent_id),
        "extension": str(agent_id),
        "sessionId": body.get("sessionId"),
        "teamName": None,
        "reason": "session_already_exists",
        "note": body.get("note"),
    }


async def request_next_agent(
    *,
    room_name: str,
    caller_identity: str,
    caller_phone: str | None = None,
    policy: dict | None = None,
    team_name: str | None = None,
    timeout: float | None = None,
    priority: int | None = None,
    client: httpx.AsyncClient | None = None,
) -> dict | None:
    effective_priority = (
        priority if priority is not None else ACD_PRIORITY_DEFAULT
    )
    payload = _build_payload(
        room_name=room_name,
        caller_identity=caller_identity,
        caller_phone=caller_phone,
        policy=policy,
        team_name=team_name,
        priority=effective_priority,
    )
    headers = {
        "Content-Type": "application/json",
        "Authorization": f"Bearer {ACD_BEARER_TOKEN}",
    }

    owns_client = client is None
    if owns_client:
        client = httpx.AsyncClient(timeout=timeout or ACD_TIMEOUT)

    data: dict | None = None
    last_exc: Exception | None = None

    try:
        for attempt in (1, 2):
            try:
                resp = await client.post(
                    ACD_NEXT_AGENT_URL, json=payload, headers=headers
                )

                if resp.status_code == 409:
                    try:
                        body = resp.json()
                    except Exception:
                        body = None
                    agent_from_409 = _parse_409_session_exists(body)
                    if agent_from_409:
                        logger.info(
                            "Agent already assigned (409 session_already_exists) "
                            "| room=%s | agentId=%s | note=%s",
                            room_name,
                            agent_from_409["agentId"],
                            agent_from_409.get("note"),
                        )
                        data = agent_from_409
                        break
                    logger.error(
                        "next-agent HTTP 409 (unhandled) | room=%s | "
                        "priority=%s | body=%s",
                        room_name,
                        effective_priority,
                        resp.text[:500],
                    )
                    return None

                if resp.status_code >= 400:
                    logger.error(
                        "next-agent HTTP %d | room=%s | priority=%s | body=%s",
                        resp.status_code,
                        room_name,
                        effective_priority,
                        resp.text[:500],
                    )
                    return None

                data = resp.json()
                break

            except _TRANSIENT_ERRORS as exc:
                last_exc = exc
                logger.warning(
                    "next-agent transient error | attempt=%d | room=%s | "
                    "priority=%s | error=%s: %s",
                    attempt,
                    room_name,
                    effective_priority,
                    type(exc).__name__,
                    str(exc)[:200] or "(no message)",
                )
                if attempt == 1:
                    await asyncio.sleep(0.5)
                    continue
                break
            except Exception:
                logger.exception(
                    "next-agent request failed | room=%s | priority=%s",
                    room_name,
                    effective_priority,
                )
                return None
    finally:
        if owns_client:
            await client.aclose()

    if data is None:
        logger.warning(
            "next-agent giving up | room=%s | priority=%s | last_error=%s",
            room_name,
            effective_priority,
            type(last_exc).__name__ if last_exc else "unknown",
        )
        return None

    if not data.get("available"):
        queued = bool(data.get("queued", True))
        logger.info(
            "No agent available | room=%s | priority=%s | queued=%s | "
            "position=%s | reason=%s",
            room_name,
            effective_priority,
            queued,
            data.get("position"),
            data.get("reason"),
        )
        return {
            "available": False,
            "queued": queued,
            "position": data.get("position"),
            "reason": data.get("reason"),
            "sessionId": data.get("sessionId"),
        }

    extension = data.get("extension")
    if not extension:
        logger.error("next-agent response missing extension | resp=%s", data)
        return None

    logger.info(
        "Agent allocated | room=%s | agentId=%s | extension=%s | "
        "priority=%s | team=%s | reason=%s",
        room_name,
        data.get("agentId"),
        extension,
        effective_priority,
        data.get("teamName"),
        data.get("reason"),
    )
    return data


async def notify_agent_state(
    *,
    state: str,
    agent_id: str,
    extension: str,
    session_id: str = "",
    dialog_id: str = "",
    timeout: float = 5.0,
    client: httpx.AsyncClient | None = None,
) -> bool:
    """Kirim notifikasi state agent ke ACD (TALKING / DROPPED).

    Args:
        state: "TALKING" saat agent terhubung, "DROPPED" saat disconnect.
        agent_id: ID agent (dari webhook assigned).
        extension: nomor CIPC agent.
        session_id: sessionId LiveKit (roomName).
        dialog_id: room LiveKit (sama dengan session_id).

    Returns:
        True jika sukses (2xx), False jika gagal.
    """
    payload = {
        "agentId": str(agent_id),
        "extension": str(extension),
        "state": state,
        "sessionId": session_id or "",
        "dialogId": dialog_id or "",
    }
    headers = {
        "Content-Type": "application/json",
        "Authorization": f"Bearer {ACD_BEARER_TOKEN}",
    }

    owns_client = client is None
    if owns_client:
        client = httpx.AsyncClient(timeout=timeout)

    try:
        resp = await client.post(
            ACD_AGENT_STATE_URL, json=payload, headers=headers
        )
        if resp.status_code >= 400:
            logger.error(
                "agent-state HTTP %d | state=%s | agent=%s | ext=%s | body=%s",
                resp.status_code, state, agent_id, extension, resp.text[:500],
            )
            return False
        logger.info(
            "Agent state notified | state=%s | agentId=%s | extension=%s | "
            "sessionId=%s | dialogId=%s",
            state, agent_id, extension, session_id, dialog_id,
        )
        return True
    except _TRANSIENT_ERRORS as exc:
        logger.warning(
            "agent-state transient error | state=%s | error=%s: %s",
            state, type(exc).__name__, str(exc)[:200] or "(no message)",
        )
        return False
    except Exception:
        logger.exception(
            "agent-state request failed | state=%s | agent=%s",
            state, agent_id,
        )
        return False
    finally:
        if owns_client:
            await client.aclose()