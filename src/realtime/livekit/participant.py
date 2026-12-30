from dataclasses import dataclass, field
from typing import Any

from livekit import rtc


@dataclass
class ParticipantInfo:
    identity: str = ""
    name: str = ""
    phone_number: str = ""
    attributes: dict[str, Any] = field(default_factory=dict)


def get_participant_info(participant: rtc.RemoteParticipant) -> ParticipantInfo:
    return ParticipantInfo(
        identity=participant.identity or "",
        name=participant.name or "",
        attributes=dict(participant.attributes or {}),
    )
