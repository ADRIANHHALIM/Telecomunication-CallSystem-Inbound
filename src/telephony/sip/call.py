import re

from livekit import rtc

from realtime.livekit.participant import ParticipantInfo, get_participant_info


def _clean_phone_number(raw: str) -> str:
    return raw.strip()


def _extension_from_identity(identity: str) -> str:
    # sip_1017 -> 1017
    match = re.search(r"sip[_\s-]?(\d+)", identity, re.IGNORECASE)
    if match:
        return match.group(1)
    return identity


def _extension_from_name(name: str) -> str:
    # Phone 1017 -> 1017
    match = re.search(r"(\d+)", name)
    if match:
        return match.group(1)
    return name


def extract_caller_info(participant: rtc.RemoteParticipant) -> ParticipantInfo:
    info = get_participant_info(participant)

    raw_phone = info.attributes.get("sip.phoneNumber")
    if raw_phone:
        info.phone_number = _clean_phone_number(str(raw_phone))
    elif info.identity:
        info.phone_number = _extension_from_identity(info.identity)
    elif info.name:
        info.phone_number = _extension_from_name(info.name)

    return info
