"""The online notice a device sends about itself over MQTT, shared by the protocol families."""

import json

from roborock.exceptions import RoborockException
from roborock.roborock_message import RoborockMessage


def decode_online_notice(message: RoborockMessage) -> bool:
    """Decode the plain JSON notice sent when a device goes offline (False) or comes back (True)."""
    if not message.payload:
        raise RoborockException("Invalid online notice: missing payload")
    try:
        payload = json.loads(message.payload.decode())
    except (json.JSONDecodeError, UnicodeDecodeError) as err:
        raise RoborockException(f"Invalid online notice: {err} for {message.payload!r}") from err

    if not isinstance(payload, dict) or not isinstance(online := payload.get("online"), bool):
        raise RoborockException(f"Invalid online notice: expected a boolean 'online' in {message.payload!r}")
    return online
