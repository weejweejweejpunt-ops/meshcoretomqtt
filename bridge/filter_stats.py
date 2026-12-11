"""Packet-filter statistics from the DMC observer firmware, for the MQTT `filter` topic.

Only firmware whose version contains "-stats-" accepts `get filter.stats <offset>`.
Other firmware closes the Bluetooth link on an unknown command, so the version is
checked before every read. One snapshot arrives in pieces:

    FS1 <snapshot> <offset> <total> <piece>

By default it is published to brokers under dutchmeshcore.nl only. A `filter` entry
in [topics] or [broker.topics] overrides the topic and the choice of brokers.
`[filter_stats] interval` sets the seconds between reads (default 60, 0 = off).
"""
from __future__ import annotations

import json
import logging
import re
import threading
import time
from datetime import datetime, timezone
from typing import Any, TYPE_CHECKING

from . import topics
from .coc_connection import CocConnection

if TYPE_CHECKING:
    from .state import BridgeState

logger = logging.getLogger(__name__)

DEFAULT_INTERVAL = 60
MIN_INTERVAL = 30
MAX_BYTES = 8192
MAX_PIECES = 64
_HEADER = re.compile(rb"FS1 (\d{1,5}) (\d{1,4}) (\d{1,4}) ")


def supported(version: str | None) -> bool:
    return bool(version) and "-stats-" in version


def read_snapshot(device: Any, command: str = "get filter.stats") -> dict[str, Any] | None:
    """Read one snapshot; None if any piece is missing or does not fit."""
    data = bytearray()
    first: tuple[int, int] | None = None
    for _ in range(MAX_PIECES):
        ok, reply = device.execute_command(f"{command} {len(data)}", raw=True)
        if not ok:
            return None
        match = _HEADER.match(reply)
        if not match:
            return None
        snapshot, offset, total = (int(value) for value in match.groups())
        piece = reply[match.end():]
        if first is None:
            first = (snapshot, total)
        if (snapshot, total) != first or offset != len(data) or not 0 < total <= MAX_BYTES or not piece:
            return None
        data += piece
        if len(data) >= total:
            break
    if first is None or len(data) != first[1]:
        return None
    try:
        parsed = json.loads(data.decode("utf-8", "replace"))
    except ValueError:
        return None
    return parsed if isinstance(parsed, dict) else None


def report_topic(state: BridgeState, kind: str, broker_idx: int) -> str:
    """The `kind` topic for this broker, or "" if it should not get it."""
    explicit = topics.get_topic(state, kind, broker_idx)
    if explicit:
        return explicit
    server = str(topics.get_broker_config(state, broker_idx).get("server", "")).lower().rstrip(".")
    if server != "dutchmeshcore.nl" and not server.endswith(".dutchmeshcore.nl"):
        return ""
    status = topics.get_topic(state, "status", broker_idx)
    return status[: -len("status")] + kind if status.endswith("/status") else ""


def publish(state: BridgeState, snapshot: dict[str, Any], kind: str = "filter") -> int:
    """Publish to every connected broker that wants it; returns how many accepted."""
    message = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "origin": state.repeater_name,
        "origin_id": state.repeater_pub_key,
    }
    message.update({key: value for key, value in snapshot.items() if key not in message})
    payload = json.dumps(message)
    sent = 0
    for info in list(state.mqtt_clients):
        if not info.get("connected", False):
            continue
        topic = report_topic(state, kind, info["broker_idx"])
        if not topic:
            continue
        try:
            if info["client"].publish(topic, payload, qos=0, retain=False):
                sent += 1
        except Exception as error:  # a broker problem must not stop the bridge
            logger.debug(f"[{kind.upper()}] Publish error: {error}")
    return sent


def _interval(config: dict[str, Any]) -> int:
    section = config.get("filter_stats", {})
    value = section.get("interval", DEFAULT_INTERVAL) if isinstance(section, dict) else DEFAULT_INTERVAL
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        value = DEFAULT_INTERVAL
    return max(value, MIN_INTERVAL) if value else 0


def run_once(state: BridgeState) -> str:
    """One read-and-publish cycle. Returns what happened, for the log."""
    device = state.device
    if not isinstance(device, CocConnection) or not device.is_open:
        return "no Bluetooth connection"
    version = device.get_firmware_version()
    if not version:
        return "no answer from the repeater"
    if not supported(version):
        return "firmware has no filter statistics"
    snapshot = read_snapshot(device)
    if snapshot is None:
        return "could not read the filter statistics"
    sent = publish(state, snapshot)
    return f"published to {sent} broker(s)" if sent else "no broker for the filter statistics"


def _loop(state: BridgeState, interval: int) -> None:
    last = ""
    next_run = time.monotonic() + min(interval, 15)
    while not state.should_exit:
        time.sleep(1)
        if time.monotonic() < next_run or state.should_exit:
            continue
        next_run = time.monotonic() + interval
        try:
            result = run_once(state)
        except Exception as error:  # never take the packet bridge down for statistics
            result = f"failed ({type(error).__name__})"
        if result != last:
            logger.info(f"[FILTER] Filter statistics: {result}")
            last = result


def start(state: BridgeState) -> threading.Thread | None:
    interval = _interval(state.config)
    if not interval:
        return None
    thread = threading.Thread(target=_loop, args=(state, interval), daemon=True, name="Filter-Stats")
    thread.start()
    return thread
