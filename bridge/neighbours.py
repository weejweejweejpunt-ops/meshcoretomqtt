"""Neighbour table built from the packet log, for the MQTT `neighbors` topic.

A neighbour is what the repeater firmware itself counts as one: a repeater whose
signed advert arrives with zero hops (and not as a shared advert). The table is
kept on disk, so a restart of the bridge does not empty it.
"""
from __future__ import annotations

import json
import logging
import os
import threading
import time
from pathlib import Path
from typing import Any, TYPE_CHECKING

from ed25519_orlp import ed25519_verify

if TYPE_CHECKING:
    from .state import BridgeState

logger = logging.getLogger(__name__)

MAX_NEIGHBOURS = 50            # same as the firmware's MAX_NEIGHBOURS
MAX_AGE = 14 * 86400
DEFAULT_STATE_FILE = Path(__file__).resolve().parent.parent / "neighbours.json"

_PAYLOAD_ADVERT = 4
_TRANSPORT_ROUTES = (0, 3)
_KEY, _TIMESTAMP, _SIGNATURE = 32, 4, 64
_MAX_APP_DATA = 32             # MAX_ADVERT_DATA_SIZE
_TYPE_REPEATER = 2


def parse_zero_hop_repeater(raw: bytes) -> str | None:
    """The public key if `raw` is a valid zero-hop advert of a repeater, else None."""
    if len(raw) < 2:
        return None
    header = raw[0]
    if (header >> 2) & 0x0F != _PAYLOAD_ADVERT or header >> 6 != 0:
        return None
    start = 1
    if header & 0x03 in _TRANSPORT_ROUTES:
        if raw[start:start + 4] == b"\0\0\0\0":   # codes {0,0}: a shared advert
            return None
        start += 4
    if len(raw) <= start or raw[start] & 63:      # hop count
        return None
    payload = raw[start + 1:]
    fixed = _KEY + _TIMESTAMP + _SIGNATURE
    app_data = payload[fixed:fixed + _MAX_APP_DATA]
    if not app_data or app_data[0] & 0x0F != _TYPE_REPEATER:
        return None
    key = payload[:_KEY]
    signed = payload[:_KEY + _TIMESTAMP] + app_data
    try:
        if not ed25519_verify(payload[_KEY + _TIMESTAMP:fixed], signed, key):
            return None
    except ValueError:
        return None
    return key.hex().upper()


class NeighbourTable:
    def __init__(self, path: Path | None, repeater: str) -> None:
        self.path, self.repeater = path, repeater
        self.added = 0                     # neighbours new to the table since the start
        self._entries: dict[str, dict[str, float]] = {}
        self._lock = threading.Lock()
        self._dirty = False
        self._load()

    def _load(self) -> None:
        if not self.path:
            return
        try:
            data = json.loads(self.path.read_text())
            if data.get("repeater") != self.repeater:
                return
            for key, entry in data["neighbours"].items():
                if len(key) == 64:
                    self._entries[key] = {"snr": float(entry["snr"]), "heard": float(entry["heard"])}
        except FileNotFoundError:
            pass
        except (OSError, ValueError, KeyError, TypeError, AttributeError) as error:
            logger.warning(f"[NEIGHBORS] Ignoring unreadable {self.path}: {type(error).__name__}")
            self._entries = {}

    def save(self) -> None:
        with self._lock:
            if not self.path or not self._dirty:
                return
            data = {"repeater": self.repeater, "neighbours": dict(self._entries)}
            self._dirty = False
        try:
            temporary = self.path.with_suffix(".tmp")
            temporary.write_text(json.dumps(data))
            os.replace(temporary, self.path)
        except OSError as error:
            logger.warning(f"[NEIGHBORS] Cannot save {self.path}: {type(error).__name__}")

    def put(self, key: str, snr: float, now: float) -> None:
        with self._lock:
            if key not in self._entries:
                self.added += 1
                if len(self._entries) >= MAX_NEIGHBOURS:
                    del self._entries[min(self._entries, key=lambda k: self._entries[k]["heard"])]
            self._entries[key] = {"snr": snr, "heard": now}
            self._dirty = True

    def snapshot(self, now: float) -> list[tuple[str, float, int]]:
        """(key, snr, seconds since heard), most recently heard first."""
        with self._lock:
            for key in [k for k, e in self._entries.items() if now - e["heard"] > MAX_AGE]:
                del self._entries[key]
                self._dirty = True
            ordered = sorted(self._entries.items(), key=lambda item: item[1]["heard"], reverse=True)
        return [(key, entry["snr"], max(0, int(now - entry["heard"]))) for key, entry in ordered]


def settings(config: dict[str, Any]) -> dict[str, Any]:
    section = config.get("reports", {})
    return section if isinstance(section, dict) else {}


def table(state: BridgeState) -> NeighbourTable | None:
    """The table for the connected repeater; None while its key is unknown or when switched off."""
    options = settings(state.config)
    if options.get("neighbors", True) is False or not state.repeater_pub_key:
        return None
    existing = getattr(state, "neighbour_table", None)
    if existing is None or existing.repeater != state.repeater_pub_key:
        path = options.get("state_file")
        existing = NeighbourTable(Path(path) if path else DEFAULT_STATE_FILE, state.repeater_pub_key)
        state.neighbour_table = existing
    return existing


def observe(state: BridgeState, raw_hex: str | None, length: str, snr: str | None) -> None:
    """Called for every received packet; never raises."""
    try:
        # the length check rejects a RAW line that belongs to another packet
        if not raw_hex or snr is None or len(raw_hex) != 2 * int(length):
            return
        key = parse_zero_hop_repeater(bytes.fromhex(raw_hex))
        if not key or key == state.repeater_pub_key:
            return
        current = table(state)
        if current is not None:
            current.put(key, float(snr), time.time())
    except Exception as error:  # the packet bridge matters more than the neighbour list
        logger.debug(f"[NEIGHBORS] Skipped a packet: {type(error).__name__}")
