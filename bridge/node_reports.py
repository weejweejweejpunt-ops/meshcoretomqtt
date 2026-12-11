"""The `config` and `neighbors` messages of DMC's MQTT observer, for the CoC bridge.

Both are read from the repeater in the same pieces as the filter statistics:
firmware whose version contains "-cfg-" accepts `get config.stats <offset>`, and
firmware whose version contains "-nb-" accepts `get neighbors.stats <offset>`.
Other firmware closes the Bluetooth link on an unknown command, so the version is
checked before every read.

The repeater scans for its neighbours and asks them for their regions itself, once
a day, and only while the list is being read. Until the first scan is done it has
no list; reading it is retried every minute.

The config message also gets an `mqtt` section, with how this host publishes, in the
keys of DMC's WiFi observer: topics, directions, intervals, area code and the names of
the brokers (never their addresses or credentials). The repeater does not know these.

The node settings also say whether the repeater forwards. That goes into the status
message as `repeat`; without it Cornmeister shows "off".

Both go to brokers under dutchmeshcore.nl only, unless [topics] or [broker.topics]
names a `config` or `neighbors` topic. Settings, all optional:

    [reports]
    config = true              # false = do not publish the node settings
    config_interval = 300
    neighbors = true           # false = no neighbour list, and no scanning for it
    neighbors_interval = 900
"""
from __future__ import annotations

import logging
import threading
import time
from typing import Any, TYPE_CHECKING

from . import filter_stats, topics
from .coc_connection import CocConnection
from .mqtt_publish import publish_status

if TYPE_CHECKING:
    from .state import BridgeState

logger = logging.getLogger(__name__)

MIN_INTERVAL = 60
STATUS_INTERVAL = 300     # bridge/background.py publishes the status this often
ALL_PACKET_TYPES = 65535  # this bridge does not filter by type per broker
# report: version marker, command, name, seconds between reads, first read after
REPORTS = {
    "config": ("-cfg-", "get config.stats", "node settings", 300, 20),
    "neighbors": ("-nb-", "get neighbors.stats", "neighbour list", 900, 60),
}


def settings(config: dict[str, Any]) -> dict[str, Any]:
    section = config.get("reports", {})
    return section if isinstance(section, dict) else {}


def supported(version: str | None, kind: str) -> bool:
    return bool(version) and REPORTS[kind][0] in version


def _interval(config: dict[str, Any], kind: str) -> int:
    default = REPORTS[kind][3]
    value = settings(config).get(f"{kind}_interval", default)
    if isinstance(value, bool) or not isinstance(value, int):
        value = default
    return max(value, MIN_INTERVAL)


def mqtt_settings(state: BridgeState, version: str) -> dict[str, Any]:
    """How this host publishes, as DMC's observer reports its own MQTT settings."""
    brokers = [(index, broker) for index, broker in enumerate(state.config.get("broker", []))
               if broker.get("enabled", False)]

    def has_topic(kind: str) -> int:
        return int(any(topics.get_topic(state, kind, index) for index, _ in brokers))

    neighbors = (supported(version, "neighbors")
                 and settings(state.config).get("neighbors", True) is not False)
    packets = has_topic("packets")
    return {
        "status": has_topic("status"),
        "packets": packets,
        "raw": 0,             # no separate raw messages; the bytes are in the packet messages
        "neighbors": int(neighbors),
        "rx": packets,
        "tx": packets,
        "status_interval": STATUS_INTERVAL * 1000,
        "filter_interval": filter_stats._interval(state.config) * 1000,
        "neighbors_interval": _interval(state.config, "neighbors") * 1000 if neighbors else 0,
        "iata": state.global_iata,
        "slot_presets": [str(broker.get("name") or "custom") for _, broker in brokers],
        "slot_topics": [""] * len(brokers),
        "slot_filters": [ALL_PACKET_TYPES] * len(brokers),
    }


class Reporter:
    def __init__(self, state: BridgeState, now: float) -> None:
        self.state = state
        self.next = {kind: now + report[4] for kind, report in REPORTS.items()}
        self.last_result: dict[str, str] = {}

    def publish(self, kind: str) -> str:
        _, command, name, _, _ = REPORTS[kind]
        device = self.state.device
        if not isinstance(device, CocConnection) or not device.is_open:
            return "no Bluetooth connection"
        version = device.get_firmware_version()
        if not version:
            return "no answer from the repeater"
        if not supported(version, kind):
            return f"firmware has no {name}"
        snapshot = filter_stats.read_snapshot(device, command)
        if snapshot is None:
            scanning = " (normal while the repeater is still scanning)" if kind == "neighbors" else ""
            return f"could not read the {name}{scanning}"
        if kind == "config":
            self._remember_repeat(snapshot)
            snapshot.setdefault("mqtt", mqtt_settings(self.state, version))
        sent = filter_stats.publish(self.state, snapshot, kind)
        return f"published to {sent} broker(s)" if sent else f"no broker for the {name}"

    def _remember_repeat(self, snapshot: dict[str, Any]) -> None:
        repeat = snapshot.get("repeat")
        if not isinstance(repeat, dict) or "disable_fwd" not in repeat:
            return
        mode = "off" if repeat["disable_fwd"] else "on"
        if mode != getattr(self.state, "repeat_mode", ""):
            self.state.repeat_mode = mode
            publish_status(self.state, "online")   # do not wait for the next status

    def tick(self, now: float) -> None:
        options = settings(self.state.config)
        for kind in REPORTS:
            if options.get(kind, True) is False or now < self.next[kind]:
                continue
            result = self.publish(kind)
            # no neighbour list yet: look again soon
            soon = kind == "neighbors" and not result.startswith("published")
            self.next[kind] = now + (MIN_INTERVAL if soon else _interval(self.state.config, kind))
            if result != self.last_result.get(kind):
                logger.info(f"[{kind.upper()}] {result}")
                self.last_result[kind] = result


def _loop(state: BridgeState) -> None:
    reporter = Reporter(state, time.time())
    while not state.should_exit:
        time.sleep(1)
        if state.should_exit:
            break
        try:
            reporter.tick(time.time())
        except Exception as error:  # never take the packet bridge down for reports
            logger.warning(f"[REPORTS] failed ({type(error).__name__})")
            time.sleep(30)


def start(state: BridgeState) -> threading.Thread:
    thread = threading.Thread(target=_loop, args=(state,), daemon=True, name="Node-Reports")
    thread.start()
    return thread
