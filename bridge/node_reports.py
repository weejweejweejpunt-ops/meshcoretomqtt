"""The `config` and `neighbors` messages of DMC's MQTT observer, for the CoC bridge.

Both are read from the repeater in the same pieces as the filter statistics:
firmware whose version contains "-cfg-" accepts `get config.stats <offset>`, and
firmware whose version contains "-nb-" accepts `get neighbors.stats <offset>`.
Other firmware closes the Bluetooth link on an unknown command, so the version is
checked before every read.

The repeater scans for its neighbours and asks them for their regions itself, once
a day, and only while the list is being read. Until the first scan is done it has
no list; reading it is retried every minute.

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

from . import filter_stats
from .coc_connection import CocConnection

if TYPE_CHECKING:
    from .state import BridgeState

logger = logging.getLogger(__name__)

MIN_INTERVAL = 60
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
        sent = filter_stats.publish(self.state, snapshot, kind)
        return f"published to {sent} broker(s)" if sent else f"no broker for the {name}"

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
