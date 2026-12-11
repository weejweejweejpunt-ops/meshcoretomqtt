"""The `config` and `neighbors` messages of DMC's MQTT observer, for the CoC bridge.

config: firmware whose version contains "-cfg-" accepts `get config.stats <offset>`
and answers in the same pieces as the filter statistics. Other firmware closes the
Bluetooth link on an unknown command, so the version is checked before every read.

neighbors: built on the host from the packet log (bridge/neighbours.py), so it works
with any observer firmware. The host does not query the neighbours' regions.

Both go to brokers under dutchmeshcore.nl only, unless [topics] or [broker.topics]
names a `config` or `neighbors` topic. Settings, all optional:

    [reports]
    config = true              # false = do not publish the node settings
    config_interval = 300
    neighbors = true           # false = do not publish the neighbour list
    neighbors_interval = 900
"""
from __future__ import annotations

import logging
import threading
import time
from datetime import datetime, timezone
from typing import Any, TYPE_CHECKING

from . import filter_stats, neighbours
from .coc_connection import CocConnection

if TYPE_CHECKING:
    from .state import BridgeState

logger = logging.getLogger(__name__)

CONFIG_INTERVAL, NEIGHBORS_INTERVAL = 300, 900
MIN_INTERVAL = 60
NEW_NEIGHBOUR_DELAY = 300      # a new neighbour is sent after this, not a whole interval
# Not asked, so neither "responded" nor "timeout" would be true.
NOT_QUERIED = "not_queried"


def supported(version: str | None) -> bool:
    return bool(version) and "-cfg-" in version


def _interval(config: dict[str, Any], key: str, default: int) -> int:
    value = neighbours.settings(config).get(key, default)
    if isinstance(value, bool) or not isinstance(value, int):
        value = default
    return max(value, MIN_INTERVAL)


class Reporter:
    def __init__(self, state: BridgeState, now: float) -> None:
        self.state = state
        self.next_config = now + 20
        self.next_neighbors = now + 60
        self.last_neighbors: float | None = None
        self.sent_added = 0
        self.self_scopes, self.default_scope = "", ""
        self.last_result: dict[str, str] = {}

    def publish_config(self) -> str:
        device = self.state.device
        if not isinstance(device, CocConnection) or not device.is_open:
            return "no Bluetooth connection"
        version = device.get_firmware_version()
        if not version:
            return "no answer from the repeater"
        if not supported(version):
            return "firmware has no node settings"
        snapshot = filter_stats.read_snapshot(device, "get config.stats")
        if snapshot is None:
            return "could not read the node settings"
        self._remember_scopes(snapshot)
        sent = filter_stats.publish(self.state, snapshot, "config")
        return f"published to {sent} broker(s)" if sent else "no broker for the node settings"

    def _remember_scopes(self, snapshot: dict[str, Any]) -> None:
        """The repeater's own regions, written the way DMC's neighbour message does."""
        region = snapshot.get("region")
        if not isinstance(region, dict):
            return
        names = ["*"] if region.get("wildcard_flood") else []
        names += [str(s.get("name", "")).lstrip("#") for s in region.get("scopes", [])
                  if isinstance(s, dict) and s.get("flood")]
        self.self_scopes = ",".join(name for name in names if name)
        self.default_scope = str(region.get("default") or "*").lstrip("#")

    def publish_neighbors(self, now: float) -> str:
        current = neighbours.table(self.state)
        if current is None:
            return "switched off"
        rows = current.snapshot(now)
        current.save()
        if not rows:
            return "no neighbours heard yet"
        message = {
            "total_neighbors": len(rows),
            "queried_neighbors": 0,
            "truncated": False,
            "self": {"scopes": self.self_scopes, "default_scope": self.default_scope},
            "neighbors": [{"pubkey": key, "snr": snr, "heard_secs_ago": age, "scopes": "",
                           "status": NOT_QUERIED} for key, snr, age in rows],
        }
        sent = filter_stats.publish(self.state, message, "neighbors")
        if not sent:
            return "no broker for the neighbour list"
        self.last_neighbors, self.sent_added = now, current.added
        return f"published to {sent} broker(s)"

    def _log(self, kind: str, result: str) -> None:
        if result != self.last_result.get(kind):
            logger.info(f"[{kind.upper()}] {result}")
            self.last_result[kind] = result

    def tick(self, now: float) -> None:
        options = neighbours.settings(self.state.config)
        if options.get("config", True) is not False and now >= self.next_config:
            self.next_config = now + _interval(self.state.config, "config_interval", CONFIG_INTERVAL)
            self._log("config", self.publish_config())

        current = neighbours.table(self.state)
        if current is None:
            return
        early = (self.last_neighbors is not None and current.added > self.sent_added
                 and now - self.last_neighbors >= NEW_NEIGHBOUR_DELAY)
        if early or now >= self.next_neighbors:
            interval = _interval(self.state.config, "neighbors_interval", NEIGHBORS_INTERVAL)
            result = self.publish_neighbors(now)
            # nothing sent yet: look again soon
            self.next_neighbors = now + (interval if result.startswith("published") else MIN_INTERVAL)
            self._log("neighbors", result)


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
    current = neighbours.table(state)
    if current is not None:
        current.save()


def start(state: BridgeState) -> threading.Thread:
    thread = threading.Thread(target=_loop, args=(state,), daemon=True, name="Node-Reports")
    thread.start()
    return thread
