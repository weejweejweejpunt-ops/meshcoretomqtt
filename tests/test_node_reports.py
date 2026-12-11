"""The node settings and the neighbour list, read over CoC."""
import json

import pytest

from bridge import node_reports
from bridge.mqtt_publish import build_status_message
from tests.test_filter_stats import BROKERS, STATS_VERSION, Device, State, pieces

CFG_VERSION = "v1.19.0.1-coc-stats-cfg-dutchmeshcore.nl-abc1234 (Build: 11-Dec-2026)"
NB_VERSION = "v1.19.0.1-coc-stats-cfg-nb-dutchmeshcore.nl-abc1234 (Build: 11-Dec-2026)"
OWN_KEY = "AB" * 32


def state_with(device=None, **options):
    state = State(device, BROKERS)
    state.config["reports"] = options
    state.mqtt_connected, state.stats = True, {"device": {}, "publish_failures": 0}
    state.radio_info, state.model, state.firmware_version = "869.618,62.5,7,5", "test", NB_VERSION
    state.client_version = "meshcoretomqtt/test"
    return state


def statuses(state):
    return [json.loads(entry[1]) for entry in state.published(0) if entry[0].endswith("/status")]


def reports(state):
    return [entry for entry in state.published(0) if not entry[0].endswith("/status")]


def test_node_settings_reach_only_the_dmc_broker():
    body = {"uptime_secs": 5, "boot_id": 3, "node_name": "NL-TEST \U0001f3b8",
            "region": {"default": "#nl", "wildcard_flood": True,
                       "scopes": [{"name": "#nl", "flood": True}]}}
    device = Device(CFG_VERSION, pieces(json.dumps(body, ensure_ascii=False).encode()))
    try:
        state = state_with(device.conn)
        assert node_reports.Reporter(state, 0.0).publish("config") == "published to 1 broker(s)"
        topic, payload = reports(state)[0][:2]
        assert topic == "meshcore/UTC/" + OWN_KEY + "/config"
        message = json.loads(payload)
        assert {key: message[key] for key in body} == body
        assert all(c == "ver" or c.startswith("get config.stats ") for c in device.commands)
        assert not state.published(1) and not state.published(2)
    finally:
        device.close()


NEIGHBOURS = {"self": {"scopes": "*,nl", "default_scope": "nl"},
              "neighbors": [{"pubkey": "CD" * 32, "snr": 11.75, "heard_secs_ago": 10,
                             "scopes": "nl,nl-ut", "status": "responded"}],
              "total_neighbors": 1, "queried_neighbors": 1, "truncated": False}


def test_the_node_settings_say_how_the_host_publishes():
    device = Device(NB_VERSION, pieces(json.dumps({"boot_id": 1}).encode()))
    try:
        state = state_with(device.conn, neighbors_interval=1800)
        state.config["broker"] = [
            {"name": "dutchmeshcore-1", "enabled": True, "server": "collector1.dutchmeshcore.nl",
             "auth": {"password": "secret"}},
            {"name": "off", "enabled": False, "server": "example.org"},
            {"name": "own", "enabled": True, "server": "broker.example.org",
             "topics": {"packets": "own/{IATA}/packets"}},
        ]
        state.config["topics"] = {"status": "meshcore/{IATA}/{PUBLIC_KEY}/status",
                                  "raw": "meshcore/{IATA}/{PUBLIC_KEY}/raw"}
        assert node_reports.Reporter(state, 0.0).publish("config") == "published to 1 broker(s)"
        payload = reports(state)[0][1]
        assert json.loads(payload)["mqtt"] == {
            "status": 1, "packets": 1, "raw": 0, "neighbors": 1, "rx": 1, "tx": 1,
            "status_interval": 300000, "filter_interval": 60000, "neighbors_interval": 1800000,
            "iata": "UTC", "slot_presets": ["dutchmeshcore-1", "own"],
            "slot_topics": ["", ""], "slot_filters": [65535, 65535]}
        assert "secret" not in payload and "example.org" not in payload
    finally:
        device.close()


def test_a_switched_off_or_missing_neighbour_list_is_reported_as_off():
    state = state_with(neighbors=False)
    assert node_reports.mqtt_settings(state, NB_VERSION)["neighbors"] == 0
    assert node_reports.mqtt_settings(state, NB_VERSION)["neighbors_interval"] == 0
    assert node_reports.mqtt_settings(state_with(), CFG_VERSION)["neighbors"] == 0


@pytest.mark.parametrize("disabled, mode", [(0, "on"), (1, "off")])
def test_the_status_says_whether_the_repeater_forwards(disabled, mode):
    body = {"boot_id": 1, "repeat": {"disable_fwd": disabled, "flood_max": 48}}
    device = Device(NB_VERSION, pieces(json.dumps(body).encode()))
    try:
        state = state_with(device.conn)
        assert "repeat" not in build_status_message(state, "online")   # not read yet
        reporter = node_reports.Reporter(state, 0.0)
        reporter.publish("config")
        assert [status["repeat"] for status in statuses(state)] == [mode]   # sent at once
        assert build_status_message(state, "offline", include_stats=False)["repeat"] == mode
        reporter.publish("config")
        assert len(statuses(state)) == 1   # unchanged: the regular status carries it
    finally:
        device.close()


def test_the_neighbour_list_is_passed_on_as_the_repeater_gives_it():
    device = Device(NB_VERSION, pieces(json.dumps(NEIGHBOURS).encode()))
    try:
        state = state_with(device.conn)
        assert node_reports.Reporter(state, 0.0).publish("neighbors") == "published to 1 broker(s)"
        topic, payload = reports(state)[0][:2]
        assert topic == "meshcore/UTC/" + OWN_KEY + "/neighbors"
        message = json.loads(payload)
        assert message["origin_id"] == OWN_KEY and message["timestamp"]
        assert {key: message[key] for key in NEIGHBOURS} == NEIGHBOURS
        assert all(c == "ver" or c.startswith("get neighbors.stats ") for c in device.commands)
        assert not state.published(1) and not state.published(2)
    finally:
        device.close()


def test_while_the_repeater_scans_the_list_is_asked_again_after_a_minute():
    device = Device(NB_VERSION, {0: b"ERR: no neighbor report yet"})
    try:
        state = state_with(device.conn, config=False)
        reporter = node_reports.Reporter(state, 1000.0)
        reporter.tick(1059.0)
        assert device.commands == []
        reporter.tick(1060.0)
        assert reporter.last_result["neighbors"].startswith("could not read the neighbour list")
        assert not state.published(0)

        device.replies = pieces(json.dumps(NEIGHBOURS).encode())
        reporter.tick(1119.0)
        assert not state.published(0)
        reporter.tick(1120.0)
        assert len(reports(state)) == 1
        reporter.tick(1120.0 + 899)
        assert len(reports(state)) == 1
        reporter.tick(1120.0 + 900)
        assert len(reports(state)) == 2
    finally:
        device.close()


def test_firmware_without_a_report_is_never_asked_for_it():
    for version, kind in ((STATS_VERSION, "config"), (STATS_VERSION, "neighbors"), (CFG_VERSION, "neighbors")):
        device = Device(version, {})
        try:
            state = state_with(device.conn)
            result = node_reports.Reporter(state, 0.0).publish(kind)
            assert result.startswith("firmware has no ")
            assert device.commands == ["ver"]
            assert not state.published(0)
        finally:
            device.close()


def test_both_reports_can_be_switched_off():
    device = Device(NB_VERSION, {})
    try:
        state = state_with(device.conn, neighbors=False, config=False)
        node_reports.Reporter(state, 0.0).tick(10_000.0)
        assert device.commands == [] and not state.published(0)
    finally:
        device.close()


def test_the_free_heap_is_passed_on_in_the_status_statistics():
    reply = b'{"battery_mv":4100,"uptime_secs":5,"errors":0,"queue_len":0,"internal_heap":123456}'

    class StatsDevice(Device):
        def _serve(self):
            from tests.test_filter_stats import COMMAND, REPLY, decode_packet, encode_packet, recv_frame, send_frame
            try:
                while True:
                    packet = decode_packet(recv_frame(self.control), "device")
                    if packet.kind != COMMAND:
                        continue
                    body = reply if packet.payload == b"stats-core" else b"{}"
                    send_frame(self.control, encode_packet(REPLY, 99, packet.ident, body))
            except (OSError, EOFError, ValueError):
                pass

    device = StatsDevice(CFG_VERSION, {})
    try:
        assert device.conn.get_device_stats()["internal_heap"] == 123456
    finally:
        device.close()
