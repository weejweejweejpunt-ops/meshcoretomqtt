"""Filter statistics: reading the pieces over CoC and choosing where to publish."""
import json
import socket
import threading
import uuid

from bridge import filter_stats
from bridge.coc_connection import (
    CocConnection, COMMAND, HELLO, READY, REPLY,
    decode_packet, encode_packet, recv_frame, send_frame,
)
from tests.fakes import FakeBrokerClient

STATS_VERSION = "v1.19.0.1-coc-stats-dutchmeshcore.nl-abc1234 (Build: 07-Dec-2026)"
PLAIN_VERSION = "v1.19.0.1-coc-dutchmeshcore.nl-abc1234 (Build: 07-Dec-2026)"


def pieces(body: bytes, size: int = 40, snapshot: int = 7):
    """Replies keyed by offset, cut like the firmware: never inside a character."""
    replies, offset = {}, 0
    while offset < len(body):
        end = min(offset + size, len(body))
        while end < len(body) and (body[end] & 0xC0) == 0x80:
            end -= 1
        replies[offset] = b"FS1 %d %d %d " % (snapshot, offset, len(body)) + body[offset:end]
        offset = end
    return replies


class Device:
    """The repeater side of a real CocConnection."""

    def __init__(self, version, replies):
        self.version, self.replies, self.commands = version, replies, []
        data, self.data = socket.socketpair()
        control, self.control = socket.socketpair()
        self.conn = CocConnection.from_sockets(
            data, control, 99, peer="filter-test-" + uuid.uuid4().hex,
            peer_properties={key: True for key in ("Paired", "Trusted", "Bonded", "encrypted")})
        for channel in (self.data, self.control):
            send_frame(channel, encode_packet(HELLO, 99, 0, b"\x20\x02"))
        self.conn.start()
        for channel in (self.data, self.control):
            assert decode_packet(recv_frame(channel), "device").kind == READY
        self.thread = threading.Thread(target=self._serve, daemon=True)
        self.thread.start()

    def _serve(self):
        try:
            while True:
                packet = decode_packet(recv_frame(self.control), "device")
                if packet.kind != COMMAND:
                    continue
                command = packet.payload.decode()
                self.commands.append(command)
                if command == "ver":
                    reply = self.version.encode()
                else:
                    reply = self.replies.get(int(command.rsplit(" ", 1)[1]), b"ERR: no filter statistics")
                send_frame(self.control, encode_packet(REPLY, 99, packet.ident, reply))
        except (OSError, EOFError, ValueError):
            pass

    def close(self):
        self.conn.close()
        self.data.close()
        self.control.close()


class State:
    def __init__(self, device, brokers, topics=None):
        self.device = device
        self.repeater_name = "NL-TEST \U0001f3b8"
        self.repeater_pub_key = "AB" * 32
        self.global_iata = "UTC"
        self.should_exit = False
        self.config = {
            "broker": brokers,
            "topics": topics or {"status": "meshcore/{IATA}/{PUBLIC_KEY}/status"},
        }
        self.mqtt_clients = [
            {"client": FakeBrokerClient(), "broker_idx": index, "connected": True}
            for index in range(len(brokers))
        ]

    def published(self, index):
        return self.mqtt_clients[index]["client"].published


BROKERS = [
    {"name": "dmc", "server": "collector1.dutchmeshcore.nl"},
    {"name": "other", "server": "mqtt-eu-v1.letsmesh.net"},
    {"name": "lookalike", "server": "notdutchmeshcore.nl"},
]


def test_statistics_reach_only_the_dmc_broker():
    body = json.dumps({"enabled": True, "channels": [{"name": "#\U0001f3b8" * 30}], "totals": {"rate": 3}},
                      ensure_ascii=False).encode()
    device = Device(STATS_VERSION, pieces(body))
    try:
        state = State(device.conn, BROKERS)
        assert filter_stats.run_once(state) == "published to 1 broker(s)"
        topic, payload = state.published(0)[0][:2]
        assert topic == "meshcore/UTC/" + "AB" * 32 + "/filter"
        message = json.loads(payload)
        assert message["origin_id"] == "AB" * 32
        assert message["origin"] == state.repeater_name
        assert message["timestamp"]
        assert {k: message[k] for k in ("enabled", "channels", "totals")} == json.loads(body)
        assert not state.published(1) and not state.published(2)
        assert len([c for c in device.commands if c.startswith("get filter.stats")]) > 2
    finally:
        device.close()


def test_firmware_without_statistics_is_never_asked():
    device = Device(PLAIN_VERSION, {})
    try:
        state = State(device.conn, BROKERS)
        assert filter_stats.run_once(state) == "firmware has no filter statistics"
        assert device.commands == ["ver"]
        assert not state.published(0)
    finally:
        device.close()


def test_broken_or_changed_snapshot_is_not_published():
    body = json.dumps({"enabled": True, "pad": "x" * 200}).encode()
    replies = pieces(body)
    second = sorted(replies)[1]
    replies[second] = replies[second].replace(b"FS1 7 ", b"FS1 8 ", 1)  # new snapshot halfway
    for bad in (replies, {0: b"ERR: no filter statistics"}, {0: b"FS1 1 0 3 {{{"}):
        device = Device(STATS_VERSION, bad)
        try:
            state = State(device.conn, BROKERS)
            assert filter_stats.run_once(state) == "could not read the filter statistics"
            assert not state.published(0)
        finally:
            device.close()


def test_an_explicit_filter_topic_overrides_the_default():
    brokers = [{"name": "own", "server": "mqtt.local", "topics": {"filter": "x/{IATA}/f", "iata": "AMS"}}]
    state = State(None, brokers)
    assert filter_stats.report_topic(state, "filter", 0) == "x/AMS/f"


def test_only_the_allowed_shape_of_the_command_is_sent():
    device = Device(STATS_VERSION, {})
    try:
        for command in ("filter reset", "get filter.stats", "get filter.stats 01", "get filter.stats 99999"):
            assert device.conn.execute_command(command) == (False, "Command not allowed")
        assert device.commands == []
    finally:
        device.close()


def test_interval_setting():
    assert filter_stats._interval({}) == 60
    assert filter_stats._interval({"filter_stats": {"interval": 0}}) == 0
    assert filter_stats._interval({"filter_stats": {"interval": 5}}) == 30
    assert filter_stats._interval({"filter_stats": {"interval": "x"}}) == 60
