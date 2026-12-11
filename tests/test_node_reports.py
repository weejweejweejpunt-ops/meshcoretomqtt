"""The neighbour list built from the packet log, and the node settings read over CoC."""
import json
import time

from ed25519_orlp import ed25519_create_keypair, ed25519_sign

from bridge import message_parser, neighbours, node_reports
from tests.test_filter_stats import BROKERS, STATS_VERSION, Device, State, pieces

CFG_VERSION = "v1.19.0.1-coc-stats-cfg-dutchmeshcore.nl-abc1234 (Build: 11-Dec-2026)"
OWN_KEY = "AB" * 32


def advert(seed=1, app=b"\x82Test", route=1, path=b"\x00", codes=b""):
    """A signed advert as the radio receives it; returns (raw bytes, public key hex)."""
    public, private, _ = ed25519_create_keypair(bytes([seed]) * 32)
    stamp = (1_800_000_000).to_bytes(4, "little")
    signature = ed25519_sign(public + stamp + app, public, private)
    return bytes([(4 << 2) | route]) + codes + path + public + stamp + signature + app, public.hex().upper()


def state_with(tmp_path, device=None, **options):
    state = State(device, BROKERS)
    state.config["reports"] = {"state_file": str(tmp_path / "neighbours.json"), **options}
    state.debug, state.last_raw, state.mqtt_connected = False, None, False
    state.stats = {"packets_rx": 0, "packets_tx": 0, "bytes_processed": 0, "publish_failures": 0}
    return state


def test_only_a_valid_zero_hop_repeater_advert_counts():
    raw, key = advert()
    assert neighbours.parse_zero_hop_repeater(raw) == key
    assert neighbours.parse_zero_hop_repeater(advert(route=0, codes=b"\x01\x00\x00\x00")[0]) == key
    assert neighbours.parse_zero_hop_repeater(advert(route=2)[0]) == key   # a zero-hop send
    assert neighbours.parse_zero_hop_repeater(advert(path=b"\x01\x7f")[0]) is None   # relayed once
    assert neighbours.parse_zero_hop_repeater(advert(app=b"\x81Phone")[0]) is None   # a companion
    assert neighbours.parse_zero_hop_repeater(advert(route=0, codes=b"\0\0\0\0")[0]) is None   # shared
    assert neighbours.parse_zero_hop_repeater(raw[:-1] + b"?") is None   # signature no longer fits
    for junk in (b"", b"\x11", b"\x11\x00", raw[:60], bytes([0x15]) + raw[1:]):
        assert neighbours.parse_zero_hop_repeater(junk) is None


def test_a_received_advert_reaches_the_table_through_the_log_lines(tmp_path):
    state = state_with(tmp_path)
    raw, key = advert()
    message_parser.parse_and_publish(state, f"12:00:00 - 11/12/2026 U RAW: {raw.hex().upper()}")
    message_parser.parse_and_publish(
        state, f"12:00:00 - 11/12/2026 U: RX, len={len(raw)} (type=4, route=F, payload_len={len(raw) - 2}) "
               "SNR=-7 RSSI=-110 score=1000 time=500 hash=AABBCCDDEEFF0011")
    rows = neighbours.table(state).snapshot(time.time())
    assert [(k, snr) for k, snr, _ in rows] == [(key, -7.0)]


def test_a_raw_line_of_another_packet_and_our_own_advert_are_ignored(tmp_path):
    state = state_with(tmp_path)
    raw, key = advert()
    neighbours.observe(state, raw.hex(), str(len(raw) + 1), "5")
    state.repeater_pub_key = key
    neighbours.observe(state, raw.hex(), str(len(raw)), "5")
    assert neighbours.table(state).snapshot(time.time()) == []


def test_the_table_survives_a_restart_and_forgets_old_and_surplus_entries(tmp_path):
    path = tmp_path / "n.json"
    table = neighbours.NeighbourTable(path, OWN_KEY)
    for index in range(neighbours.MAX_NEIGHBOURS + 1):
        table.put("%064X" % index, 1.0, 1000.0 + index)
    table.save()
    again = neighbours.NeighbourTable(path, OWN_KEY)
    rows = again.snapshot(2000.0)
    assert len(rows) == neighbours.MAX_NEIGHBOURS and rows[0][0] == "%064X" % neighbours.MAX_NEIGHBOURS
    assert "%064X" % 0 not in [row[0] for row in rows]
    assert again.snapshot(2000.0 + neighbours.MAX_AGE) == []
    assert neighbours.NeighbourTable(path, "CD" * 32).snapshot(2000.0) == []
    path.write_text("{broken")
    assert neighbours.NeighbourTable(path, OWN_KEY).snapshot(2000.0) == []


def test_the_neighbour_list_goes_to_the_dmc_broker_only(tmp_path):
    state = state_with(tmp_path)
    reporter = node_reports.Reporter(state, 1000.0)
    assert reporter.publish_neighbors(1000.0) == "no neighbours heard yet"
    neighbours.table(state).put("CD" * 32, 6.0, 990.0)
    assert reporter.publish_neighbors(1000.0) == "published to 1 broker(s)"
    topic, payload = state.published(0)[0][:2]
    assert topic == "meshcore/UTC/" + OWN_KEY + "/neighbors"
    message = json.loads(payload)
    assert message["origin_id"] == OWN_KEY and message["total_neighbors"] == 1
    assert message["queried_neighbors"] == 0 and message["truncated"] is False
    assert message["neighbors"] == [{"pubkey": "CD" * 32, "snr": 6.0, "heard_secs_ago": 10,
                                     "scopes": "", "status": "not_queried"}]
    assert not state.published(1) and not state.published(2)


def test_a_new_neighbour_is_sent_early_and_both_reports_can_be_switched_off(tmp_path):
    state = state_with(tmp_path)
    reporter = node_reports.Reporter(state, 1000.0)
    table = neighbours.table(state)
    table.put("CD" * 32, 6.0, 1000.0)
    reporter.tick(1060.0)
    table.put("EF" * 32, 2.0, 1100.0)
    reporter.tick(1200.0)
    assert len(state.published(0)) == 1
    reporter.tick(1060.0 + node_reports.NEW_NEIGHBOUR_DELAY)
    assert len(state.published(0)) == 2

    off = state_with(tmp_path, neighbors=False, config=False)
    node_reports.Reporter(off, 0.0).tick(10_000.0)
    assert neighbours.table(off) is None and not off.published(0)


def test_node_settings_are_published_with_the_repeaters_own_regions(tmp_path):
    body = {"uptime_secs": 5, "boot_id": 3, "node_name": "NL-TEST \U0001f3b8",
            "region": {"default": "#nl", "wildcard_flood": True,
                       "scopes": [{"name": "#nl", "flood": True}, {"name": "be", "flood": False}]}}
    device = Device(CFG_VERSION, pieces(json.dumps(body, ensure_ascii=False).encode()))
    try:
        state = state_with(tmp_path, device.conn)
        reporter = node_reports.Reporter(state, 0.0)
        assert reporter.publish_config() == "published to 1 broker(s)"
        topic, payload = state.published(0)[0][:2]
        assert topic == "meshcore/UTC/" + OWN_KEY + "/config"
        message = json.loads(payload)
        assert {key: message[key] for key in body} == body
        assert (reporter.self_scopes, reporter.default_scope) == ("*,nl", "nl")
        assert all(c == "ver" or c.startswith("get config.stats ") for c in device.commands)
    finally:
        device.close()


def test_firmware_without_node_settings_is_never_asked(tmp_path):
    device = Device(STATS_VERSION, {})
    try:
        state = state_with(tmp_path, device.conn)
        assert node_reports.Reporter(state, 0.0).publish_config() == "firmware has no node settings"
        assert device.commands == ["ver"]
        assert not state.published(0)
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
