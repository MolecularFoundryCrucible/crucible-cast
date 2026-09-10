"""Offscreen smoke test for CrucibleCastPublisherHW.

Verifies the wire format against crucible-cast-spec.md v1.0 without needing a real
MQTT broker or a running Qt event loop:

  - Connect ordering: P is published before any M/D/STATUS (§9.1.4).
  - P (§9.1) carries `sv`, `since`, `snap_interval_s`, `crucible_cast_lib`,
    `devices` (real devices only — `<pub>/_pub` is a reserved segment, not
    a device, and is not listed).
  - STATUS online is exactly `{sv, state, t}` (§9.2); last-will is exactly
    `{sv, state:"offline"}`. Devices list and lib info live on P, not STATUS.
  - E envelope has no `pub`; events carry only `t` + single `path` + one
    value field (no `dev` / `q` / `pub`).
  - M has `path` (+ optional `dev`); no `pub`/`q`. Self-monitoring quantities
    under <pub>/_pub/* have no `dev`. Cumulative counters set `s: true`
    (§7.6). Deadbanded quantities emit `ut` (§7.6).
  - D has `path` (no `pub`, no `dev`, no `interval_s`); no D for <pub>/_pub.
  - Device liveness (§14.2): each device has M for `_dev/online`,
    `_dev/last_seen`, `_dev/errors`, all carrying `dev`.
  - Snapshot: snap=true, all events share t and sid.
  - Bare-scalar V payloads (§6.2). QoS/retain per §4.
  - Prefix-freedom is enforced.
  - Shutdown clears retained V, then retained P, then publishes offline STATUS.
"""

import json
import os
import pathlib
import sys
import unittest.mock as mock

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))


class MockPahoClient:
    """Stand-in for paho.mqtt.client.Client capturing all wire traffic."""

    _instances = []  # class-level for cross-test inspection if needed

    def __init__(self, *args, **kwargs):
        self.will = None
        self.publishes = []
        self.on_connect = None
        self.on_disconnect = None
        self._connected = False
        MockPahoClient._instances.append(self)

    # paho surface used by CrucibleCastPublisherHW.connect() / disconnect()
    def username_pw_set(self, u, p=None):
        pass

    def tls_set(self, *a, **kw):
        pass

    def will_set(self, topic, payload, qos, retain):
        self.will = (topic, payload, qos, retain)

    def connect_async(self, broker, port, keepalive):
        pass

    def loop_start(self):
        pass

    def loop_stop(self):
        pass

    def disconnect(self):
        self._connected = False

    def publish(self, topic, payload=None, qos=0, retain=False, **kw):
        self.publishes.append((topic, payload, qos, retain))
        info = mock.Mock()
        info.wait_for_publish = lambda timeout=None: True
        return info

    # helpers used by tests
    def by_stream(self, stream):
        prefix = f"CAST/{stream}/"
        out = []
        for topic, payload, qos, retain in self.publishes:
            if topic.startswith(prefix):
                out.append((topic, json.loads(payload), qos, retain))
        return out

    def reset(self):
        self.publishes = []


def _make_app():
    """Construct the ExampleApp under offscreen Qt with paho patched."""
    # paho patch must be active before CrucibleCastPublisherHW.connect() runs.
    import paho.mqtt.client as paho
    _orig_client = paho.Client
    paho.Client = MockPahoClient

    from example_app import ExampleApp
    app = ExampleApp([])
    return app, paho, _orig_client


def _get_publisher_hw(app):
    for name, hw in app.hardware.items():
        if type(hw).__name__ == "CrucibleCastPublisherHW":
            return hw
    raise RuntimeError("publisher hw not found")


def _connect_publisher(hw):
    """Toggle the publisher connected LQ and simulate paho on_connect."""
    hw.settings["pub_path"] = "mf/lab/sf-test"
    # Pin connection settings to literal values so the test doesn't depend
    # on MQTT_BROKER / MQTT_USER / MQTT_PASS being in the environment.
    hw.settings["mqtt_broker"] = "127.0.0.1"
    hw.settings["mqtt_username"] = ""
    hw.settings["mqtt_password"] = ""
    hw.settings.get_lq("connected").update_value(True)
    # The base HW's connect() runs on a worker thread by default. Force
    # synchronous invocation for a deterministic test: if not already
    # populated, call connect() ourselves.
    if hw._client is None:
        hw.connect()
    # Simulate paho firing on_connect.
    hw._on_broker_connected()
    return hw._client


def assert_no_keys(d, forbidden, ctx=""):
    bad = [k for k in forbidden if k in d]
    assert not bad, f"unexpected keys {bad} in {ctx}: {d}"


def test_will_and_lifecycle():
    app, paho, orig = _make_app()
    try:
        hw = _get_publisher_hw(app)
        client = _connect_publisher(hw)

        # will
        assert client.will is not None
        w_topic, w_payload, w_qos, w_retain = client.will
        assert w_topic == "CAST/STATUS/mf/lab/sf-test"
        assert w_qos == 1 and w_retain is True
        assert json.loads(w_payload) == {"sv": 1, "state": "offline"}

        # §9.1.4: P must be the first CAST topic published, before any
        # M / D / STATUS. Consumers rely on P to enumerate devices before
        # per-quantity metadata arrives.
        crucible_cast_pubs = [
            t for (t, _p, _q, _r) in client.publishes
            if t.startswith("CAST/")
        ]
        assert crucible_cast_pubs, "no CAST/* publishes on connect"
        assert crucible_cast_pubs[0] == "CAST/P/mf/lab/sf-test", crucible_cast_pubs[:5]

        # M / D / STATUS emitted on connect
        ms = client.by_stream("M")
        ds = client.by_stream("D")
        ss = client.by_stream("STATUS")

        assert ms, "no M messages"
        for topic, payload, qos, retain in ms:
            assert qos == 1 and retain is True, (topic, qos, retain)
            assert topic == f"CAST/M/{payload['path']}"
            assert_no_keys(payload, ("pub", "q", "deadband_max_s"), f"M {topic}")
            if payload["path"].startswith("mf/lab/sf-test/_pub/"):
                assert "dev" not in payload, f"self-mon M has dev: {payload}"
            else:
                assert "dev" in payload, f"device M missing dev: {payload}"
                assert payload["path"].startswith(payload["dev"] + "/"), payload

        assert ds, "no D messages"
        for topic, payload, qos, retain in ds:
            assert qos == 1 and retain is True
            assert topic == f"CAST/D/{payload['path']}"
            assert_no_keys(payload, ("pub", "dev", "interval_s"), f"D {topic}")
            assert "/_pub" not in topic, f"unexpected D for _pub: {topic}"
            assert "model" in payload and "since" in payload

        # §9.2: STATUS-online is exactly {sv, state, t}. Publisher/library
        # metadata and the devices list live on P now.
        assert len(ss) == 1
        s_topic, s_payload, s_qos, s_retain = ss[0]
        assert s_topic == "CAST/STATUS/mf/lab/sf-test"
        assert s_qos == 1 and s_retain is True
        assert set(s_payload.keys()) == {"sv", "state", "t"}, s_payload
        assert s_payload["state"] == "online"
        assert isinstance(s_payload["t"], (int, float))
    finally:
        paho.Client = orig


def test_p_stream_shape():
    # §9.1: P describes the publisher — sv, since, snap_interval_s,
    # crucible_cast_lib, devices. `<pub>/_pub` is a reserved segment (§14.1),
    # not a device, and MUST NOT be listed in `devices`; consumers subscribe
    # to the well-known `<pub>/_pub` path directly.
    app, paho, orig = _make_app()
    try:
        hw = _get_publisher_hw(app)
        client = _connect_publisher(hw)

        ps = client.by_stream("P")
        assert len(ps) == 1, ps
        topic, payload, qos, retain = ps[0]
        assert topic == "CAST/P/mf/lab/sf-test"
        assert qos == 1 and retain is True
        assert payload["sv"] == 1
        assert isinstance(payload["since"], (int, float))
        assert "snap_interval_s" in payload
        assert isinstance(payload["crucible_cast_lib"], str) and payload["crucible_cast_lib"]
        devices = payload["devices"]
        assert isinstance(devices, list) and devices
        assert "mf/lab/sf-test/_pub" not in devices, devices
        # every device in P must have a matching D
        ds = {p["path"] for _, p, _, _ in client.by_stream("D")}
        for d in devices:
            assert d in ds, (d, ds)
        assert_no_keys(payload, ("pub", "state", "unit_convention"), "P")
    finally:
        paho.Client = orig


def test_dev_liveness_registered():
    # §14.2: every device in P.devices gets three liveness quantities
    # (online, last_seen, errors), each with `dev` set and `errors`
    # marked cumulative.
    app, paho, orig = _make_app()
    try:
        hw = _get_publisher_hw(app)
        client = _connect_publisher(hw)

        ms_by_path = {p["path"]: p for _, p, _, _ in client.by_stream("M")}
        for dev_path in hw._devices.keys():
            for field, dtype in (("online", "bool"),
                                 ("last_seen", "float"),
                                 ("errors", "int")):
                path = f"{dev_path}/_dev/{field}"
                assert path in ms_by_path, f"missing M for {path}"
                m = ms_by_path[path]
                assert m["dev"] == dev_path, m
                assert m["dtype"] == dtype, m
            assert ms_by_path[f"{dev_path}/_dev/errors"].get("s") is True

        # Public API: note_device_seen / note_device_error / set_device_online
        hw.settings["publish_v"] = False
        client.reset()
        dev = next(iter(hw._devices.keys()))
        hw.note_device_seen(dev, t=1000.0)
        hw.note_device_error(dev)
        # idempotent: same value emits no event
        hw.set_device_online(dev, True)
        hw.set_device_online(dev, False)
        hw._drain_and_publish(snap=False)

        es = client.by_stream("E")
        assert es, "no E stream after liveness API calls"
        events = [ev for _, p, _, _ in es for ev in p["events"]]
        paths = [ev["path"] for ev in events]
        assert f"{dev}/_dev/last_seen" in paths, paths
        assert f"{dev}/_dev/errors" in paths, paths
        assert f"{dev}/_dev/online" in paths, paths
        # errors is a cumulative counter — value should be 1 after one call
        err_ev = next(ev for ev in events if ev["path"].endswith("/_dev/errors"))
        assert err_ev.get("v") == 1, err_ev
        # online False was the only state change; True->True was suppressed
        online_evs = [ev for ev in events if ev["path"].endswith("/_dev/online")]
        assert len(online_evs) == 1, online_evs
        assert online_evs[0].get("vb") is False, online_evs[0]
    finally:
        paho.Client = orig


def test_m_cumulative_flag():
    # §7.6: self-monitoring counters (events_published etc.) are
    # cumulative and MUST carry `s: true` so downstream consumers
    # compute rates by monotonic difference rather than LOCF.
    app, paho, orig = _make_app()
    try:
        hw = _get_publisher_hw(app)
        client = _connect_publisher(hw)
        ms = {p["path"]: p for _, p, _, _ in client.by_stream("M")}
        pub = "mf/lab/sf-test"
        for name in ("events_published", "batches_published",
                     "events_dropped", "reconnects"):
            path = f"{pub}/_pub/{name}"
            assert path in ms, path
            assert ms[path].get("s") is True, ms[path]
        # instantaneous gauges must NOT carry s
        for name in ("queue_depth", "last_snapshot_t"):
            path = f"{pub}/_pub/{name}"
            if path in ms:
                assert "s" not in ms[path], ms[path]
    finally:
        paho.Client = orig


def test_e_event_shape_and_snapshot():
    app, paho, orig = _make_app()
    try:
        hw = _get_publisher_hw(app)
        # disable V so the E stream is easier to isolate
        hw.settings["publish_v"] = False
        client = _connect_publisher(hw)
        # Discard the initial snapshot batch from the connect handler.
        client.reset()

        # Drive a change on the dummy_stage.setpoint LQ to enqueue an event.
        dummy = app.hardware["dummy_stage"]
        dummy.settings.get_lq("setpoint").update_value(1e-6)
        # setpoint change also fires readback via the DummyHW handler,
        # both should enqueue one event each.
        hw._drain_and_publish(snap=False)

        es = client.by_stream("E")
        assert len(es) == 1, [t for t, *_ in es]
        e_topic, e_payload, e_qos, e_retain = es[0]
        assert e_topic == "CAST/E/mf/lab/sf-test"
        assert e_qos == 1 and e_retain is False
        assert set(e_payload.keys()) == {"sv", "seq", "tsrc", "snap", "events"}
        assert e_payload["snap"] is False

        for ev in e_payload["events"]:
            # required minimum: t + path + one value field. sid optional.
            assert "t" in ev and "path" in ev
            value_fields = [f for f in ("v", "vb", "vs", "vd") if f in ev]
            assert len(value_fields) == 1 or ev.get("null") is True, ev
            assert_no_keys(ev, ("dev", "q", "pub"), "E event")
            assert ev["path"].startswith("mf/lab/sf-test/")

        # snapshot: shared t and sid, snap=true
        client.reset()
        hw.snapshot()
        es = client.by_stream("E")
        snaps = [e for e in es if e[1].get("snap")]
        assert len(snaps) == 1, es
        _, payload, qos, retain = snaps[0]
        assert qos == 1 and retain is False
        events = payload["events"]
        assert events, "snapshot has no events"
        ts = {ev["t"] for ev in events}
        sids = {ev["sid"] for ev in events}
        assert len(ts) == 1, ts
        assert len(sids) == 1, sids
        for ev in events:
            assert_no_keys(ev, ("dev", "q", "pub"), "snapshot event")
    finally:
        paho.Client = orig


def test_v_stream_qos_retain():
    # §6.2: V payload is a bare JSON scalar — no envelope, no `sv`,
    # no `t`. by_stream() still parses it because a JSON scalar is
    # valid JSON.
    app, paho, orig = _make_app()
    try:
        hw = _get_publisher_hw(app)
        hw.settings["publish_v"] = True
        client = _connect_publisher(hw)
        client.reset()

        dummy = app.hardware["dummy_stage"]
        dummy.settings.get_lq("setpoint").update_value(2e-6)

        vs = client.by_stream("V")
        assert vs, "no V messages published on LQ change"
        for topic, payload, qos, retain in vs:
            assert qos == 0 and retain is True, (topic, qos, retain)
            assert topic.startswith("CAST/V/mf/lab/sf-test/")
            # A dict here would mean the old-envelope format leaked
            # through. Bare scalars parse to non-dict Python objects.
            assert not isinstance(payload, dict), (topic, payload)

        setpoint_v = [
            (t, p) for t, p, _, _ in vs
            if t.endswith("/dummy_stage/setpoint")
        ]
        assert setpoint_v, [t for t, *_ in vs]
        _, payload = setpoint_v[-1]
        assert payload == 2e-6, payload
    finally:
        paho.Client = orig


def test_selfmon_no_dev_and_no_d_topic():
    app, paho, orig = _make_app()
    try:
        hw = _get_publisher_hw(app)
        client = _connect_publisher(hw)

        # No D for the _pub prefix.
        ds = client.by_stream("D")
        for topic, _payload, _q, _r in ds:
            assert "/_pub" not in topic

        # Self-mon M has no `dev`.
        ms = client.by_stream("M")
        selfmon = [p for _, p, _, _ in ms
                   if p["path"].startswith("mf/lab/sf-test/_pub/")]
        assert selfmon, "no self-monitoring M messages"
        for p in selfmon:
            assert "dev" not in p, p
    finally:
        paho.Client = orig


def test_prefix_freedom_enforced():
    app, paho, orig = _make_app()
    try:
        hw = _get_publisher_hw(app)
        # After connect, quantities are populated; inject a conflicting
        # entry and re-run the check.
        hw.settings["pub_path"] = "mf/lab/sf-test"
        hw.settings.get_lq("connected").update_value(True)
        if hw._client is None:
            hw.connect()
        first = next(iter(hw._quantities))
        hw._quantities[first + "/nested"] = dict(hw._quantities[first])
        try:
            hw._check_prefix_freedom()
        except ValueError:
            return
        raise AssertionError("prefix-freedom violation not detected")
    finally:
        paho.Client = orig


def test_shutdown_publishes_offline():
    app, paho, orig = _make_app()
    try:
        hw = _get_publisher_hw(app)
        client = _connect_publisher(hw)
        # Capture the quantity set before disconnect() clears it.
        known_qtys = set(hw._quantities.keys())
        client.reset()

        hw.disconnect()

        ss = client.by_stream("STATUS")
        assert len(ss) == 1
        topic, payload, qos, retain = ss[0]
        assert topic == "CAST/STATUS/mf/lab/sf-test"
        assert qos == 1 and retain is True
        assert payload == {"sv": 1, "state": "offline"}

        # §6.5: every known quantity gets a zero-byte retained clear
        # before STATUS-offline. Empty payloads don't parse as JSON, so
        # inspect raw publishes rather than using by_stream("V").
        v_clears = [
            (t, m, q, r) for (t, m, q, r) in client.publishes
            if t.startswith("CAST/V/")
        ]
        assert v_clears, "no V-clear publishes issued at shutdown"
        for t, m, q, r in v_clears:
            assert m == b"" or m == "", (t, repr(m))
            assert q == 1 and r is True, (t, q, r)
        cleared_paths = {t[len("CAST/V/"):] for t, *_ in v_clears}
        assert cleared_paths == known_qtys, cleared_paths ^ known_qtys

        # §9.1.4 SHOULD: retained P is cleared on orderly shutdown so
        # subscribers coming online later don't get a stale publisher
        # description. Ordering: V-clears, then P-clear, then STATUS-offline.
        p_clears = [
            (i, t, m, q, r)
            for i, (t, m, q, r) in enumerate(client.publishes)
            if t == "CAST/P/mf/lab/sf-test"
        ]
        assert p_clears, "no P-clear publish at shutdown"
        assert len(p_clears) == 1, p_clears
        p_idx, _, p_payload, p_qos, p_retain = p_clears[0]
        assert p_payload == b"" or p_payload == "", repr(p_payload)
        assert p_qos == 1 and p_retain is True

        status_idx = next(
            i for i, (t, *_rest) in enumerate(client.publishes)
            if t == "CAST/STATUS/mf/lab/sf-test"
        )
        assert p_idx < status_idx, (p_idx, status_idx)
    finally:
        paho.Client = orig


def main():
    tests = [
        test_will_and_lifecycle,
        test_p_stream_shape,
        test_dev_liveness_registered,
        test_m_cumulative_flag,
        test_e_event_shape_and_snapshot,
        test_v_stream_qos_retain,
        test_selfmon_no_dev_and_no_d_topic,
        test_prefix_freedom_enforced,
        test_shutdown_publishes_offline,
    ]
    failed = 0
    for t in tests:
        MockPahoClient._instances = []
        try:
            t()
        except AssertionError as e:
            failed += 1
            print("FAIL", t.__name__, "-", e)
        except Exception as e:
            failed += 1
            import traceback
            print("ERROR", t.__name__, "-", type(e).__name__, e)
            traceback.print_exc()
        else:
            print("ok  ", t.__name__)
    if failed:
        print(f"{failed} tests failed")
        sys.exit(1)
    print("all tests passed")


if __name__ == "__main__":
    main()
