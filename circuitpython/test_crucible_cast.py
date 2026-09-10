"""Smoke test for the CircuitPython Crucible CAST Publisher.

Runs under CPython (the module itself is CPython-compatible) and verifies the
wire format for Crucible CAST v1.0:

  - E envelope has no `pub`; events carry only `t` + single `path` + one value
    field (no `dev` / `q` / `pub`). Per-event `tsrc` overrides the envelope.
  - M has `path` (+ optional `dev`); no `pub` / `q`. Cumulative counters
    declare `s: true`. Self-monitoring quantities under <pub>/_pub/* have no
    `dev`; device liveness under <dev>/_dev/* do have `dev`.
  - D has `path`, `model`; no `pub`, no `dev`; no D is published for _pub.
  - P is retained/QoS 1 and lists real devices only — `_pub` is a reserved
    segment, not a device, and MUST NOT appear in `devices`. Cleared on
    orderly shutdown.
  - STATUS online is exactly `{sv, state, t}`; last-will and orderly-shutdown
    offline is exactly `{sv, state:offline}`.
  - V payload is a bare JSON scalar.
  - Snapshot batch: snap=true, all events share t and sid.
  - Prefix-freedom is enforced.
  - Deadband suppresses under-threshold updates; `ut` forces re-emission.
"""

import json
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import crucible_cast  # noqa: E402


class MockMQTT:
    def __init__(self):
        self.publishes = []      # list of (topic, payload, qos, retain)
        self.will = None         # (topic, payload, qos, retain) or None

    def will_set(self, topic, msg, qos, retain):
        self.will = (topic, msg, qos, retain)

    def publish(self, topic, msg, qos, retain):
        self.publishes.append((topic, msg, qos, retain))

    # ----- helpers -----
    def by_stream(self, stream):
        prefix = "CAST/" + stream + "/"
        out = []
        for topic, msg, qos, retain in self.publishes:
            if topic.startswith(prefix):
                out.append((topic, json.loads(msg), qos, retain))
        return out

    def reset(self):
        self.publishes = []


def make_publisher(mock, publish_v=True):
    pub = crucible_cast.Publisher(
        mqtt_client=mock,
        pub_path="mf/lab/test-pub",
        host="host-1",
        app="unit-test",
        app_version="0.0.1",
        tsrc="local",
        snap_interval_s=60,
        batch_ms=100,
        client_id="crucible-cast-test-1",
        time_fn=lambda: 1_000.0,
        publish_v=publish_v,
    )
    pub.add_device(crucible_cast.Device(
        path="mf/lab/test-pub/sensor",
        model="Bosch BME688",
        label="Environmental sensor",
        serial="ABC",
        clock="none",
    ))
    pub.add_quantity(crucible_cast.Quantity(
        path="mf/lab/test-pub/sensor/temperature",
        dev="mf/lab/test-pub/sensor",
        dtype="float", unit="Cel", label="T",
        deadband=0.05, ut=60,
    ))
    pub.add_quantity(crucible_cast.Quantity(
        path="mf/lab/test-pub/sensor/humidity",
        dev="mf/lab/test-pub/sensor",
        dtype="float", unit="%", label="RH",
        deadband=0.5, ut=60,
    ))
    return pub


def assert_no_keys(d, forbidden, ctx=""):
    bad = [k for k in forbidden if k in d]
    assert not bad, "unexpected keys %r in %s: %r" % (bad, ctx, d)


def test_lastwill_payload_and_shape():
    mock = MockMQTT()
    pub = make_publisher(mock)
    pub.setup_last_will()
    assert mock.will is not None
    topic, msg, qos, retain = mock.will
    assert topic == "CAST/STATUS/mf/lab/test-pub"
    assert qos == 1 and retain is True
    payload = json.loads(msg)
    # exact shape: only sv + state.
    assert payload == {"sv": 1, "state": "offline"}, payload


def test_on_connect_publishes_p_m_d_status():
    mock = MockMQTT()
    pub = make_publisher(mock)
    pub.setup_last_will()
    pub.on_connect(snapshot_now=False)

    ps = mock.by_stream("P")
    ms = mock.by_stream("M")
    ds = mock.by_stream("D")
    ss = mock.by_stream("STATUS")

    # ---- Ordering: P must precede any E, M, D, STATUS (§9.1.4). ----
    p_first = next((i for i, (t, *_) in enumerate(mock.publishes)
                    if t.startswith("CAST/P/")), None)
    others = [i for i, (t, *_) in enumerate(mock.publishes)
              if t.startswith(("CAST/M/", "CAST/D/",
                               "CAST/STATUS/", "CAST/E/"))]
    assert p_first is not None
    assert all(i > p_first for i in others), (p_first, others)

    # ---- P ----
    assert len(ps) == 1, [t for t, *_ in ps]
    p_topic, p_payload, p_qos, p_retain = ps[0]
    assert p_topic == "CAST/P/mf/lab/test-pub"
    assert p_qos == 1 and p_retain is True
    assert p_payload["snap_interval_s"] == 60
    assert p_payload["crucible_cast_lib"].startswith("crucible-cast-circuitpython/")
    # §14.1: `_pub` is a reserved segment, not a device — MUST NOT be
    # listed in P.devices. Consumers subscribe to <pub>/_pub directly.
    assert set(p_payload["devices"]) == {
        "mf/lab/test-pub/sensor",
    }, p_payload["devices"]
    assert p_payload["host"] == "host-1"
    assert p_payload["app"] == "unit-test"
    assert p_payload["app_version"] == "0.0.1"
    assert p_payload["client_id"] == "crucible-cast-test-1"
    assert p_payload["batch_ms"] == 100
    assert "since" in p_payload
    assert_no_keys(p_payload, ("pub", "t"), "P")

    # ---- M ----
    # 2 device quantities + 6 self-monitoring + 3 device-liveness (_dev/*).
    assert len(ms) == 2 + 6 + 3, [t for t, *_ in ms]
    dev_live_paths = {
        "mf/lab/test-pub/sensor/_dev/online",
        "mf/lab/test-pub/sensor/_dev/last_seen",
        "mf/lab/test-pub/sensor/_dev/errors",
    }
    seen_dev_live = set()
    for topic, payload, qos, retain in ms:
        assert qos == 1 and retain is True, (topic, qos, retain)
        assert "path" in payload
        assert_no_keys(payload, ("pub", "q"), "M " + topic)
        # topic includes the quantity path
        assert topic == "CAST/M/" + payload["path"], topic
        if payload["path"].startswith("mf/lab/test-pub/_pub/"):
            assert "dev" not in payload, "self-mon M must not carry dev: %r" % payload
        else:
            assert payload.get("dev") == "mf/lab/test-pub/sensor", payload
            if payload["path"] in dev_live_paths:
                seen_dev_live.add(payload["path"])
    assert seen_dev_live == dev_live_paths, dev_live_paths - seen_dev_live

    # ---- D ----
    # Only the registered device; nothing for _pub.
    assert len(ds) == 1, [t for t, *_ in ds]
    d_topic, d_payload, d_qos, d_retain = ds[0]
    assert d_qos == 1 and d_retain is True
    assert d_topic == "CAST/D/mf/lab/test-pub/sensor"
    assert d_payload["path"] == "mf/lab/test-pub/sensor"
    assert d_payload["model"] == "Bosch BME688"
    assert d_payload["label"] == "Environmental sensor"
    assert d_payload["clock"] == "none"
    assert "since" in d_payload
    assert_no_keys(d_payload, ("pub", "dev", "interval_s"), "D")
    for topic, _, _, _ in ds:
        assert "/_pub" not in topic, "must not publish D for _pub: %r" % topic

    # ---- STATUS online: exactly {sv, state, t} (§9.2). ----
    assert len(ss) == 1
    s_topic, s_payload, s_qos, s_retain = ss[0]
    assert s_topic == "CAST/STATUS/mf/lab/test-pub"
    assert s_qos == 1 and s_retain is True
    assert set(s_payload.keys()) == {"sv", "state", "t"}, s_payload
    assert s_payload["state"] == "online"
    assert isinstance(s_payload["t"], (int, float))


def test_m_cumulative_flag():
    # §7.6, §14.1: cumulative counters MUST declare s: true.
    mock = MockMQTT()
    pub = make_publisher(mock, publish_v=False)
    pub.on_connect(snapshot_now=False)

    m_by_path = {p["path"]: p for _, p, _, _ in mock.by_stream("M")}
    for q in ("events_published", "batches_published",
              "events_dropped", "reconnects"):
        path = "mf/lab/test-pub/_pub/" + q
        assert m_by_path[path].get("s") is True, m_by_path[path]
    # Instantaneous _pub quantities have no `s`.
    for q in ("queue_depth", "last_snapshot_t"):
        path = "mf/lab/test-pub/_pub/" + q
        assert "s" not in m_by_path[path], m_by_path[path]
    # Device liveness: errors is cumulative, online/last_seen are not.
    assert m_by_path["mf/lab/test-pub/sensor/_dev/errors"].get("s") is True
    assert "s" not in m_by_path["mf/lab/test-pub/sensor/_dev/online"]
    assert "s" not in m_by_path["mf/lab/test-pub/sensor/_dev/last_seen"]


def test_m_ut_field_on_deadbanded_quantity():
    # §7.6: `ut` on M is the forced-emission bound when a deadband exists.
    mock = MockMQTT()
    pub = make_publisher(mock, publish_v=False)
    pub.on_connect(snapshot_now=False)
    m_by_path = {p["path"]: p for _, p, _, _ in mock.by_stream("M")}
    temp = m_by_path["mf/lab/test-pub/sensor/temperature"]
    assert temp.get("deadband") == 0.05
    assert temp.get("ut") == 60
    # No stale deadband_max_s.
    assert "deadband_max_s" not in temp, temp


def test_e_batch_shape_and_qos():
    mock = MockMQTT()
    pub = make_publisher(mock, publish_v=False)
    pub.setup_last_will()
    pub.on_connect(snapshot_now=False)
    mock.reset()

    pub.record("mf/lab/test-pub/sensor/temperature", 25.0, t=1001.0)
    pub.record("mf/lab/test-pub/sensor/humidity", 50.0, t=1001.0)
    pub.flush()

    es = mock.by_stream("E")
    assert len(es) == 1
    e_topic, e_payload, e_qos, e_retain = es[0]
    assert e_topic == "CAST/E/mf/lab/test-pub"
    assert e_qos == 1 and e_retain is False

    # Envelope keys are exactly {sv, seq, tsrc, snap, events} — no `pub`.
    assert set(e_payload.keys()) == {"sv", "seq", "tsrc", "snap", "events"}, \
        e_payload.keys()
    assert e_payload["sv"] == 1
    assert e_payload["seq"] == 1
    assert e_payload["snap"] is False

    events = e_payload["events"]
    assert len(events) == 2
    for ev in events:
        assert set(ev.keys()) - {"sid"} == {"t", "path", "v"}, ev
        assert_no_keys(ev, ("dev", "q", "pub"), "E event")
        assert ev["path"].startswith("mf/lab/test-pub/sensor/")


def test_snapshot_batch_shares_t_and_sid():
    mock = MockMQTT()
    pub = make_publisher(mock, publish_v=False)
    pub.setup_last_will()
    pub.on_connect(snapshot_now=False)
    # Seed some values so the snapshot has non-null samples.
    pub.record("mf/lab/test-pub/sensor/temperature", 25.0, t=1001.0)
    pub.record("mf/lab/test-pub/sensor/humidity", 50.0, t=1001.0)
    pub.flush()
    mock.reset()

    pub.snapshot()

    es = mock.by_stream("E")
    # snapshot() first flushes any pending queue (none here), then emits snap.
    snaps = [e for e in es if e[1].get("snap")]
    assert len(snaps) == 1, es
    _, payload, qos, retain = snaps[0]
    assert qos == 1 and retain is False
    events = payload["events"]
    ts = {ev["t"] for ev in events}
    sids = {ev["sid"] for ev in events}
    assert len(ts) == 1, ts
    assert len(sids) == 1, sids
    # All registered quantities (2 device + 6 self-mon) appear.
    paths = {ev["path"] for ev in events}
    assert paths == set(pub.quantities.keys()), (
        paths ^ set(pub.quantities.keys()))
    for ev in events:
        assert_no_keys(ev, ("dev", "q", "pub"), "snapshot event")


def test_v_qos_and_retain():
    # §6.2: V payload is a bare JSON scalar — no envelope, no `sv`,
    # no `t`. by_stream() still parses it because a JSON scalar is
    # valid JSON.
    mock = MockMQTT()
    pub = make_publisher(mock, publish_v=True)
    pub.setup_last_will()
    pub.on_connect(snapshot_now=False)
    mock.reset()

    pub.record("mf/lab/test-pub/sensor/temperature", 25.0, t=1001.0)

    vs = mock.by_stream("V")
    assert len(vs) == 1
    v_topic, v_payload, v_qos, v_retain = vs[0]
    assert v_topic == "CAST/V/mf/lab/test-pub/sensor/temperature"
    assert v_qos == 0 and v_retain is True
    assert v_payload == 25.0, v_payload
    # Raw payload bytes must be a bare scalar, not an object.
    raw = [m for t, m, _, _ in mock.publishes if t == v_topic][0]
    assert not raw.lstrip().startswith("{"), raw


def test_deadband_suppresses_small_change():
    mock = MockMQTT()
    pub = make_publisher(mock, publish_v=False)
    pub.setup_last_will()
    pub.on_connect(snapshot_now=False)

    # First record establishes baseline.
    assert pub.record("mf/lab/test-pub/sensor/temperature", 25.0, t=1001.0) is True
    # Under threshold (deadband=0.05, ut=60), soon after.
    assert pub.record("mf/lab/test-pub/sensor/temperature", 25.01, t=1002.0) is False
    # Above threshold.
    assert pub.record("mf/lab/test-pub/sensor/temperature", 25.10, t=1003.0) is True


def test_deadband_ut_forces_reemission():
    # §7.6: `ut` is the forced-emission bound when a deadband is set.
    mock = MockMQTT()
    pub = make_publisher(mock, publish_v=False)
    pub.setup_last_will()
    pub.on_connect(snapshot_now=False)

    assert pub.record("mf/lab/test-pub/sensor/temperature", 25.0, t=1000.0) is True
    # Still below deadband threshold but beyond ut=60 -> must emit.
    assert pub.record("mf/lab/test-pub/sensor/temperature", 25.01, t=1061.0) is True


def test_prefix_freedom_enforced():
    mock = MockMQTT()
    pub = crucible_cast.Publisher(
        mqtt_client=mock,
        pub_path="mf/lab/pf",
        tsrc="local",
        time_fn=lambda: 0.0,
    )
    pub.add_device(crucible_cast.Device(path="mf/lab/pf/dev", model="x"))
    pub.add_quantity(crucible_cast.Quantity(
        path="mf/lab/pf/dev/a", dev="mf/lab/pf/dev", dtype="float"))
    pub.add_quantity(crucible_cast.Quantity(
        path="mf/lab/pf/dev/a/b", dev="mf/lab/pf/dev", dtype="float"))
    try:
        pub._check_prefix_freedom()
    except ValueError:
        return
    raise AssertionError("prefix-freedom violation not detected")


def test_device_prefix_validation():
    try:
        crucible_cast.Quantity(
            path="mf/lab/x/sensor/temp",
            dev="mf/lab/other",
            dtype="float",
        )
    except ValueError:
        return
    raise AssertionError("mismatched dev/path prefix not rejected")


def test_shutdown_publishes_offline():
    mock = MockMQTT()
    pub = make_publisher(mock)
    pub.setup_last_will()
    pub.on_connect(snapshot_now=False)
    mock.reset()

    pub.shutdown()

    ss = mock.by_stream("STATUS")
    assert len(ss) == 1
    topic, payload, qos, retain = ss[0]
    assert topic == "CAST/STATUS/mf/lab/test-pub"
    assert qos == 1 and retain is True
    assert payload == {"sv": 1, "state": "offline"}

    # §6.5: every known quantity gets a zero-byte retained clear before
    # STATUS-offline. Empty payloads don't parse as JSON, so inspect
    # raw publishes rather than using by_stream("V").
    v_clears = [
        (t, m, q, r) for (t, m, q, r) in mock.publishes
        if t.startswith("CAST/V/")
    ]
    assert v_clears, "no V-clear publishes issued at shutdown"
    for t, m, q, r in v_clears:
        assert m == b"" or m == "", (t, repr(m))
        assert q == 1 and r is True, (t, q, r)
    cleared_paths = {t[len("CAST/V/"):] for t, *_ in v_clears}
    assert cleared_paths == set(pub.quantities.keys()), (
        cleared_paths ^ set(pub.quantities.keys())
    )

    # §9.1.4: P is also cleared with a zero-byte retained publish.
    p_clears = [
        (t, m, q, r) for (t, m, q, r) in mock.publishes
        if t.startswith("CAST/P/")
    ]
    assert len(p_clears) == 1, [t for t, *_ in p_clears]
    p_t, p_m, p_q, p_r = p_clears[0]
    assert p_t == "CAST/P/mf/lab/test-pub"
    assert p_m == b"" or p_m == "", repr(p_m)
    assert p_q == 1 and p_r is True


def test_selfmon_quantities_have_no_dev():
    mock = MockMQTT()
    pub = make_publisher(mock)
    pub.on_connect(snapshot_now=False)

    ms = mock.by_stream("M")
    selfmon = [p for _, p, _, _ in ms
               if p["path"].startswith("mf/lab/test-pub/_pub/")]
    assert len(selfmon) == 6, [p["path"] for p in selfmon]
    for m in selfmon:
        assert "dev" not in m, m


def test_per_event_tsrc_override():
    # §5.5, §5.7: per-event tsrc is optional and overrides the envelope's
    # batch-level tsrc. Bridges use this to propagate an originating
    # device's clock provenance through a bridge whose envelope tsrc is
    # `bridge`.
    mock = MockMQTT()
    pub = make_publisher(mock, publish_v=False)
    pub.setup_last_will()
    pub.on_connect(snapshot_now=False)
    mock.reset()

    pub.record("mf/lab/test-pub/sensor/temperature", 25.0, t=1001.0)
    pub.record("mf/lab/test-pub/sensor/humidity", 55.0, t=1001.0, tsrc="ntp")
    pub.flush()

    es = mock.by_stream("E")
    assert len(es) == 1
    events = es[0][1]["events"]
    by_path = {ev["path"]: ev for ev in events}
    # Envelope tsrc is still the publisher-wide default.
    assert es[0][1]["tsrc"] == "local"
    assert "tsrc" not in by_path["mf/lab/test-pub/sensor/temperature"]
    assert by_path["mf/lab/test-pub/sensor/humidity"]["tsrc"] == "ntp"


def test_device_liveness_api():
    # §14.2: the note_device_seen / note_device_error / set_device_online
    # helpers publish events on the _dev/* quantities and update state.
    mock = MockMQTT()
    pub = make_publisher(mock, publish_v=False)
    pub.setup_last_will()
    pub.on_connect(snapshot_now=False)
    mock.reset()

    dev = "mf/lab/test-pub/sensor"
    pub.note_device_seen(dev, t=1100.0)
    pub.note_device_error(dev, t=1101.0)
    pub.note_device_error(dev, t=1102.0)
    pub.set_device_online(dev, False, t=1103.0)
    pub.flush()

    es = mock.by_stream("E")
    assert len(es) == 1
    events = es[0][1]["events"]
    # last_seen(1100) + errors(1101, 1102) + online(1103 -> false) = 4
    assert len(events) == 4, [ev["path"] for ev in events]

    by_time = {ev["t"]: ev for ev in events}
    assert by_time[1100.0]["path"] == dev + "/_dev/last_seen"
    assert by_time[1100.0]["v"] == 1100.0
    # errors is int and cumulative -> values 1 and 2.
    err_evs = [ev for ev in events if ev["path"] == dev + "/_dev/errors"]
    assert [ev["v"] for ev in err_evs] == [1, 2]
    off_ev = by_time[1103.0]
    assert off_ev["path"] == dev + "/_dev/online" and off_ev["vb"] is False

    # Idempotent set_device_online: same value -> no publish.
    mock.reset()
    pub.set_device_online(dev, False, t=1104.0)
    pub.flush()
    assert not mock.by_stream("E"), "set_device_online must be idempotent"


def test_sample_snapshot_atomicity():
    mock = MockMQTT()
    pub = make_publisher(mock, publish_v=False)
    pub.setup_last_will()
    pub.on_connect(snapshot_now=False)
    mock.reset()

    pub.sample({
        "mf/lab/test-pub/sensor/temperature": 30.0,
        "mf/lab/test-pub/sensor/humidity": 40.0,
    }, t=1010.0)
    pub.flush()

    es = mock.by_stream("E")
    assert len(es) == 1
    events = es[0][1]["events"]
    assert len(events) == 2
    ts = {ev["t"] for ev in events}
    sids = {ev["sid"] for ev in events}
    assert ts == {1010.0}
    assert len(sids) == 1


def main():
    tests = [
        test_lastwill_payload_and_shape,
        test_on_connect_publishes_p_m_d_status,
        test_m_cumulative_flag,
        test_m_ut_field_on_deadbanded_quantity,
        test_e_batch_shape_and_qos,
        test_snapshot_batch_shares_t_and_sid,
        test_v_qos_and_retain,
        test_deadband_suppresses_small_change,
        test_deadband_ut_forces_reemission,
        test_prefix_freedom_enforced,
        test_device_prefix_validation,
        test_shutdown_publishes_offline,
        test_selfmon_quantities_have_no_dev,
        test_per_event_tsrc_override,
        test_device_liveness_api,
        test_sample_snapshot_atomicity,
    ]
    failed = 0
    for t in tests:
        try:
            t()
        except AssertionError as e:
            failed += 1
            print("FAIL", t.__name__, "-", e)
        except Exception as e:
            failed += 1
            print("ERROR", t.__name__, "-", type(e).__name__, e)
        else:
            print("ok  ", t.__name__)
    if failed:
        print("%d tests failed" % failed)
        sys.exit(1)
    print("all tests passed")


if __name__ == "__main__":
    main()
