# Crucible CAST v1.0 publisher for CircuitPython.
#
# Implements the mandatory publisher surface of crucible-cast-spec.md:
#   - §3 topic construction and validation, structural hierarchy
#   - §4 payload conventions (typed value fields, UTF-8 JSON, sv)
#   - §5 E stream: batched events with seq/tsrc/snap, per-sample sid,
#         per-sample deadband, per-event tsrc override
#   - §6 V stream: retained, coalesced, QoS 0, bare-scalar payload
#   - §7 M stream: quantity metadata, retained, QoS 1, incl. ut/s
#   - §8 D stream: device metadata, retained, QoS 1, incl. label/clock
#   - §9.1 P stream: publisher description, retained, QoS 1
#   - §9.2 STATUS stream: online/offline liveness with last-will
#   - §14.1 publisher self-monitoring under <pub>/_pub
#   - §14.2 device liveness under <dev>/_dev for every declared device
#
# Not implemented: §10 FILE, §11 CMD (reserved).

import time
import json

SCHEMA_VERSION = 1

_SEG_CHARS = set(
    "abcdefghijklmnopqrstuvwxyz"
    "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
    "0123456789_.-"
)


def _validate_path(path):
    # §3.3, §3.1: no leading slash, non-empty segments, restricted charset.
    if not path:
        raise ValueError("empty path")
    if path.startswith("/"):
        raise ValueError("path must not start with '/'")
    for seg in path.split("/"):
        if not seg:
            raise ValueError("empty segment in %r" % path)
        for c in seg:
            if c not in _SEG_CHARS:
                raise ValueError("invalid char %r in segment %r" % (c, seg))


class Quantity:
    def __init__(self, path, dtype, dev=None, unit=None, label=None, ro=True,
                 standard_name=None, vmin=None, vmax=None,
                 deadband=None, ut=None, s=False, cal=None):
        _validate_path(path)
        if dev is not None:
            _validate_path(dev)
            if not path.startswith(dev + "/"):
                raise ValueError(
                    "device path %r must be a proper prefix of quantity path %r"
                    % (dev, path))
        if dtype not in ("float", "int", "bool", "str", "bytes"):
            raise ValueError("invalid dtype %r" % dtype)
        self.path = path
        self.dev = dev
        self.dtype = dtype
        self.unit = unit
        self.label = label
        self.ro = ro
        self.standard_name = standard_name
        self.vmin = vmin
        self.vmax = vmax
        self.deadband = deadband
        # §7.6: `ut` is the forced-emission bound when a deadband is set, and
        # the nominal sampling interval otherwise. Replaces the earlier
        # per-device `interval_s` and per-quantity `deadband_max_s`.
        self.ut = ut
        # §7.6: `s: true` marks cumulative counters so consumers compute rates
        # by monotonic-difference rather than LOCF. Absence means instantaneous.
        self.s = bool(s)
        # §7.6: per-channel calibration record; opaque to this library.
        self.cal = cal
        # State used for deadband evaluation and for snapshots.
        self._last_value = None
        self._last_emit_t = 0.0
        self._current_value = None
        self._current_null = True

    def metadata(self, since):
        m = {
            "sv": SCHEMA_VERSION,
            "path": self.path,
            "dtype": self.dtype,
            "ro": self.ro,
            "since": since,
        }
        if self.dev is not None:
            m["dev"] = self.dev
        if self.unit is not None:
            m["unit"] = self.unit
        if self.label is not None:
            m["label"] = self.label
        if self.standard_name is not None:
            m["standard_name"] = self.standard_name
        if self.vmin is not None:
            m["vmin"] = self.vmin
        if self.vmax is not None:
            m["vmax"] = self.vmax
        if self.deadband is not None:
            m["deadband"] = self.deadband
        if self.ut is not None:
            m["ut"] = self.ut
        if self.s:
            m["s"] = True
        if self.cal is not None:
            m["cal"] = self.cal
        return m

    def value_field(self, value):
        # §4.3: one of v / vb / vs / vd; §4.4: coerce to declared dtype.
        if self.dtype == "bool":
            return "vb", bool(value)
        if self.dtype == "str":
            return "vs", str(value)
        if self.dtype == "bytes":
            return "vd", value
        if self.dtype == "int":
            return "v", int(value)
        return "v", float(value)


class Device:
    def __init__(self, path, model, label=None, serial=None, fw=None,
                 location=None, clock=None, cal_date=None, cal_ref=None):
        _validate_path(path)
        if clock is not None and clock not in ("ntp", "ptp", "rtc", "none"):
            raise ValueError("invalid clock %r" % clock)
        self.path = path
        self.model = model
        self.label = label
        self.serial = serial
        self.fw = fw
        self.location = location
        # §8.3: device's nominal timekeeping capability. Static, distinct
        # from the observed `tsrc` (§5.7) that a bridge would stamp per event.
        self.clock = clock
        self.cal_date = cal_date
        self.cal_ref = cal_ref

    def metadata(self, since):
        d = {
            "sv": SCHEMA_VERSION,
            "path": self.path,
            "model": self.model,
            "since": since,
        }
        if self.label is not None:
            d["label"] = self.label
        if self.serial is not None:
            d["serial"] = self.serial
        if self.fw is not None:
            d["fw"] = self.fw
        if self.location is not None:
            d["location"] = self.location
        if self.clock is not None:
            d["clock"] = self.clock
        if self.cal_date is not None:
            d["cal_date"] = self.cal_date
        if self.cal_ref is not None:
            d["cal_ref"] = self.cal_ref
        return d


class Publisher:
    def __init__(self, mqtt_client, pub_path,
                 host=None, app=None, app_version=None,
                 tsrc="local", snap_interval_s=60, batch_ms=None,
                 client_id=None,
                 crucible_cast_lib="crucible-cast-circuitpython/0.1",
                 time_fn=None, publish_v=True, max_queue=200):
        _validate_path(pub_path)
        if tsrc not in ("ntp", "ptp", "local", "none", "bridge"):
            raise ValueError("invalid tsrc %r" % tsrc)
        self.client = mqtt_client
        self.pub = pub_path
        self.host = host
        self.app = app
        self.app_version = app_version
        self.tsrc = tsrc
        self.snap_interval_s = snap_interval_s
        self.batch_ms = batch_ms
        self.client_id = client_id
        self.crucible_cast_lib = crucible_cast_lib
        self.publish_v = publish_v
        self.max_queue = max_queue
        self.time_fn = time_fn if time_fn is not None else time.time

        self.devices = {}      # dev_path -> Device
        self.quantities = {}   # full quantity path -> Quantity
        # §14.2 per-device liveness state. Keyed by device path; values are
        # the running (online, last_seen, errors) triple. The corresponding
        # `_dev/*` quantities under that device path are registered in
        # add_device() and updated via note_device_seen/error/set_online.
        self._dev_live = {}
        self._pending = []     # queued event dicts, drained by flush()
        self._seq = 0
        self._sid = 0
        self._last_snapshot_t = 0.0

        # §14 self-monitoring counters
        self._events_published = 0
        self._batches_published = 0
        self._events_dropped = 0
        self._reconnects = 0

        self._status_topic = "CAST/STATUS/" + pub_path
        self._e_topic = "CAST/E/" + pub_path

        self._register_self_monitoring()

    # ---- registration ----

    def add_device(self, device):
        # §3.5: device paths MUST have the publisher path as a proper prefix.
        if not device.path.startswith(self.pub + "/"):
            raise ValueError(
                "device path %r must have publisher path %r as a proper prefix"
                % (device.path, self.pub))
        self.devices[device.path] = device
        self._register_device_liveness(device.path)

    def add_quantity(self, quantity):
        # §3.5: quantity paths MUST have the publisher path as a proper prefix.
        if not quantity.path.startswith(self.pub + "/"):
            raise ValueError(
                "quantity path %r must have publisher path %r as a proper prefix"
                % (quantity.path, self.pub))
        self.quantities[quantity.path] = quantity

    def _register_self_monitoring(self):
        # §14.1: publisher self-monitoring lives under the path prefix
        # <pub>/_pub. `_pub` is a reserved path segment, not a device: no D
        # message is published for it, and the M messages for these quantities
        # carry no `dev` field. Cumulative counters MUST declare s: true so
        # consumers computing rates use monotonic-difference (§7.6).
        prefix = self.pub + "/_pub"
        cumulative = [
            ("events_published", "Events published (cumulative)"),
            ("batches_published", "Batches published (cumulative)"),
            ("events_dropped", "Events dropped (queue overflow)"),
            ("reconnects", "MQTT reconnect count"),
        ]
        for q, label in cumulative:
            self.add_quantity(Quantity(
                path=prefix + "/" + q, dtype="int", unit="1",
                label=label, ro=True, s=True,
            ))
        # queue_depth is instantaneous, not cumulative.
        self.add_quantity(Quantity(
            path=prefix + "/queue_depth", dtype="int", unit="1",
            label="Current outbound queue depth", ro=True,
        ))
        self.add_quantity(Quantity(
            path=prefix + "/last_snapshot_t", dtype="float", unit="s",
            label="Timestamp of most recent snapshot", ro=True,
        ))

    def _register_device_liveness(self, dev_path):
        # §14.2: for every device the publisher reports for, publish liveness
        # under <dev>/_dev as ordinary device quantities. Bridge failure vs
        # single-sensor failure is the primary consumer of this signal.
        prefix = dev_path + "/_dev"
        self.add_quantity(Quantity(
            path=prefix + "/online", dev=dev_path, dtype="bool", unit="1",
            label="Device online", ro=True,
        ))
        self.add_quantity(Quantity(
            path=prefix + "/last_seen", dev=dev_path, dtype="float", unit="s",
            label="Last successful device communication", ro=True,
        ))
        self.add_quantity(Quantity(
            path=prefix + "/errors", dev=dev_path, dtype="int", unit="1",
            label="Device communication errors (cumulative)", ro=True, s=True,
        ))
        # Seed liveness state. `online=True` on registration reflects the
        # publisher's intent to report for this device; the caller updates
        # via set_device_online() when the device is confirmed unreachable.
        self._dev_live[dev_path] = {
            "online": True, "last_seen": None, "errors": 0,
        }
        # Prime `_current_value` on the online quantity so the first snapshot
        # carries a non-null value even before any note_device_seen call.
        online_q = self.quantities[prefix + "/online"]
        online_q._current_value = True
        online_q._current_null = False
        errors_q = self.quantities[prefix + "/errors"]
        errors_q._current_value = 0
        errors_q._current_null = False

    # ---- helpers ----

    def _now(self):
        return float(self.time_fn())

    def _dump(self, obj):
        # §4.1: compact UTF-8 JSON.
        return json.dumps(obj, separators=(",", ":"))

    def _check_prefix_freedom(self):
        # §3.4: no quantity path may be a proper prefix of another.
        paths = sorted(self.quantities.keys())
        for i in range(len(paths) - 1):
            if paths[i + 1].startswith(paths[i] + "/"):
                raise ValueError(
                    "quantity path %r is a proper prefix of %r"
                    % (paths[i], paths[i + 1]))

    # ---- connection lifecycle ----

    def setup_last_will(self):
        # §9.3: must be registered before connecting. Payload carries no `pub`
        # since the topic already identifies the publisher.
        offline = self._dump({
            "sv": SCHEMA_VERSION, "state": "offline",
        })
        self.client.will_set(
            topic=self._status_topic, msg=offline, qos=1, retain=True,
        )

    def on_connect(self, snapshot_now=True):
        # §9.1.4: P before any E/M/D/STATUS. §7.6, §8.5, §9.2.4: M and D
        # before STATUS online. §5.8: snapshot on (re)connection.
        self._check_prefix_freedom()
        now = self._now()

        self._publish_p(now)

        for path, qty in self.quantities.items():
            self.client.publish(
                topic="CAST/M/" + path,
                msg=self._dump(qty.metadata(now)),
                qos=1, retain=True,
            )
        for path, dev in self.devices.items():
            self.client.publish(
                topic="CAST/D/" + path,
                msg=self._dump(dev.metadata(now)),
                qos=1, retain=True,
            )
        self._publish_status_online(now)

        if snapshot_now:
            self._sample_self_monitoring()
            self.snapshot()

    def _publish_p(self, now):
        # §9.1: publisher description. Retained, QoS 1. Devices list is
        # authoritative for publisher-device binding and lists real devices
        # only — `<pub>/_pub` (§14.1) is a well-known path, not a device,
        # so consumers subscribe to it directly rather than discovering it
        # via P. The topic identifies the publisher; no `pub` in the payload
        # (§3.5).
        p = {
            "sv": SCHEMA_VERSION,
            "since": now,
            "snap_interval_s": self.snap_interval_s,
            "crucible_cast_lib": self.crucible_cast_lib,
            "devices": list(self.devices.keys()),
        }
        if self.host is not None:
            p["host"] = self.host
        if self.app is not None:
            p["app"] = self.app
        if self.app_version is not None:
            p["app_version"] = self.app_version
        if self.client_id is not None:
            p["client_id"] = self.client_id
        if self.batch_ms is not None:
            p["batch_ms"] = self.batch_ms
        self.client.publish(
            topic="CAST/P/" + self.pub, msg=self._dump(p),
            qos=1, retain=True,
        )

    def _publish_status_online(self, now):
        # §9.2: only what the last-will mechanism forces STATUS to carry —
        # state and its observation timestamp. Anything else lives on P (§9.1).
        status = {
            "sv": SCHEMA_VERSION,
            "state": "online",
            "t": now,
        }
        self.client.publish(
            topic=self._status_topic, msg=self._dump(status),
            qos=1, retain=True,
        )

    def shutdown(self):
        # §6.5 SHOULD: clear retained V on orderly shutdown so subscribers
        # connecting later don't see stale values. Zero-byte retained
        # publish; if a topic had no retention this is a cheap no-op on
        # the broker. Best-effort — must not block STATUS-offline below.
        for path in list(self.quantities.keys()):
            try:
                self.client.publish(
                    topic="CAST/V/" + path,
                    msg=b"", qos=1, retain=True,
                )
            except Exception:
                pass

        # §9.1.4 SHOULD: clear retained P on orderly shutdown for the same
        # reason. STATUS-offline still marks liveness explicitly below.
        try:
            self.client.publish(
                topic="CAST/P/" + self.pub,
                msg=b"", qos=1, retain=True,
            )
        except Exception:
            pass

        # §9.2.4: orderly-shutdown offline publish.
        offline = self._dump({
            "sv": SCHEMA_VERSION, "state": "offline",
        })
        try:
            self.client.publish(
                topic=self._status_topic, msg=offline, qos=1, retain=True,
            )
        except Exception:
            pass

    def note_reconnect(self):
        self._reconnects += 1

    # ---- event recording ----

    def _should_emit(self, qty, value, t):
        if qty.deadband is None or qty._last_value is None:
            return True
        try:
            delta = abs(float(value) - float(qty._last_value))
        except (TypeError, ValueError):
            return True
        if delta >= qty.deadband:
            return True
        # §7.6: with a deadband, `ut` is the forced-emission bound — re-emit
        # at least this often even if unchanged.
        ut = qty.ut
        if ut is not None and (t - qty._last_emit_t) >= ut:
            return True
        return False

    def _emit(self, qty, value, t, sid, is_null, tsrc=None):
        ev = {"t": t, "path": qty.path}
        if is_null:
            ev["null"] = True
        else:
            field, coerced = qty.value_field(value)
            ev[field] = coerced
        if sid is not None:
            ev["sid"] = sid
        # §5.5, §5.7: per-event tsrc overrides the envelope's batch-level
        # tsrc. Bridges use this to propagate an originating device's clock
        # provenance through a bridge whose envelope tsrc is `bridge`.
        if tsrc is not None:
            if tsrc not in ("ntp", "ptp", "local", "none", "bridge"):
                raise ValueError("invalid tsrc %r" % tsrc)
            ev["tsrc"] = tsrc

        if is_null:
            qty._current_null = True
            qty._current_value = None
        else:
            qty._current_null = False
            qty._current_value = value
            qty._last_value = value
        qty._last_emit_t = t

        if len(self._pending) >= self.max_queue:
            # §5.11: overflow must be counted and reported as a quantity.
            self._events_dropped += 1
            return False
        self._pending.append(ev)

        if self.publish_v:
            self._publish_v(qty, ev)
        return True

    def record(self, path, value, t=None, sid=None, is_null=False, tsrc=None):
        qty = self.quantities.get(path)
        if qty is None:
            raise KeyError("unknown quantity %r" % path)
        if t is None:
            t = self._now()
        if not is_null and not self._should_emit(qty, value, t):
            return False
        return self._emit(qty, value, t, sid, is_null, tsrc=tsrc)

    def sample(self, values, t=None, tsrc=None):
        # §5.9: atomic multi-channel sample. All events share t and sid;
        # deadband is evaluated per sample, not per channel. A `tsrc`
        # override applies uniformly to every event in the sample.
        if t is None:
            t = self._now()
        self._sid += 1
        sid = self._sid

        emit = False
        for path, value in values.items():
            qty = self.quantities.get(path)
            if qty is None:
                raise KeyError("unknown quantity %r" % path)
            if value is None or self._should_emit(qty, value, t):
                emit = True
                break
        if not emit:
            return False

        for path, value in values.items():
            qty = self.quantities[path]
            self._emit(qty, value, t, sid,
                       is_null=(value is None), tsrc=tsrc)
        return True

    # ---- device liveness (§14.2) ----

    def note_device_seen(self, dev_path, t=None):
        """Publish an `_dev/last_seen` event and mark the device online."""
        state = self._dev_live.get(dev_path)
        if state is None:
            raise KeyError("unknown device %r" % dev_path)
        if t is None:
            t = self._now()
        state["last_seen"] = t
        # Also flip online -> True if we had marked it offline.
        was_online = state["online"]
        state["online"] = True
        self.record(dev_path + "/_dev/last_seen", t, t=t)
        if not was_online:
            self.record(dev_path + "/_dev/online", True, t=t)

    def note_device_error(self, dev_path, t=None):
        """Increment `_dev/errors` and publish the new cumulative count."""
        state = self._dev_live.get(dev_path)
        if state is None:
            raise KeyError("unknown device %r" % dev_path)
        if t is None:
            t = self._now()
        state["errors"] += 1
        self.record(dev_path + "/_dev/errors", state["errors"], t=t)

    def set_device_online(self, dev_path, ok, t=None):
        """Update `_dev/online` when device reachability changes."""
        state = self._dev_live.get(dev_path)
        if state is None:
            raise KeyError("unknown device %r" % dev_path)
        if state["online"] == ok:
            return
        if t is None:
            t = self._now()
        state["online"] = ok
        self.record(dev_path + "/_dev/online", ok, t=t)

    # ---- V stream ----

    def _publish_v(self, qty, ev):
        # §6.2: payload is a bare JSON scalar (or `null`) — no envelope,
        # no timestamp, no `sv`. The topic identifies the quantity; its
        # type is declared in M (§7).
        if ev.get("null"):
            payload = "null"
        else:
            payload = None
            for f in ("v", "vb", "vs", "vd"):
                if f in ev:
                    payload = self._dump(ev[f])
                    break
            if payload is None:
                return
        # §6.3: V is lossy; failures here must not affect E.
        try:
            self.client.publish(
                topic="CAST/V/" + qty.path,
                msg=payload, qos=0, retain=True,
            )
        except Exception:
            pass

    # ---- flushing and snapshots ----

    def flush(self, snap=False):
        if not self._pending:
            return
        self._seq += 1
        batch = {
            "sv": SCHEMA_VERSION,
            "seq": self._seq,
            "tsrc": self.tsrc,
            "snap": bool(snap),
            "events": self._pending,
        }
        try:
            self.client.publish(
                topic=self._e_topic, msg=self._dump(batch),
                qos=1, retain=False,
            )
        except Exception:
            # Preserve gap-detection semantics: roll back seq so the next
            # successful batch is contiguous, and keep the pending list.
            self._seq -= 1
            raise
        self._batches_published += 1
        self._events_published += len(self._pending)
        self._pending = []

    def snapshot(self):
        # §5.8: full snapshot of every quantity's current value in a single
        # E batch with snap=true.
        t = self._now()
        self._sid += 1
        sid = self._sid

        # Ship anything already queued as a non-snapshot batch first so
        # that snapshot semantics are not mixed with change deltas.
        self.flush(snap=False)

        for path, qty in self.quantities.items():
            ev = {"t": t, "path": qty.path, "sid": sid}
            if qty._current_null or qty._current_value is None:
                ev["null"] = True
            else:
                field, coerced = qty.value_field(qty._current_value)
                ev[field] = coerced
            self._pending.append(ev)
            if self.publish_v:
                self._publish_v(qty, ev)

        self.flush(snap=True)
        self._last_snapshot_t = t

    def _sample_self_monitoring(self):
        prefix = self.pub + "/_pub"
        t = self._now()
        self._sid += 1
        sid = self._sid
        pairs = (
            ("events_published", self._events_published),
            ("batches_published", self._batches_published),
            ("events_dropped", self._events_dropped),
            ("queue_depth", len(self._pending)),
            ("reconnects", self._reconnects),
            ("last_snapshot_t", self._last_snapshot_t),
        )
        for q, v in pairs:
            qty = self.quantities[prefix + "/" + q]
            self._emit(qty, v, t, sid, is_null=False)

    def tick(self, now=None):
        # Convenience helper for a simple polling loop: flush pending events
        # and emit a snapshot when the interval has elapsed.
        if now is None:
            now = self._now()
        if self._pending:
            self.flush()
        if (now - self._last_snapshot_t) >= self.snap_interval_s:
            self._sample_self_monitoring()
            self.snapshot()
