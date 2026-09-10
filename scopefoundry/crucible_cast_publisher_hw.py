"""
Crucible CAST v1.0 publisher as a ScopeFoundry HardwareComponent.

Toggle the ``connected`` LQ (the standard ScopeFoundry checkbox) to open the
MQTT connection. Once connected, every LoggedQuantity in the app is exported
as a CAST quantity: each LQCollection becomes a CAST device
(``app.settings`` -> ``<pub>/app``, ``hw/foo`` -> ``<pub>/hw/foo``,
``mm/bar`` -> ``<pub>/mm/bar``). LQ value changes are batched into E events
at ``batch_period_ms``; retained V snapshots update as each LQ changes; a
full snapshot (§5.8) is emitted on (re)connect and every ``snap_interval_s``.

Per CAST §3.5 and §5.5, each E event carries a single ``path`` (no
publisher or device fields); the publisher path is carried by the topic and
the enclosing device is derivable from the retained ``D`` stream.

Publisher self-monitoring quantities (§14.1) live under the path prefix
``<pub>/_pub``. ``_pub`` is a reserved segment, not a device: no ``D``
message is published for it and its ``M`` messages carry no ``dev`` field.
Device liveness quantities (§14.2) live under ``<dev>/_dev`` for every
registered device and do carry a ``dev`` field.

Per-LQ CAST policy can be set as attributes on any LoggedQuantity:

- ``lq.crucible_cast_skip = True`` — exclude this LQ from publication
- ``lq.crucible_cast_standard_name = "crucible_cast:foo"`` — controlled-vocabulary name
- ``lq.crucible_cast_deadband = 0.05`` — suppression threshold (in LQ's units)
- ``lq.crucible_cast_ut = 60`` — upper time (§7.6): forced-emission interval
  when a deadband is set; nominal sampling interval otherwise
- ``lq.crucible_cast_ut_agg = "mean"`` — on ut-triggered heartbeat emits,
  publish the arithmetic mean of samples accumulated since the last emit
  instead of the raw current sample. Only meaningful with a deadband set —
  without one every sample is emitted directly and there is nothing to
  aggregate. Deadband-exceedance emits still carry the raw outlier.
"""

import fnmatch
import gzip
import json
import os
import queue
import re
import shutil
import socket
import threading
import time

from dotenv import load_dotenv
from qtpy import QtCore
import paho.mqtt.client as mqtt

from ScopeFoundry.hardware import HardwareComponent, HardwareQObject

# Load .env once at import so string LQs can be resolved via the "${VAR}"
# indirection below without the user having to call load_dotenv themselves.
load_dotenv()

# Matches "$$" (escape for a literal "$") or "${VAR}" (env-var expansion).
# Shell-style names only: [A-Za-z_][A-Za-z0-9_]*.
_ENV_REF = re.compile(r"\$(\$|\{([A-Za-z_][A-Za-z0-9_]*)\})")


def _resolve_env(value):
    """Expand ``${VAR}`` references in a string against the process environment.

    Enables secrets (broker URLs, passwords, tokens) to live in ``.env``
    rather than the ScopeFoundry ``.ini`` file, which is world-readable in
    typical lab setups. Substitution happens anywhere in the string, so
    templates like ``mqtt://${MQTT_USER}:${MQTT_PASS}@${MQTT_HOST}`` work.
    Use ``$$`` to embed a literal ``$`` (so ``$${FOO}`` yields ``${FOO}``).

    Raises ``KeyError`` if a referenced variable is unset — better a loud
    connect-time failure than a silent auth attempt with an empty password.
    Non-strings pass through unchanged.
    """
    if not isinstance(value, str):
        return value

    def _sub(m):
        if m.group(1) == "$":
            return "$"
        var = m.group(2)
        try:
            return os.environ[var]
        except KeyError:
            raise KeyError(
                f"environment variable {var!r} referenced by an LQ is not set "
                f"(check .env or the process environment)"
            )

    return _ENV_REF.sub(_sub, value)


SCHEMA_VERSION = 1
CRUCIBLE_CAST_LIB = "crucible-cast-scopefoundry/0.1"

# §3.3 allowed segment charset
_SEG_CHARS = frozenset(
    "abcdefghijklmnopqrstuvwxyz"
    "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
    "0123456789_.-"
)

# ScopeFoundry LQ default vmin/vmax that we treat as "unset" for metadata.
_LQ_DEFAULT_LIMIT = 1e11

_DTYPE_MAP = {float: "float", int: "int", bool: "bool", str: "str"}


def _sanitize_segment(name):
    out = "".join(c if c in _SEG_CHARS else "_" for c in name)
    return out or "_"


def _sanitize_path(path):
    return "/".join(_sanitize_segment(seg) for seg in path.split("/") if seg)


def _classify_lq(lq):
    """CAST dtype string for an LQ, or None to skip."""
    if getattr(lq, "is_array", False):
        return None
    dt = lq.dtype
    if dt == "file":
        return "str"
    return _DTYPE_MAP.get(dt)


class _CrucibleCastHWQObject(HardwareQObject):
    """
    Extends the standard per-HW HardwareQObject with signals we emit from
    paho's network thread. Because this QObject lives on the Qt main thread
    (created during HardwareComponent.__init__), Qt marshals these signal
    invocations back to the main thread via auto/queued connection.
    """

    connected_ready = QtCore.Signal()
    disconnected = QtCore.Signal(int)


class CrucibleCastPublisherHW(HardwareComponent):

    name = "crucible_cast_publisher"

    def __init__(self, app, debug=False, name=None):
        super().__init__(app=app, debug=debug, name=name)
        # Replace the default HardwareQObject with our extended one so we can
        # emit connected_ready/disconnected from paho's network thread. The
        # base class already wired connection_succeeded/failed to the old
        # instance; re-wire those against the new one so hardware.py's
        # lifecycle continues to work.
        self.q_object = _CrucibleCastHWQObject()
        self.connection_succeeded = self.q_object.connection_succeeded
        self.connection_failed = self.q_object.connection_failed
        self.q_object.connection_succeeded.connect(self.on_connection_succeeded)
        self.q_object.connection_failed.connect(self.on_connection_failed)
        self.q_object.connected_ready.connect(self._on_broker_connected)
        self.q_object.disconnected.connect(self._on_broker_disconnected)

    # ------------------------------------------------------------------
    # ScopeFoundry lifecycle
    # ------------------------------------------------------------------

    def setup(self):
        S = self.settings

        # MQTT connection. Any of the string fields may contain ${VAR}
        # references, which are expanded from the process environment
        # (loaded from .env at import). Use $$ for a literal $. This keeps
        # passwords out of the ScopeFoundry .ini file.
        # Non-string LQs can't use ${VAR} expansion, so seed their initials
        # from the environment directly (via .env loaded at import). Empty
        # or unset falls back to the hardcoded default.
        _port_env = os.environ.get("MQTT_PORT", "").strip()
        _tls_env = os.environ.get("MQTT_TLS", "").strip().lower()
        S.New("mqtt_broker", dtype=str, initial="${MQTT_BROKER}",
              description="Broker host; supports ${VAR} env expansion")
        S.New("mqtt_port", dtype=int,
              initial=int(_port_env) if _port_env else 1883,
              vmin=1, vmax=65535)
        S.New("mqtt_username", dtype=str, initial="${MQTT_USER}",
              description="Broker username; supports ${VAR} env expansion")
        S.New("mqtt_password", dtype=str, initial="${MQTT_PASS}",
              description="Broker password; supports ${VAR} env expansion")
        S.New("mqtt_tls", dtype=bool,
              initial=(_tls_env in ("1", "true", "yes", "on")))
        S.New("mqtt_keepalive_s", dtype=int, initial=30, vmin=5, vmax=3600)

        # CAST identity and policy
        S.New("pub_path", dtype=str, initial=f"mf/lab/{self.app.name}/sf",
              description="CAST publisher path (§3)")
        S.New("client_id", dtype=str, initial="",
              description="MQTT client id (blank = auto from pub_path)")
        S.New("tsrc", dtype=str, initial="ntp",
              choices=[("ntp", "ntp"), ("ptp", "ptp"),
                       ("local", "local"), ("none", "none")],
              description="Clock provenance per §5.7")
        # §7.5: UCUM is the fixed convention. No unit_convention LQ.
        S.New("snap_interval_s", dtype=float, initial=60.0, unit="s", vmin=1.0)
        S.New("batch_period_ms", dtype=int, initial=100, unit="ms",
              vmin=10, vmax=5000)
        S.New("publish_v", dtype=bool, initial=True,
              description="Also publish retained V (§6). Disable for pure event archival.")
        S.New("max_queue", dtype=int, initial=10_000, vmin=100,
              description="Outbound event queue depth before dropping (§5.11)")

        # Optional local disk logging. Two files per connect() session:
        #   <stem>.events.jsonl — raw E-batch payloads (byte-identical to
        #     MQTT), one JSON batch per line. Replayable through the same
        #     parser that consumes live CAST/E/... traffic.
        #   <stem>.meta.jsonl — enveloped P/M/D/STATUS records
        #     ({t, topic, retain, payload}). Includes repeat blocks on
        #     mid-session paho auto-reconnect. V is never logged (redundant
        #     with E).
        S.New("log_to_disk", dtype=bool, initial=False,
              description="Tee published records to per-session JSONL files")
        S.New("log_dir", dtype=str, initial="cast_logs",
              description="Directory for per-session log files (created if missing)")
        S.New("log_gzip_on_disconnect", dtype=bool, initial=False,
              description="Compress the .events.jsonl file to .events.jsonl.gz on disconnect")

        # LQ discovery scope
        S.New("include_app", dtype=bool, initial=True)
        S.New("include_hardware", dtype=bool, initial=True)
        S.New("include_measurements", dtype=bool, initial=True)
        S.New("lq_include_pattern", dtype=str, initial="*",
              description="Comma-separated fnmatch patterns on full quantity path")
        S.New("lq_exclude_pattern", dtype=str, initial="",
              description="Comma-separated fnmatch patterns on full quantity path")

        # Read-only stats (also republished as §14 self-monitoring quantities)
        S.New("mqtt_state", dtype=str, initial="disconnected", ro=True)
        S.New("stat_events_published", dtype=int, initial=0, ro=True)
        S.New("stat_batches_published", dtype=int, initial=0, ro=True)
        S.New("stat_events_dropped", dtype=int, initial=0, ro=True)
        S.New("stat_queue_depth", dtype=int, initial=0, ro=True)
        S.New("stat_reconnects", dtype=int, initial=0, ro=True)
        S.New("stat_last_snapshot_t", dtype=float, initial=0.0, ro=True)

        # Runtime state (populated by connect()). Cross-thread dispatch is
        # via self.q_object (see __init__).
        self._client = None
        self._pub = ""
        self._status_topic = ""
        self._p_topic = ""
        self._e_topic = ""
        self._devices = {}          # dev_path -> {'model', 'container'}
        self._quantities = {}       # qty_path -> descriptor dict
        # §14.2: per-device liveness state. Keyed by device path; keeps
        # the running (online, last_seen, errors) triple. The corresponding
        # `_dev/*` quantities under that device path are registered in
        # _register_device_liveness() and updated via note_device_seen etc.
        self._devices_live = {}
        self._pending = []
        self._pending_lock = threading.Lock()
        self._seq = 0
        self._sid = 0
        self._last_snapshot_t = 0.0
        self._events_published = 0
        self._batches_published = 0
        self._events_dropped = 0
        self._reconnects = 0
        self._flush_timer = None
        self._snap_timer = None
        self._is_shutting_down = False

        # Optional disk-log writer (see setup(): log_to_disk / log_dir).
        # Set up in connect() when logging is enabled; torn down in
        # disconnect(). Producers (E/P/M/D/STATUS publish sites) tee lines
        # onto _log_queue via _log_publish(); the writer thread drains to
        # per-session .events.jsonl / .meta.jsonl files.
        self._log_queue = None      # queue.Queue[(is_event, line)] or None
        self._log_thread = None
        self._log_last_warn_t = 0.0
        self._log_events_path = None  # kept for optional gzip on disconnect

    def connect(self):
        # Re-read .env so freshly-added keys are visible without restarting
        # the app. Default (override=False) preserves shell-set env vars,
        # so *edits* to keys that are already in os.environ won't be picked
        # up here — restart the process, or set override=True if you want
        # .env to always win over the shell.
        load_dotenv()

        pub_path = _sanitize_path(self.settings["pub_path"])
        if not pub_path:
            raise ValueError("pub_path is required and must contain a valid segment")

        self._pub = pub_path
        self._status_topic = f"CAST/STATUS/{pub_path}"
        self._p_topic = f"CAST/P/{pub_path}"
        self._e_topic = f"CAST/E/{pub_path}"

        # §5.6: seq resets when persistence isn't available; the initial
        # snapshot below signals that to consumers.
        self._seq = 0
        self._sid = 0
        self._last_snapshot_t = 0.0
        self._events_published = 0
        self._batches_published = 0
        self._events_dropped = 0
        self._reconnects = 0
        with self._pending_lock:
            self._pending = []
        self._devices = {}
        self._quantities = {}
        self._is_shutting_down = False

        self._discover_quantities()
        self._register_device_liveness()
        self._register_self_monitoring()
        self._check_prefix_freedom()
        self._wire_lq_signals()

        # Start optional disk-log writer before the MQTT client is created,
        # so the first-connect header block (P/M/D/STATUS/snapshot) is
        # captured from the initial _on_broker_connected callback.
        self._log_start(pub_path)

        client_id = self.settings["client_id"] or f"sf-{pub_path.replace('/', '-')}"
        # Support both paho-mqtt 2.x (CallbackAPIVersion) and 1.x.
        try:
            self._client = mqtt.Client(
                client_id=client_id,
                clean_session=False,
                protocol=mqtt.MQTTv311,
                callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            )
        except (AttributeError, TypeError):
            self._client = mqtt.Client(
                client_id=client_id,
                clean_session=False,
                protocol=mqtt.MQTTv311,
            )

        username = _resolve_env(self.settings["mqtt_username"])
        password = _resolve_env(self.settings["mqtt_password"])
        if username:
            self._client.username_pw_set(username, password or None)
        if self.settings["mqtt_tls"]:
            self._client.tls_set()

        offline = json.dumps(
            {"sv": SCHEMA_VERSION, "state": "offline"},
            separators=(",", ":"),
        )
        self._client.will_set(self._status_topic, payload=offline, qos=1, retain=True)

        self._client.on_connect = self._paho_on_connect
        self._client.on_disconnect = self._paho_on_disconnect

        self.settings["mqtt_state"] = "connecting"
        self._client.connect_async(
            _resolve_env(self.settings["mqtt_broker"]),
            port=self.settings["mqtt_port"],
            keepalive=self.settings["mqtt_keepalive_s"],
        )
        self._client.loop_start()

        # Batching per §5.11 and periodic snapshot per §5.8.
        self._flush_timer = QtCore.QTimer()
        self._flush_timer.setInterval(int(self.settings["batch_period_ms"]))
        self._flush_timer.timeout.connect(self._on_flush_tick)
        self._flush_timer.start()

        self._snap_timer = QtCore.QTimer()
        self._snap_timer.setInterval(int(self.settings["snap_interval_s"] * 1000))
        self._snap_timer.timeout.connect(self._on_snap_tick)
        self._snap_timer.start()

    def disconnect(self):
        self._is_shutting_down = True

        for t in (self._flush_timer, self._snap_timer):
            if t is not None:
                try:
                    t.stop()
                except Exception:
                    pass
        self._flush_timer = None
        self._snap_timer = None

        self._unwire_lq_signals()

        if self._client is not None:
            # §6.5 SHOULD: clear retained V on orderly shutdown so subscribers
            # connecting later don't see stale values. Zero-byte retained
            # publish; if a topic had no retention this is a cheap no-op on
            # the broker. Best-effort — a slow network must not block the
            # STATUS-offline publish below.
            clear_infos = []
            for qty_path in list(self._quantities.keys()):
                try:
                    info = self._client.publish(
                        f"CAST/V/{qty_path}",
                        payload=b"", qos=1, retain=True,
                    )
                    clear_infos.append(info)
                except Exception:
                    pass
            for info in clear_infos:
                try:
                    info.wait_for_publish(timeout=0.2)
                except Exception:
                    pass

            # §9.1.4 SHOULD: clear retained P on orderly shutdown so
            # consumers connecting later don't see a stale publisher
            # description referencing devices that may have gone away.
            try:
                pclear = self._client.publish(
                    self._p_topic, payload=b"", qos=1, retain=True,
                )
                self._log_publish(self._p_topic, None, retain=True)
                pclear.wait_for_publish(timeout=0.5)
            except Exception:
                pass

            try:
                offline = json.dumps(
                    {"sv": SCHEMA_VERSION, "state": "offline"},
                    separators=(",", ":"),
                )
                info = self._client.publish(
                    self._status_topic, payload=offline, qos=1, retain=True,
                )
                self._log_publish(self._status_topic, offline, retain=True)
                info.wait_for_publish(timeout=2)
            except Exception:
                pass
            try:
                self._client.loop_stop()
                self._client.disconnect()
            except Exception:
                pass
            self._client = None

        # Drain and close disk-log files AFTER the final STATUS-offline
        # record is queued, so the file ends with an "offline" marker.
        self._log_stop()

        self.settings["mqtt_state"] = "disconnected"
        self._devices = {}
        self._quantities = {}
        with self._pending_lock:
            self._pending = []

    # ------------------------------------------------------------------
    # LQ discovery
    # ------------------------------------------------------------------

    def _iter_containers(self):
        pub = self._pub
        if self.settings["include_app"]:
            c = self.app.settings
            yield c, f"{pub}/{_sanitize_path(c.path)}", "ScopeFoundry app"
        if self.settings["include_hardware"]:
            for name, hw in self.app.hardware.items():
                if hw is self:
                    continue  # never publish our own MQTT config
                c = hw.settings
                yield c, f"{pub}/{_sanitize_path(c.path)}", \
                    f"HardwareComponent: {type(hw).__name__}"
        if self.settings["include_measurements"]:
            for name, m in self.app.measurements.items():
                c = m.settings
                yield c, f"{pub}/{_sanitize_path(c.path)}", \
                    f"Measurement: {type(m).__name__}"

    def _passes_filter(self, full_path):
        inc = [p.strip() for p in self.settings["lq_include_pattern"].split(",") if p.strip()]
        exc = [p.strip() for p in self.settings["lq_exclude_pattern"].split(",") if p.strip()]
        if inc and not any(fnmatch.fnmatchcase(full_path, p) for p in inc):
            return False
        if exc and any(fnmatch.fnmatchcase(full_path, p) for p in exc):
            return False
        return True

    def _discover_quantities(self):
        for container, dev_path, model in self._iter_containers():
            self._devices[dev_path] = {"model": model, "container": container}
            for lq_name, lq in container.as_dict().items():
                if getattr(lq, "crucible_cast_skip", False):
                    continue
                dtype = _classify_lq(lq)
                if dtype is None:
                    continue
                q_name = _sanitize_segment(lq_name)
                qty_path = f"{dev_path}/{q_name}"
                if not self._passes_filter(qty_path):
                    continue
                self._quantities[qty_path] = {
                    "lq": lq,
                    "dtype": dtype,
                    "dev": dev_path,
                    "handler": None,
                    "last_value": None,
                    "last_emit_t": 0.0,
                }

    def _register_self_monitoring(self):
        # §14.1: publisher self-monitoring lives under the path prefix
        # <pub>/_pub. `_pub` is a reserved segment, not a device: no D
        # message is published for it and M carries no `dev` field.
        # Cumulative counters MUST declare s: true (§7.6) so consumers
        # computing rates use monotonic-difference rather than LOCF.
        prefix = f"{self._pub}/_pub"
        specs = [
            # (name, dtype, unit, label, cumulative)
            ("events_published",  "int",   "1", "Events published (cumulative)",  True),
            ("batches_published", "int",   "1", "Batches published (cumulative)", True),
            ("events_dropped",    "int",   "1", "Events dropped (queue overflow)", True),
            ("queue_depth",       "int",   "1", "Current outbound queue depth",   False),
            ("reconnects",        "int",   "1", "MQTT reconnect count",           True),
            ("last_snapshot_t",   "float", "s", "Timestamp of most recent snapshot", False),
        ]
        for q, dtype, unit, label, cumulative in specs:
            qty_path = f"{prefix}/{q}"
            self._quantities[qty_path] = {
                "lq": None,
                "dtype": dtype,
                "dev": None,
                "handler": None,
                "last_value": None,
                "last_emit_t": 0.0,
                "unit": unit,
                "label": label,
                "self_monitor": True,
                "cumulative": cumulative,
            }

    def _register_device_liveness(self):
        # §14.2: for every device the publisher reports for, publish liveness
        # quantities under <dev>/_dev as ordinary device quantities. Bridge
        # failure vs single-sensor failure is the primary consumer of this
        # signal.
        for dev_path in list(self._devices.keys()):
            prefix = f"{dev_path}/_dev"
            self._quantities[f"{prefix}/online"] = {
                "lq": None, "dtype": "bool", "dev": dev_path,
                "handler": None,
                # Seed with True: registration reflects the publisher's
                # intent to report for this device. The caller updates
                # via set_device_online() when it is confirmed unreachable.
                "last_value": True, "last_emit_t": 0.0,
                "unit": "1", "label": "Device online",
                "device_live": True, "live_field": "online",
                "cumulative": False,
            }
            self._quantities[f"{prefix}/last_seen"] = {
                "lq": None, "dtype": "float", "dev": dev_path,
                "handler": None,
                "last_value": None, "last_emit_t": 0.0,
                "unit": "s", "label": "Last successful device communication",
                "device_live": True, "live_field": "last_seen",
                "cumulative": False,
            }
            self._quantities[f"{prefix}/errors"] = {
                "lq": None, "dtype": "int", "dev": dev_path,
                "handler": None,
                "last_value": 0, "last_emit_t": 0.0,
                "unit": "1", "label": "Device communication errors (cumulative)",
                "device_live": True, "live_field": "errors",
                "cumulative": True,
            }
            self._devices_live[dev_path] = {
                "online": True, "last_seen": None, "errors": 0,
            }

    def _check_prefix_freedom(self):
        # §3.4
        paths = sorted(self._quantities.keys())
        for i in range(len(paths) - 1):
            if paths[i + 1].startswith(paths[i] + "/"):
                raise ValueError(
                    f"quantity path {paths[i]!r} is a proper prefix of "
                    f"{paths[i + 1]!r} (violates CAST §3.4)"
                )

    # ------------------------------------------------------------------
    # LQ signal wiring
    # ------------------------------------------------------------------

    def _wire_lq_signals(self):
        for qty_path, info in self._quantities.items():
            lq = info["lq"]
            if lq is None:
                continue
            handler = self._make_handler(qty_path)
            info["handler"] = handler
            # LQ emits updated_value[()] (no-arg) on every real change.
            lq.updated_value[()].connect(handler)

    def _unwire_lq_signals(self):
        for info in self._quantities.values():
            lq = info["lq"]
            handler = info["handler"]
            if lq is None or handler is None:
                continue
            try:
                lq.updated_value[()].disconnect(handler)
            except (TypeError, RuntimeError):
                pass
            info["handler"] = None

    def _make_handler(self, qty_path):
        info = self._quantities[qty_path]
        lq = info["lq"]

        def handler():
            try:
                value = lq.val
            except Exception:
                return
            self._enqueue(qty_path, value)

        return handler

    # ------------------------------------------------------------------
    # Event enqueue / flush / snapshot
    # ------------------------------------------------------------------

    def _now(self):
        return time.time()

    def _value_field(self, dtype, value):
        # §4.3 typed value fields, §4.4 numeric type stability
        if dtype == "bool":
            return "vb", bool(value)
        if dtype == "str":
            return "vs", str(value)
        if dtype == "int":
            return "v", int(value)
        return "v", float(value)

    def _build_event(self, qty_path, info, value, t, sid=None, is_null=False):
        # §5.5: a single `path` per event; no `pub`/`dev`/`q` fields.
        ev = {"t": t, "path": qty_path}
        if is_null:
            ev["null"] = True
        else:
            f, v = self._value_field(info["dtype"], value)
            ev[f] = v
        if sid is not None:
            ev["sid"] = sid
        return ev

    def _enqueue(self, qty_path, value, t=None, sid=None):
        info = self._quantities.get(qty_path)
        if info is None:
            return
        if t is None:
            t = self._now()

        # Optional deadband declared via lq.crucible_cast_deadband. Solo enqueue
        # only — atomic multi-channel sampling would need a batching helper.
        lq = info.get("lq")
        emit_value = value
        if lq is not None and value is not None:
            # Optional ut-heartbeat aggregation (crucible_cast_ut_agg). Every
            # incoming sample — in-band or outlier — is folded into the running
            # accumulator; the accumulator is reset on any emit below.
            agg = getattr(lq, "crucible_cast_ut_agg", None)
            if agg == "mean":
                try:
                    info["_accum_sum"] = info.get("_accum_sum", 0.0) + float(value)
                    info["_accum_count"] = info.get("_accum_count", 0) + 1
                except (TypeError, ValueError):
                    pass

            deadband = getattr(lq, "crucible_cast_deadband", None)
            if deadband is not None and info["last_value"] is not None:
                try:
                    delta = abs(float(value) - float(info["last_value"]))
                    if delta < float(deadband):
                        # §7.6: with a deadband, `ut` is the forced-emission
                        # bound — re-emit at least this often even if the
                        # value hasn't crossed the threshold.
                        ut = getattr(lq, "crucible_cast_ut", None)
                        if ut is None or (t - info["last_emit_t"]) < float(ut):
                            return
                        # ut heartbeat: substitute the aggregated value so
                        # the heartbeat carries the settled reading rather
                        # than whatever raw sample happened to arrive now.
                        if agg == "mean" and info.get("_accum_count", 0) > 0:
                            emit_value = info["_accum_sum"] / info["_accum_count"]
                except (TypeError, ValueError):
                    pass

        try:
            ev = self._build_event(qty_path, info, emit_value, t, sid=sid,
                                   is_null=(emit_value is None))
        except (TypeError, ValueError):
            self._events_dropped += 1
            return

        max_q = int(self.settings["max_queue"])
        with self._pending_lock:
            if len(self._pending) >= max_q:
                self._events_dropped += 1
                return
            self._pending.append(ev)

        info["last_value"] = emit_value
        info["last_emit_t"] = t
        info["_accum_sum"] = 0.0
        info["_accum_count"] = 0

        if self.settings["publish_v"] and self._client is not None:
            self._publish_v(qty_path, ev)

    # ---------- optional disk logging ----------
    # V is intentionally never logged — it's redundant with the E stream.
    # All other publish sites (P/M/D/STATUS/E) call _log_publish() after a
    # successful client.publish() to tee the exact serialized payload onto
    # the writer thread's queue. The queue is bounded; on overflow we warn
    # (rate-limited) and drop, so a wedged disk cannot back up the MQTT
    # publisher or the Qt UI thread.

    def _log_start(self, pub_path):
        """Open per-session log files and start the writer thread.
        No-op unless the log_to_disk LQ is set. On any setup error, logs a
        warning and leaves disk logging disabled for this session — never
        raises, so MQTT connect() is never blocked by log-dir problems.
        """
        self._log_queue = None
        self._log_thread = None
        self._log_last_warn_t = 0.0
        self._log_events_path = None
        if not self.settings["log_to_disk"]:
            return
        try:
            log_dir = self.settings["log_dir"] or "crucible_cast_logs"
            os.makedirs(log_dir, exist_ok=True)
            stem = pub_path.replace("/", "-")
            ts = time.strftime("%Y%m%d_%H%M%S")
            events_path = os.path.join(log_dir, f"{stem}_{ts}.events.jsonl")
            meta_path = os.path.join(log_dir, f"{stem}_{ts}.meta.jsonl")
            self._log_events_path = events_path
            self._log_queue = queue.Queue(maxsize=10_000)
            self._log_thread = threading.Thread(
                target=self._log_writer_loop,
                args=(events_path, meta_path),
                name="crucible_cast-log",
                daemon=True,
            )
            self._log_thread.start()
            self.log.info(
                f"crucible_cast: disk logging → {events_path}, {meta_path}"
            )
        except Exception as e:
            self.log.warning(f"crucible_cast: disk logging disabled: {e}")
            self._log_queue = None
            self._log_thread = None

    def _log_stop(self):
        """Signal the writer thread to drain and exit, then join briefly."""
        if self._log_queue is None:
            return
        try:
            self._log_queue.put_nowait(None)
        except queue.Full:
            # Queue full: writer is behind; wait a moment then force sentinel
            # by blocking put with a small timeout.
            try:
                self._log_queue.put(None, timeout=1.0)
            except queue.Full:
                pass
        if self._log_thread is not None:
            self._log_thread.join(timeout=2.0)
        self._log_queue = None
        self._log_thread = None

        # Optional post-hoc gzip of the events file. Runs after the writer
        # has closed the file, so there is no race with in-flight writes.
        # Inline (on the Qt main thread) rather than a helper thread: this
        # only fires on user-initiated disconnect and completes in seconds
        # even for large sessions. Failures are non-fatal — the plain file
        # stays on disk.
        events_path = self._log_events_path
        self._log_events_path = None
        if (events_path
                and self.settings["log_gzip_on_disconnect"]
                and os.path.exists(events_path)
                and os.path.getsize(events_path) > 0):
            gz_path = events_path + ".gz"
            try:
                with open(events_path, "rb") as src, \
                     gzip.open(gz_path, "wb", compresslevel=6) as dst:
                    shutil.copyfileobj(src, dst, length=1024 * 1024)
                os.remove(events_path)
                self.log.info(f"crucible_cast: gzipped events log → {gz_path}")
            except Exception as e:
                self.log.warning(
                    f"crucible_cast: gzip of {events_path} failed: {e}"
                )
                # Leave the plain .events.jsonl in place; drop the partial .gz.
                try:
                    if os.path.exists(gz_path):
                        os.remove(gz_path)
                except Exception:
                    pass

    def _log_writer_loop(self, events_path, meta_path):
        # Line-buffered text files: each write flushes to the OS on newline,
        # so `tail -f` works and crash truncation is bounded to one line.
        # No fsync — that's the OS's problem.
        try:
            with open(events_path, "a", buffering=1,
                      encoding="utf-8", newline="") as ef, \
                 open(meta_path, "a", buffering=1,
                      encoding="utf-8", newline="") as mf:
                q = self._log_queue
                while True:
                    item = q.get()
                    if item is None:
                        break
                    is_event, line = item
                    (ef if is_event else mf).write(line + "\n")
        except Exception as e:
            try:
                self.log.warning(f"crucible_cast: log writer stopped: {e}")
            except Exception:
                pass

    def _log_publish(self, topic, payload_json, retain):
        """Tee a just-published record onto the writer queue.

        payload_json: already-serialized JSON string, or None for a retained
        clear (empty MQTT payload). CAST/E/... records are written raw (no
        envelope) so downstream tools can replay the file through the same
        parser they use on the live MQTT stream. Everything else gets an
        envelope so the topic and retain flag survive.
        """
        q = self._log_queue
        if q is None:
            return
        if topic.startswith("CAST/E/"):
            line = payload_json
            is_event = True
        else:
            pj = payload_json if payload_json is not None else "null"
            line = ('{"t":' + json.dumps(self._now()) +
                    ',"topic":' + json.dumps(topic) +
                    ',"retain":' + ("true" if retain else "false") +
                    ',"payload":' + pj + '}')
            is_event = False
        try:
            q.put_nowait((is_event, line))
        except queue.Full:
            now = time.monotonic()
            if now - self._log_last_warn_t > 5.0:
                self.log.warning(
                    "crucible_cast: disk log queue full, dropping records"
                )
                self._log_last_warn_t = now

    def _publish_v(self, qty_path, ev):
        # §6 retained, QoS 0, coalesced. Payload is a bare JSON scalar
        # (or `null`) — no envelope, no timestamp, no `sv`. The topic
        # identifies the quantity; its type is declared in M (§7).
        if ev.get("null"):
            payload = "null"
        else:
            for f in ("v", "vb", "vs", "vd"):
                if f in ev:
                    payload = json.dumps(ev[f], separators=(",", ":"))
                    break
            else:
                return
        try:
            self._client.publish(
                f"CAST/V/{qty_path}",
                payload=payload,
                qos=0, retain=True,
            )
        except Exception:
            pass  # §6.3: V is lossy by design.

    def _drain_and_publish(self, snap=False):
        with self._pending_lock:
            if not self._pending:
                return
            events = self._pending
            self._pending = []
        self._seq += 1
        # §5.4: no `pub` in the envelope; the topic identifies the publisher.
        batch = {
            "sv": SCHEMA_VERSION,
            "seq": self._seq,
            "tsrc": self.settings["tsrc"],
            "snap": bool(snap),
            "events": events,
        }
        payload = json.dumps(batch, separators=(",", ":"))
        try:
            self._client.publish(
                self._e_topic,
                payload=payload,
                qos=1, retain=False,
            )
        except Exception:
            # §5.6: keep seq contiguous. Requeue events at the head.
            self._seq -= 1
            with self._pending_lock:
                self._pending = events + self._pending
            raise
        self._log_publish(self._e_topic, payload, retain=False)
        self._batches_published += 1
        self._events_published += len(events)

    def _sample_self_monitoring(self):
        prefix = f"{self._pub}/_pub"
        t = self._now()
        self._sid += 1
        sid = self._sid
        counters = {
            "events_published":  self._events_published,
            "batches_published": self._batches_published,
            "events_dropped":    self._events_dropped,
            "queue_depth":       self._pending_depth(),
            "reconnects":        self._reconnects,
            "last_snapshot_t":   self._last_snapshot_t,
        }
        for q, v in counters.items():
            qty_path = f"{prefix}/{q}"
            info = self._quantities[qty_path]
            ev = self._build_event(qty_path, info, v, t, sid=sid)
            with self._pending_lock:
                self._pending.append(ev)
            info["last_value"] = v
            info["last_emit_t"] = t
            if self.settings["publish_v"] and self._client is not None:
                self._publish_v(qty_path, ev)

    def _pending_depth(self):
        with self._pending_lock:
            return len(self._pending)

    def snapshot(self):
        """Publish a full snapshot of every quantity's current value (§5.8)."""
        if self._client is None:
            return
        self._sample_self_monitoring()
        try:
            self._drain_and_publish(snap=False)
        except Exception:
            return

        t = self._now()
        self._sid += 1
        sid = self._sid
        snapshot_events = []
        for qty_path, info in self._quantities.items():
            if info.get("self_monitor") or info.get("device_live"):
                # No LQ; last_value is the running truth (seeded at registration
                # and updated by note_device_seen / set_device_online / etc.).
                value = info["last_value"]
            else:
                try:
                    value = info["lq"].val
                except Exception:
                    value = None
            try:
                ev = self._build_event(qty_path, info, value, t, sid=sid,
                                       is_null=(value is None))
            except (TypeError, ValueError):
                ev = self._build_event(qty_path, info, None, t, sid=sid, is_null=True)
            snapshot_events.append(ev)
            info["last_value"] = value
            info["last_emit_t"] = t
            if self.settings["publish_v"] and self._client is not None:
                self._publish_v(qty_path, ev)

        with self._pending_lock:
            self._pending.extend(snapshot_events)
        try:
            self._drain_and_publish(snap=True)
            self._last_snapshot_t = t
        except Exception:
            return

    # ------------------------------------------------------------------
    # Device liveness API (§14.2)
    # ------------------------------------------------------------------

    def note_device_seen(self, dev_path, t=None):
        """Mark <dev_path>/_dev/last_seen — call whenever the hardware
        successfully talks to the device (a poll, a heartbeat, an ack).
        The liveness quantity is not deadbanded, so every call becomes
        an event.
        """
        state = self._devices_live.get(dev_path)
        if state is None:
            return
        if t is None:
            t = self._now()
        state["last_seen"] = t
        self._enqueue(f"{dev_path}/_dev/last_seen", t, t=t)

    def note_device_error(self, dev_path, t=None):
        """Increment <dev_path>/_dev/errors (cumulative counter, §7.6).
        Call once per detected fault (I/O error, protocol error, timeout).
        """
        state = self._devices_live.get(dev_path)
        if state is None:
            return
        state["errors"] = int(state.get("errors", 0)) + 1
        self._enqueue(f"{dev_path}/_dev/errors", state["errors"], t=t)

    def set_device_online(self, dev_path, online, t=None):
        """Set <dev_path>/_dev/online. Idempotent: repeated calls with
        the same value emit no events (spec §14.2 treats this as a
        pure state channel, so LOCF holds the previous value).
        """
        state = self._devices_live.get(dev_path)
        if state is None:
            return
        val = bool(online)
        if state.get("online") == val:
            return
        state["online"] = val
        self._enqueue(f"{dev_path}/_dev/online", val, t=t)

    # ------------------------------------------------------------------
    # M / D / STATUS payload builders
    # ------------------------------------------------------------------

    def _build_m(self, qty_path, info, now):
        # §7.3: no `pub` or `q`; `dev` present only when the quantity
        # belongs to a registered device (absent for self-monitoring, §14.1;
        # present for device liveness under <dev>/_dev/, §14.2).
        m = {
            "sv": SCHEMA_VERSION,
            "path": qty_path,
            "dtype": info["dtype"],
            "ro": True,
            "since": now,
        }
        if info.get("dev") is not None:
            m["dev"] = info["dev"]
        # Both self-monitoring (§14.1) and device liveness (§14.2) quantities
        # carry their unit/label/cumulative-flag in the descriptor dict rather
        # than an LQ. Emit those directly and return.
        if info.get("self_monitor") or info.get("device_live"):
            if info.get("unit") is not None:
                m["unit"] = info["unit"]
            if info.get("label") is not None:
                m["label"] = info["label"]
            if info.get("cumulative"):
                m["s"] = True  # §7.6: monotonic-difference, not LOCF
            return m

        lq = info["lq"]
        if getattr(lq, "unit", None):
            m["unit"] = lq.unit
        elif info["dtype"] in ("float", "int"):
            m["unit"] = "1"  # dimensionless (§7.5)
        desc = getattr(lq, "description", None)
        if desc:
            m["label"] = desc
        m["ro"] = bool(getattr(lq, "ro", True))
        if info["dtype"] in ("float", "int"):
            vmin = getattr(lq, "vmin", None)
            vmax = getattr(lq, "vmax", None)
            if vmin is not None and abs(vmin) < _LQ_DEFAULT_LIMIT:
                m["vmin"] = float(vmin) if info["dtype"] == "float" else int(vmin)
            if vmax is not None and abs(vmax) < _LQ_DEFAULT_LIMIT:
                m["vmax"] = float(vmax) if info["dtype"] == "float" else int(vmax)
        choices = getattr(lq, "choices", None)
        if choices:
            m["choices"] = [c[1] for c in choices]
        std = getattr(lq, "crucible_cast_standard_name", None)
        if std:
            m["standard_name"] = std
        db = getattr(lq, "crucible_cast_deadband", None)
        if db is not None:
            m["deadband"] = float(db)
        ut = getattr(lq, "crucible_cast_ut", None)
        if ut is not None:
            m["ut"] = float(ut)
        return m

    def _build_d(self, dev_path, dinfo, now):
        # §8.3: no `pub`; the topic identifies the publisher.
        return {
            "sv": SCHEMA_VERSION,
            "path": dev_path,
            "model": dinfo["model"],
            "since": now,
        }

    def _publish_status_online(self, now):
        # §9.2: STATUS-online carries only sv/state/t. Publisher
        # description, devices list, and library info live on P (§9.1).
        status = {
            "sv": SCHEMA_VERSION,
            "state": "online",
            "t": now,
        }
        payload = json.dumps(status, separators=(",", ":"))
        self._client.publish(
            self._status_topic,
            payload=payload,
            qos=1, retain=True,
        )
        self._log_publish(self._status_topic, payload, retain=True)

    def _publish_p(self, now):
        # §9.1: publisher description; retained, QoS 1. `devices` lists real
        # devices only — `<pub>/_pub` (§14.1) is a well-known path, not a
        # device, so consumers subscribe to it directly rather than
        # discovering it via P.
        p = {
            "sv": SCHEMA_VERSION,
            "since": now,
            "snap_interval_s": float(self.settings["snap_interval_s"]),
            "crucible_cast_lib": CRUCIBLE_CAST_LIB,
            "devices": list(self._devices.keys()),
            "app": type(self.app).__name__,
        }
        try:
            p["host"] = socket.gethostname()
        except Exception:
            pass
        av = getattr(self.app, "app_version", None) or getattr(self.app, "version", None)
        if av:
            p["app_version"] = str(av)
        bm = self.settings["batch_period_ms"]
        if bm:
            p["batch_ms"] = int(bm)
        cid = self.settings["client_id"]
        if cid:
            p["client_id"] = cid
        payload = json.dumps(p, separators=(",", ":"))
        self._client.publish(
            self._p_topic,
            payload=payload,
            qos=1, retain=True,
        )
        self._log_publish(self._p_topic, payload, retain=True)

    # ------------------------------------------------------------------
    # paho callbacks (run on paho's network thread — marshal to Qt)
    # ------------------------------------------------------------------

    def _paho_on_connect(self, client, userdata, flags, reason_code, properties=None):
        try:
            ok = int(reason_code) == 0
        except Exception:
            ok = reason_code == 0
        if not ok:
            return
        self.q_object.connected_ready.emit()

    def _paho_on_disconnect(self, client, userdata, *args, **kwargs):
        rc = 0
        for a in args:
            try:
                rc = int(a)
                break
            except Exception:
                continue
        self.q_object.disconnected.emit(rc)

    def _on_broker_connected(self):
        if self._client is None:
            return
        self.settings["mqtt_state"] = "connected"
        now = self._now()

        # §9.1.4: P is published first — before any M, D, or STATUS —
        # so consumers can enumerate the publisher's devices immediately.
        self._publish_p(now)
        # §7.6, §8.5: M and D published (retained, QoS 1) before events.
        for qty_path, info in self._quantities.items():
            m_topic = f"CAST/M/{qty_path}"
            m_payload = json.dumps(self._build_m(qty_path, info, now),
                                   separators=(",", ":"))
            self._client.publish(m_topic, payload=m_payload,
                                 qos=1, retain=True)
            self._log_publish(m_topic, m_payload, retain=True)
        for dev_path, dinfo in self._devices.items():
            d_topic = f"CAST/D/{dev_path}"
            d_payload = json.dumps(self._build_d(dev_path, dinfo, now),
                                   separators=(",", ":"))
            self._client.publish(d_topic, payload=d_payload,
                                 qos=1, retain=True)
            self._log_publish(d_topic, d_payload, retain=True)
        # §9.3: STATUS online after M and D.
        self._publish_status_online(now)
        # §5.8: initial snapshot on connect and reconnect.
        self.snapshot()

    def _on_broker_disconnected(self, rc):
        if self._is_shutting_down:
            return
        self.settings["mqtt_state"] = f"reconnecting (rc={rc})"
        self._reconnects += 1
        # paho's loop_start thread handles automatic reconnection.

    # ------------------------------------------------------------------
    # Qt timers
    # ------------------------------------------------------------------

    def _on_flush_tick(self):
        # Mirror counters into the read-only stats LQs for the UI.
        self.settings["stat_events_published"]  = self._events_published
        self.settings["stat_batches_published"] = self._batches_published
        self.settings["stat_events_dropped"]    = self._events_dropped
        self.settings["stat_queue_depth"]       = self._pending_depth()
        self.settings["stat_reconnects"]        = self._reconnects
        self.settings["stat_last_snapshot_t"]   = self._last_snapshot_t

        if self._client is None or self.settings["mqtt_state"] != "connected":
            return
        try:
            self._drain_and_publish(snap=False)
        except Exception as e:
            self.log.warning(f"crucible_cast: flush failed: {e}")

    def _on_snap_tick(self):
        if self._client is None or self.settings["mqtt_state"] != "connected":
            return
        try:
            self.snapshot()
        except Exception as e:
            self.log.warning(f"crucible_cast: snapshot failed: {e}")
