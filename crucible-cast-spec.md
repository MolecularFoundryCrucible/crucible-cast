# Crucible CAST Telemetry Protocol Specification

**Version:** 1.0-draft
**Status:** Draft for review
**Date:** 2026-09-02
**Author:** Edward S. Barnard <esbarnard@lbl.gov>
---

## 1. Scope and purpose

This document specifies Crucible CAST (Acquisition and Sensor Telemetry), an MQTT-based protocol for publishing, distributing, and archiving telemetry from scientific instruments and environmental sensors. It defines the topic namespace, message payload formats, quality-of-service and retention semantics, metadata conventions, and the obligations of publishers and consumers.

CAST is designed for a research laboratory context in which instrument control software, embedded environmental sensors, and protocol bridges all publish to a shared broker, and in which multiple independent consumers — a time-series database ingester, a verbatim archiver, dashboards, and ad-hoc analysis scripts — subscribe without coordination.

The protocol is deliberately narrow. It covers telemetry and instrument state. It does not specify command and control, bulk data transfer, or safety-critical interlocking, though it reserves namespace for the first and provides a notification mechanism for the second.

### 1.1 Terminology

The key words MUST, MUST NOT, SHOULD, SHOULD NOT, and MAY are to be interpreted as described in RFC 2119.

---

## 2. Conceptual model

CAST distinguishes three entities.

A **quantity** is a named, typed, timestamped scalar value with associated metadata. Quantities are the atoms of the protocol and the only entity that appears in event payloads. A quantity might be a stage position, a chamber pressure, a boolean indicating whether a measurement is running, or a string naming the current save directory. The term derives from ScopeFoundry's LoggedQuantity class but is used here in the general sense.

A **device** is the physical or logical entity that a quantity belongs to. A device owns a physical identity — serial number, model, firmware version — and a calibration history and physical location. A device has its own liveness independent of whether anything is currently reporting on its behalf: a translation stage can be powered off while the software controlling it continues running. Devices are described in the `D` stream (§8) and populate the registry (§12); they do not appear in per-event payloads.

A **publisher** is the process holding an MQTT connection. A publisher owns the connection, and therefore owns the last-will message, the sequence counter, and the clock used to timestamp events. A publisher reports on behalf of one or more devices. The publisher is identified by the topic on which events are published (§3.2, §5.2) and does not appear as a field inside individual events.

In the common case a publisher corresponds to exactly one device and the distinction is invisible. Two cases in this protocol's intended deployment make the distinction necessary. A protocol bridge holds one connection but reports for many independent sensors, so a bridge failure and a single sensor failure are different events that must be distinguishable. Conversely, instrument control software holds one connection but manages several hardware components, each of which can fail independently of the application.

The publisher-device-quantity decomposition is expressed *structurally* in path names (§3.5). A quantity path begins with its publisher path, which begins with the paths of any enclosing devices. Consumers requiring the decomposition obtain it from the retained `D` and `M` streams and the registry.

### 2.1 Field placement: two tests

Every field defined by this specification lives on exactly one entity, and the assignment is determined by two tests applied in order. Fields introduced without applying them tend to end up wherever the first implementer thought to write them.

**First: what does the fact attach to?** A serial number is true of a device no matter which software reports it. A unit is true of a quantity no matter which device produces it. A snapshot cadence is true of a publisher and meaningless for either of the others. If a fact would have to be repeated identically across every member of a set to remain correct, it belongs on the enclosing entity, not the members.

**Second: is it declared or observed?** *Declared* facts are asserted by the publisher from its configuration, change rarely, and are versioned by `since`. They live in the retained metadata streams — `P` for the publisher (§9.1), `D` for devices (§8), `M` for quantities (§7). *Observed* facts are measured, change at their own schedule, and are timestamped. **Observed facts are quantities and belong in `E` (§5), never in a metadata stream.** This is the test most easily failed by intuition, because a field that changes rarely feels declarative even when it isn't.

There is one exception, and it is the entire justification for `STATUS` (§9.2). Connection liveness is observed, but the publisher cannot report it — reporting requires being connected. Only the broker can, via the last-will mechanism (§9.2). `STATUS` exists to hold the one fact a publisher is structurally incapable of publishing about itself; anything else that ended up there would be there by accident.

Two consequences follow directly. Publisher self-monitoring — event counts, queue depth, reconnects — is quantities under `<pub>/_pub` (§14.1), not fields on `STATUS` or `P`, because it is observed and time-varying. Device liveness — is-it-responding, last-seen, error counters — is quantities under `<dev>/_dev` (§14.2), not fields on `D`, for the same reason. Anywhere the two tests point at "observed", the answer is a quantity and not a metadata field.

---

## 3. Topic namespace

### 3.1 Structure

All CAST topics have the form:

```
CAST/<type>/<path>
```

There MUST NOT be a leading slash. A leading slash creates a zero-length first segment which, while legal in MQTT, causes every subscription filter to require a matching leading slash and is a persistent source of error.

`<type>` is a single uppercase segment identifying the stream class. `<path>` is a slash-delimited path of one or more segments identifying a publisher, a device, or a quantity depending on the stream class.

Placing the type marker before the path is deliberate. It permits a single wildcard subscription to an entire stream class across all publishers regardless of path depth, which is not expressible if the type marker follows a variable-depth path.

### 3.2 Stream classes

| Type | Topic form | Retained | QoS | Payload |
|---|---|---|---|---|
| `E` | `CAST/E/<publisher-path>` | No | 1 | Event batch (§5) |
| `V` | `CAST/V/<quantity-path>` | Yes | 0 | Live value, bare JSON scalar (§6) |
| `M` | `CAST/M/<quantity-path>` | Yes | 1 | Quantity metadata (§7) |
| `D` | `CAST/D/<device-path>` | Yes | 1 | Device metadata (§8) |
| `P` | `CAST/P/<publisher-path>` | Yes | 1 | Publisher description (§9.1) |
| `STATUS` | `CAST/STATUS/<publisher-path>` | Yes | 1 | Publisher liveness (§9.2) |
| `FILE` | `CAST/FILE/<publisher-path>` | No | 1 | Bulk data notification (§10) |
| `CMD` | `CAST/CMD/<quantity-path>` | No | 1 | Setpoint write (§11, reserved) |

The `E` stream is the authoritative record. It is the only stream that ingestion and archival consumers are required to read, and the only stream whose loss constitutes data loss.

The `V` stream is a derived convenience view for live display. It is lossy by design and no consumer may depend on it for completeness.

### 3.3 Path syntax

A path consists of one or more segments separated by `/`.

Segments MUST match `[A-Za-z0-9_.-]+`. Segments MUST NOT contain `/`, `+`, `#`, whitespace, or the null character. Publishers MUST validate segments at construction time and MUST refuse to publish a malformed topic rather than emitting it.

Paths are case-sensitive, as are all MQTT topics. Publishers SHOULD construct topics from named constants rather than inline string literals, since a case error produces silence rather than an error.

Path depth is not fixed. A publisher path may be `mf/inorganic/spinbot/sf` or `mf/b67-env`; both are valid.

### 3.4 Prefix-freedom constraint

**No registered publisher path may be a proper prefix of another registered publisher path.** The same constraint applies to device paths and to quantity paths within their respective namespaces.

This constraint is required for correctness. Without it, a publisher at `a/b` reporting a quantity `c/d` and a publisher at `a/b/c` reporting a quantity `d` generate the identical topic `CAST/V/a/b/c/d`, and one publisher's retained value silently overwrites the other's.

Implementations MUST validate this constraint at publisher startup against the registry (§12) and MUST refuse to start on violation.

### 3.5 Structural hierarchy of paths

CAST uses a single opaque `path` per quantity on the wire; it does not carry publisher or device identifiers as separate fields inside event payloads. The publisher-device-quantity decomposition is therefore expressed structurally:

- The publisher path MUST be a proper prefix of every quantity path the publisher reports.
- Where a quantity belongs to a device, the device path MUST be a proper prefix of the quantity path and MUST have the publisher path as a proper prefix.
- Where a quantity is publisher-internal and belongs to no device (§14), it has no enclosing device path.

```
mf/inorganic/spinbot/sf/hardware/attocube-stage/x_position
└─── publisher path ───┘└──── device path ────┘└─ local ─┘
└──────────────── quantity path ─────────────────────────┘
```

The boundaries between publisher, device, and quantity-local segments are not distinguishable by parsing the path alone: there is no reserved separator, and segment counts are not fixed. Consumers requiring the decomposition MUST obtain the publisher path from the topic of the enclosing `E`, `STATUS`, or `FILE` message, and MUST obtain any enclosing device path by looking up the quantity's registered `D` and `M` metadata (§8, §7).

A consumer may build the map from quantity path to decomposition by subscribing to `CAST/M/#` and `CAST/D/#` at startup; because both streams are retained, the map is populated immediately on connection without waiting for any quantity to change. A quantity whose path has no `D`-registered prefix belongs directly to the publisher and has no device.

### 3.6 Subscription patterns

```
CAST/E/#                              all events, all publishers
CAST/E/mf/inorganic/#                 all events from one group
CAST/E/mf/inorganic/spinbot/sf        one publisher's events
CAST/V/mf/inorganic/spinbot/sf/#      one publisher's live values
CAST/V/<full-quantity-path>           one quantity
CAST/M/#                              all quantity definitions
CAST/P/#                              all publisher descriptions
CAST/STATUS/#                         all publisher liveness
CAST/#                                everything (archiver only)
```

Because the type marker precedes the path, cross-publisher subscription by stream class requires no knowledge of path depths. Because the quantity path is opaque, cross-publisher subscription by quantity name (for example, every `x_position` in the facility) is not expressible as a topic filter and MUST be performed as a database query.

---

## 4. Common payload conventions

### 4.1 Encoding

All payloads are UTF-8 encoded JSON, except where explicitly stated. Publishers SHOULD emit compact JSON without insignificant whitespace.

### 4.2 Timestamps

All timestamps are seconds since the Unix epoch as a JSON number, with fractional seconds. Timestamps are always UTC; no timezone field exists or is permitted.

Timestamps MUST reflect the time of observation, not the time of publication. Where a publisher batches events, each event retains the timestamp at which its value was observed.

### 4.3 Value typing

A value is carried in exactly one of four typed fields:

| Field | Type | Notes |
|---|---|---|
| `v` | number | Float or integer; see §4.4 |
| `vb` | boolean | |
| `vs` | string | |
| `vd` | string | Base64-encoded binary; discouraged, see §10 |

A null value — meaning the quantity is defined but currently has no value — is represented by omitting all four fields and setting `"null": true`.

The four-field structure mirrors the typed columns of the recommended storage schema (§13) and avoids the type-coercion failures that arise from a single polymorphic value field.

### 4.4 Numeric type stability

A quantity's declared `dtype` (§7) determines whether its values are stored as integers or floats downstream. Publishers MUST emit values consistent with the declared type for the entire lifetime of the quantity.

In particular, a quantity declared `float` MUST be published as `21.0` rather than `21`. Emitting an integer-valued JSON number for a float quantity is the single most common cause of silent ingestion failure, because downstream type inference will assign an integer column on first write and reject subsequent float writes.

Publishers SHOULD coerce values according to the declared `dtype` rather than according to the runtime type of the source value.

### 4.5 Schema version

Every payload with a JSON-object envelope MUST carry `"sv"`, an integer schema version. This specification defines version 1. The `V` stream (§6) is the sole exception: its bare-scalar payload carries no envelope and therefore no `sv`.

Schema version is carried in the payload rather than the topic, so that a version transition does not require duplicating the topic tree and consumers may handle multiple versions concurrently.

---

## 5. The `E` stream: events

### 5.1 Purpose

`E` carries the authoritative record of every observation. Ingestion into persistent storage and verbatim archival both consume this stream and no other.

### 5.2 Topic

```
CAST/E/<publisher-path>
```

The topic carries no quantity component; a batch spans many quantities and identifies each in the payload.

### 5.3 Payload

```json
{
  "sv": 1,
  "seq": 88214,
  "tsrc": "ntp",
  "snap": false,
  "events": [
    {
      "t": 1756040412.183221,
      "path": "mf/inorganic/spinbot/sf/hardware/attocube-stage/x_position",
      "v": 1.24405e-05
    },
    {
      "t": 1756040412.214008,
      "path": "mf/inorganic/spinbot/sf/measurement/apd-scan/activation",
      "vb": true
    }
  ]
}
```

### 5.4 Envelope fields

| Field | Required | Description |
|---|---|---|
| `sv` | yes | Schema version; `1` |
| `seq` | yes | Monotonic batch counter, per publisher; see §5.6 |
| `tsrc` | yes | Clock provenance; see §5.7 |
| `snap` | yes | `true` if this batch is a full snapshot; see §5.8 |
| `events` | yes | Array of one or more event objects |
| `sid` | no | Sample identifier; see §5.9 |

The publisher is identified solely by the topic (`CAST/E/<publisher-path>`). No publisher identifier is duplicated inside the envelope: archivers writing verbatim payloads MUST also record the topic on which each batch was received (§15.1), which they must in any case do to disambiguate other streams.

### 5.5 Event fields

| Field | Required | Description |
|---|---|---|
| `t` | yes | Observation timestamp |
| `path` | yes | Full quantity path; MUST have the topic's publisher path as a proper prefix (§3.5) |
| `v`/`vb`/`vs`/`vd` | one of | Value, per §4.3 |
| `null` | no | `true` if the quantity has no current value |
| `sid` | no | Sample identifier, overriding any envelope-level `sid` |
| `tsrc` | no | Clock provenance for this event, overriding envelope `tsrc` (§5.7) |

An event carries only the quantity path. The enclosing device, where one exists, is determined by looking up the longest `D`-registered path (§8) that is a proper prefix of `path`. A quantity with no such prefix belongs directly to the publisher (§14). The corresponding `V` and `M` topics are `CAST/V/<path>` and `CAST/M/<path>`.

### 5.6 Sequence numbers

`seq` is a monotonically increasing integer, incremented once per published batch, scoped to the publisher.

Its purpose is unambiguous gap detection. Timestamps alone cannot distinguish a period of no change from a period of lost messages; a gap in `seq` proves message loss.

`seq` MUST persist across reconnections within a process lifetime. It SHOULD persist across restarts where practical; where it does not, the publisher MUST reset to zero and MUST publish a snapshot (§5.8) as its first batch, so that consumers can distinguish a restart from a gap.

### 5.7 Clock provenance

`tsrc` declares the trustworthiness of `t`:

| Value | Meaning |
|---|---|
| `ntp` | Clock is disciplined by NTP or better |
| `ptp` | Clock is disciplined by PTP |
| `local` | Free-running clock of unknown accuracy |
| `none` | No usable clock; consumers SHOULD substitute arrival time |
| `bridge` | Timestamp assigned by a bridge on receipt, not by the originating device |

This field exists because battery-powered sensors frequently lack a real-time clock, sleep through NTP synchronisation, or emit epoch-zero timestamps after a brownout. Mixing trusted and untrusted timestamps in one dataset without a discriminator produces errors that are undetectable after the fact.

`tsrc` is observed, not declared: it can change during a session. NTP can desynchronise mid-run; a bridge reports for a mixed fleet where some devices have RTCs and others don't. It therefore belongs in `E` and not in a metadata stream.

The envelope-level `tsrc` (§5.4) is the batch default and applies to every event lacking its own. A per-event `tsrc` (§5.5) overrides it and is the mechanism a bridge uses to declare a different provenance for a specific channel — for example, an envelope `tsrc` of `bridge` with a per-event override of `ntp` for a device whose native timestamps the bridge propagates unmodified. Consumers ingesting to storage MUST resolve the effective `tsrc` per event and record it alongside the timestamp. Ingestion implementations SHOULD reject or re-stamp events whose timestamp differs from wall-clock arrival time by more than a configured tolerance, and MUST count such rejections.

A device's static timekeeping capability — the best clock discipline it could report under ideal conditions — is declared on `D` as `clock` (§8.3). `clock` is what a bridge consults to decide what `tsrc` to stamp on that device's events; it does not substitute for `tsrc`, which reports what actually happened.

### 5.8 Snapshots

A snapshot is a batch containing the current value of every quantity the publisher reports, with `"snap": true`.

Snapshots are required because the `E` stream is otherwise change-only: a quantity set once at 09:00 produces no events thereafter, and a query over a later window finds no rows and cannot distinguish "unchanged" from "absent". Without periodic snapshots, reconstructing state at an arbitrary instant requires an unbounded backward scan.

Publishers MUST emit a snapshot on connection and on reconnection. Publishers SHOULD emit a snapshot at a regular interval, and MUST declare that interval as `snap_interval_s` in `P` (§9.1). An interval of 60 seconds is RECOMMENDED for publishers with fewer than a few hundred quantities.

Publishers SHOULD emit a snapshot on significant state transitions, such as the start and end of a measurement run.

The redundancy is inexpensive and bounds state reconstruction to a single snapshot interval.

### 5.9 Sample identity and atomicity

Where several quantities are observed as one physical sample — the temperature, humidity, and pressure channels of a single sensor reading — all resulting events MUST carry an identical `t`.

The timestamp MUST be captured once when the sample is taken and applied to every event in the group. It MUST NOT be re-read per channel, as this produces timestamps differing by microseconds and forces consumers into tolerance-based joins rather than exact grouping.

Publishers SHOULD additionally set `sid`, a monotonic per-publisher sample counter shared by all events in the group. `sid` permits detection of partial samples, where one channel is missing, which is not otherwise distinguishable from a complete sample of fewer channels.

Where a deadband (§5.10) is in effect, the publisher MUST evaluate the deadband per sample rather than per channel: if any channel in a sample exceeds its threshold, all channels of that sample MUST be emitted. This preserves sample atomicity while retaining the volume reduction.

### 5.10 Deadbands

Publishers MAY suppress events for quantities whose value has changed by less than a configured threshold, to reduce volume from noisy analogue readbacks.

Where a deadband is applied, the publisher MUST emit the quantity regardless if more than a configured maximum interval has elapsed since its last event, and MUST declare both the threshold and the maximum interval in the quantity's `M` metadata (§7). A deadband that is not recorded in metadata is an undocumented transformation of the scientific record.

Where a deadband is set on a signal whose noise distribution straddles the threshold, deadband-triggered emissions are by construction outliers of the noise, and the forced emission on the `ut` bound carries whatever raw sample happened to arrive at that instant. Neither is representative of the settled reading, and a consumer that relies on the heartbeat to observe the true value will see a biased record. Publishers MAY declare an aggregation function on a quantity via the `ut_agg` field of its `M` metadata (§7.6) directing that forced emissions on `ut` carry a summary statistic computed over all samples observed since the previous emit, rather than the raw current sample. Deadband-exceedance events continue to carry the raw outlier, since suppressing those would erase the excursion the deadband exists to expose. `ut_agg` MUST be declared in `M` when in effect, on the same grounds as the deadband itself: it is a transformation of the scientific record and consumers must be able to interpret the heartbeat value correctly.

### 5.11 Batching

Publishers SHOULD batch events over a short window, typically 100 milliseconds, rather than publishing each event individually. Batching bounds the publish rate independently of the event rate, avoids exhausting QoS 1 in-flight limits during bursts, and amortises broker round-trip overhead.

Publishers MUST NOT perform network I/O on a thread whose latency is user-visible or control-critical. The RECOMMENDED structure is a bounded queue written by the event source and drained by a dedicated publishing thread.

Where the queue overflows, the publisher MUST count discarded events and MUST report the count as a quantity of its own (§14), so that loss is recorded in the data rather than only in a log file.

### 5.12 Quality of service

`E` MUST be published at QoS 1 with retain false.

Publishers MUST use a stable client identifier and MUST set clean-session false (MQTT 3.1.1) or session-expiry non-zero (MQTT 5), so that the broker queues undelivered messages for a disconnected consumer.

Consumers MUST tolerate duplicate delivery. QoS 1 guarantees at-least-once delivery; combined with `seq` and `sid`, duplicates are detectable, and ingestion SHOULD be idempotent.

---

## 6. The `V` stream: live values

### 6.1 Purpose

`V` provides a browsable, immediately-readable view of current state, addressable one quantity per topic. Its consumers are dashboards, ad-hoc scripts, and humans using generic MQTT tools.

`V` is explicitly lossy. It exists so that no consumer needs to parse event batches merely to plot a value.

### 6.2 Topic and payload

```
CAST/V/mf/inorganic/spinbot/sf/hardware/attocube-stage/x_position
```

The payload is the current value as a bare JSON scalar — no envelope, no timestamp, no schema version. The encoding of the scalar follows §4.3:

| Quantity dtype | Payload | Example |
|---|---|---|
| `float`, `int` | JSON number | `1.24405e-05` |
| `bool` | JSON boolean | `true` |
| `str` | JSON string (quoted, escaped) | `"idle"` |
| `bytes` | JSON string containing base64 | `"iVBORw0KGgo..."` |
| null-valued | JSON `null` (four bytes) | `null` |

A zero-length payload MUST NOT be published to signify a null value: it is reserved for clearing a retained value (§6.5) and would be indistinguishable from message deletion.

The payload carries no timestamp. Consumers requiring the observation time of a value MUST NOT use `V`; the authoritative timestamped record is `E` (§5). The topic identifies the quantity, and the quantity's type is declared once in the corresponding `M` message (§7).

### 6.3 Semantics

`V` MUST be published with retain true and QoS 0.

Retention provides the essential property that a subscriber connecting at any moment immediately receives the current value of everything, rather than waiting for the next change.

QoS 0 is required rather than merely permitted: a slow or stalled dashboard MUST NOT be able to apply backpressure to a publisher whose primary obligation is the `E` stream.

The bare-scalar payload is a deliberate exception to §4.1's JSON-object convention. `V` is the only stream a human is expected to read directly with a generic MQTT tool, and the only stream whose payload's meaning is fully determined by its topic. The envelope carried by other streams would add noise without adding information a consumer cannot already obtain from `M` (§7) and `STATUS` (§9.2).

### 6.4 Derivation from `E`

`V` MUST be derived from the same observations as `E`, and MUST be coalesced: where several events for one quantity occur within a batching window, only the latest is published to `V`.

Coalescing bounds `V` publication to one message per quantity per window regardless of the underlying event rate.

### 6.5 Staleness

Consumers determining publisher liveness MUST use the corresponding `CAST/STATUS/<publisher-path>` topic (§9.2). A retained `V` value from an offline publisher is stale by definition; the payload alone gives no indication of its own age.

Where MQTT 5 is in use, publishers SHOULD set a message expiry interval on `V` messages, of a few multiples of the snapshot interval. This causes the broker to discard stale retained values automatically and is the cleanest available solution to the stale-retained-value problem.

Publishers SHOULD clear their retained `V` values on orderly shutdown, by publishing a zero-length payload to each topic.

### 6.6 Consumer obligations

Consumers MUST NOT ingest `V` into persistent storage. Doing so double-writes data already present in `E`, at lower fidelity and without sequence numbers.

Publishers MAY suppress `V` publication for individual quantities — for example, user-interface state such as window geometry or plot colour maps — and SHOULD do so where such quantities would otherwise dominate the namespace.

---

## 7. The `M` stream: quantity metadata

### 7.1 Purpose

`M` declares the existence, meaning, and structure of each quantity. It is the mechanism by which the protocol is self-describing: a consumer with no prior knowledge subscribes to `CAST/M/#` and receives, immediately and without waiting for any quantity to change, the full description of every quantity in the namespace including the publisher-device-quantity decomposition that the topic itself does not encode.

### 7.2 Topic and payload

```
CAST/M/mf/inorganic/spinbot/sf/hardware/attocube-stage/x_position
```

```json
{
  "sv": 1,
  "path": "mf/inorganic/spinbot/sf/hardware/attocube-stage/x_position",
  "dev": "mf/inorganic/spinbot/sf/hardware/attocube-stage",
  "dtype": "float",
  "unit": "m",
  "standard_name": "crucible_cast:stage_position_x",
  "label": "X position",
  "ro": true,
  "vmin": -5.0e-3,
  "vmax": 5.0e-3,
  "deadband": 1.0e-9,
  "ut": 60,
  "ut_agg": "mean",
  "since": 1756040400.0
}
```

### 7.3 Fields

| Field | Required | Description |
|---|---|---|
| `sv` | yes | Schema version |
| `path` | yes | Full quantity path; MUST equal the topic's path component |
| `dtype` | yes | One of `float`, `int`, `bool`, `str`, `bytes` |
| `unit` | yes for numeric | UCUM unit string; `1` for dimensionless. See §7.5 |
| `standard_name` | no | Controlled vocabulary term; see §7.5 |
| `label` | no | Human-readable display name |
| `ro` | yes | `true` if read-only; see §7.4 |
| `vmin`, `vmax` | no | Expected range |
| `choices` | no | Array of permitted values for enumerated quantities |
| `deadband` | no | Suppression threshold, in units of `unit` (§5.10) |
| `ut` | no | Maximum expected interval between events, in seconds; see §7.6 |
| `ut_agg` | no | Aggregation applied to `ut`-triggered emissions when a deadband is set; see §7.6 |
| `s` | no | `true` if the quantity is a cumulative sum rather than an instantaneous value; see §7.6 |
| `cal` | no | Per-channel calibration record; see §7.6 |
| `since` | yes | Time at which this definition became effective |
| `dev` | no | Device path (§8); MUST be a proper prefix of `path`. Omitted for publisher-internal quantities (§14) |

`dev` is a consumer convenience: it names the `D`-registered device this quantity belongs to when one exists. Consumers MAY equivalently derive the device by finding the longest `D` path that is a proper prefix of `path` (§3.5). No `pub` or `q` field is carried: the publisher path is the topic prefix (`CAST/M/<publisher-path>/...`) and the quantity-local segment is what remains of `path` after `dev` (or the publisher path, when no `dev` is registered).

### 7.4 The `ro` field

`ro` distinguishes a commanded setpoint (`false`) from a hardware readback (`true`).

This is the most operationally significant field in the metadata. Reconstructing what happened during an experiment requires knowing whether a recorded value is what the operator requested or what the instrument actually did, and the two frequently differ.

### 7.5 Units and vocabularies

`unit` MUST be a valid UCUM unit string. The convention is fixed by this specification; publishers MUST NOT declare an alternative. UCUM was chosen over UDUNITS-2 for consistency with SenML (RFC 8428) and for its unambiguous grammar; fixing one convention removes the need for consumers to chase a per-publisher declaration to interpret a unit string. Ad-hoc unit strings defeat the purpose of recording units at all.

Publishers SHOULD use SI base or derived units and scale values accordingly, rather than introducing prefixed units. A position in metres with value `1.244e-5` is preferable to a position in micrometres.

`standard_name` SHOULD be populated where a CF Standard Names term exists. Where none exists, a locally-namespaced term prefixed `crucible_cast:` SHOULD be used. The purpose is to make questions such as "every temperature channel in the facility" answerable without pattern-matching on names.

### 7.6 Semantics

`M` MUST be published with retain true and QoS 1.

Publishers MUST publish `M` for every quantity on connection, before publishing any events for that quantity.

Publishers MUST republish `M` when any field changes, with `since` updated. A change to `unit`, `dtype`, or the meaning of a quantity SHOULD instead be represented as a new quantity with a new path, since silently redefining a quantity corrupts historical interpretation.

Publishers SHOULD clear retained `M` messages for quantities that cease to exist, by publishing a zero-length payload.

**`ut` (upper time).** The maximum interval within which the publisher is expected to emit an event for this quantity. Its precise meaning depends on whether a deadband is declared: with a `deadband`, `ut` is the forced-emission bound (§5.10) — the value MUST be re-emitted at least this often even if unchanged; without a `deadband`, `ut` is the nominal sampling interval — the interval at which the source produces observations. In both cases, absence of an event beyond `ut` means the source is late, not that the value is steady. Consumers use `ut` uniformly for staleness alerts, and downstream storage uses it as the gap-fill horizon (§13). `ut` replaces the earlier per-device `interval_s` and per-quantity `deadband_max_s`: those were three names for one fact, and a device with multiple channels updating at different rates could not express itself with a single per-device interval.

**`ut_agg` (upper-time aggregation).** Optional. Names a summary statistic the publisher applies to the samples observed within a `ut` window, and emits in place of the raw current sample when the `ut` bound forces an emission (§5.10). Defined values: `"mean"` — arithmetic mean of samples observed since the previous emission. Only meaningful in combination with a `deadband`: without one, every sample is emitted directly and no aggregation window exists. Deadband-exceedance emissions carry the raw outlier regardless of `ut_agg`, so excursions remain observable in `E`; the aggregation applies only to heartbeat emissions and to the corresponding retained `V` update, which represents the settled reading between excursions. Consumers reading `E` MUST NOT assume every event is a raw sample when `ut_agg` is declared; events driven by the `ut` heartbeat carry the aggregated value and are distinguishable only by their inter-arrival timing relative to `ut`. Additional aggregation functions may be added in later revisions; consumers encountering an unrecognised value SHOULD treat the quantity as if `ut_agg` were absent (heartbeat carries a raw sample) and flag the quantity for review.

**`s` (sum).** Present and `true` when the quantity is a cumulative counter — `_pub/events_published` (§14.1), `_dev/errors` (§14.2), a total energy accumulator — rather than an instantaneous reading. Consumers computing rates require this distinction, and reconstruction on a regular grid (§13) must use monotonic-difference rather than last-observation-carried-forward for cumulative quantities. Absence means instantaneous. The name and semantics follow SenML (RFC 8428).

**`cal` (calibration).** Optional per-channel calibration record. Present only when a specific quantity applies calibration coefficients distinct from any device-wide calibration reference on `D` (§8.3). Its structure is not standardised by this specification; publishers SHOULD carry at least the coefficient values and the reference to the calibration procedure they came from. This handles the common case of a multi-channel ADC or lock-in amplifier where each channel has its own gain and offset while sharing a single calibration report at the device level.

### 7.7 Consumer obligations

Because `M` messages are retained, a consumer receives the entire set on every reconnection. Consumers ingesting `M` into storage MUST make ingestion idempotent — for example, by a uniqueness constraint on `(path, since)` — or they will accumulate duplicate rows at every reconnection.

---

## 8. The `D` stream: device metadata

### 8.1 Purpose

`D` describes physical devices, carrying the attributes that belong to hardware rather than to individual quantities: identity, model, firmware, calibration, and location.

Separating `D` from `M` allows a sensor to be relocated or recalibrated without republishing metadata for each of its quantities, and allows a device's history to survive a change in which publisher reports for it.

### 8.2 Topic and payload

```
CAST/D/mf/inorganic/spinbot/sf/hardware/attocube-stage
```

```json
{
  "sv": 1,
  "path": "mf/inorganic/spinbot/sf/hardware/attocube-stage",
  "label": "Attocube XY stage",
  "model": "Attocube ANPx101",
  "serial": "AN-2019-4471",
  "fw": "2.3.1",
  "location": "spinbot enclosure, optical table B",
  "clock": "none",
  "cal_date": "2026-03-14",
  "cal_ref": "cal/2026/attocube-4471.pdf",
  "since": 1756040400.0
}
```

### 8.3 Fields

| Field | Required | Description |
|---|---|---|
| `sv` | yes | Schema version |
| `path` | yes | Device path; MUST equal the topic's path component and MUST be a proper prefix of every `M`/`E` path attributed to this device |
| `since` | yes | Time at which this definition became effective |
| `model` | yes | Manufacturer and model designation |
| `label` | no | Human-readable display name, distinct from `location` |
| `serial` | no | Hardware serial number |
| `fw` | no | Firmware or driver version |
| `location` | no | Human-readable physical location |
| `clock` | no | Device's nominal timekeeping capability: `ntp`, `ptp`, `rtc`, or `none`. See §5.7 |
| `cal_date` | no | Date of last calibration, ISO 8601 |
| `cal_ref` | no | Reference to calibration record |

`clock` is a declared, static property of the hardware — what the device *can* provide under ideal conditions. It is not `tsrc` and does not substitute for it: `tsrc` (§5.7) reports what actually happened per event, which may be `local` or `none` on a device whose declared `clock` is `ntp` if that discipline lapses. A bridge consults `clock` when deciding what `tsrc` to stamp on a bridged device's events.

Sampling cadence is not declared here. Where the fact is per-channel — a multichannel logger with different rates per channel — it belongs on `M.ut` (§7.6). Where a device has a single global cadence, its channels' `ut` values will simply agree.

As with `M` (§7.3), no `pub` field is carried: the publisher path is the topic prefix (`CAST/D/<publisher-path>/...`) and is by construction (§3.5) a proper prefix of `path`. Publisher–device binding is authoritative in `P.devices` (§9.1); D carries no reverse pointer, because a device outlives the publisher currently reporting for it.

### 8.4 Location as metadata

Physical location MUST be carried in `D`, not in the topic path.

Location is mutable; identity is not. Encoding location in the topic means that relocating a sensor changes its topic, orphans its retained messages at the old path, and splits its history across two branches with nothing linking them. Device paths SHOULD therefore be derived from stable hardware identity — a MAC address suffix, a serial number — rather than from position or function.

This constraint applies to the device path segment specifically. The enclosing publisher path may legitimately encode facility and area, since a publisher is a software installation on a particular machine.

### 8.5 Semantics

`D` MUST be published with retain true and QoS 1, on connection and on change, with the same idempotency and clearing obligations as `M` (§7.6, §7.7).

---

## 9. Publisher metadata: `P` and `STATUS`

Two retained streams describe the publisher process: `P` carries declared, static description (§9.1), and `STATUS` carries the one observed fact about the publisher — its liveness — that the publisher is structurally incapable of publishing about itself (§2.1, §9.2). Every field once carried by `STATUS` other than `state` and its timestamp has moved to `P`.

### 9.1 The `P` stream: publisher description

#### 9.1.1 Purpose

`P` describes the publisher process: which software is running, its version, the client identifier it holds, its batching and snapshotting cadence, and — authoritatively — the list of devices it reports for. `P` is what a consumer subscribes to at startup to enumerate publishers and their devices; a wildcard subscription to `CAST/P/#` returns the full picture immediately because `P` is retained.

#### 9.1.2 Topic and payload

```
CAST/P/mf/inorganic/spinbot/sf
```

```json
{
  "sv": 1,
  "since": 1756040400.0,
  "host": "spinbot-ctrl",
  "client_id": "sf-spinbot-01",
  "app": "ScopeFoundry",
  "app_version": "2.1.0",
  "crucible_cast_lib": "1.0.3",
  "snap_interval_s": 60,
  "batch_ms": 100,
  "devices": [
    "mf/inorganic/spinbot/sf/hardware/attocube-stage",
    "mf/inorganic/spinbot/sf/hardware/power-meter"
  ]
}
```

The publisher path is carried by the topic and is not duplicated in the payload (§3.5). `t` is not required because `P` is retained and the meaningful "when" is `since`, not the publication instant.

#### 9.1.3 Fields

| Field | Required | Description |
|---|---|---|
| `sv` | yes | Schema version |
| `since` | yes | Time at which this description became effective |
| `host` | no | Hostname of the machine running the publisher |
| `client_id` | no | MQTT client identifier |
| `app` | no | Name of the publishing application |
| `app_version` | no | Version of the publishing application |
| `crucible_cast_lib` | no | Version of the CAST library implementing this protocol |
| `snap_interval_s` | yes | Nominal snapshot interval (§5.8) |
| `batch_ms` | no | Nominal event-batching window (§5.11) |
| `devices` | yes | Array of device paths this publisher reports for |

`devices` is authoritative for the publisher–device binding. It MUST list every device path that appears in any `D` message from this publisher, and MUST NOT list the publisher's own `_pub` reserved segment (§14.1) — `_pub` is not a device, and its location is fixed at `<pub>/_pub`, so consumers wanting publisher self-monitoring subscribe there directly without enumeration. A device may migrate between publishers over its lifetime; `P.devices` records the current binding and `E`'s topic prefix records the historical binding. `D` carries no reverse pointer for the same reason (§8.3).

#### 9.1.4 Semantics

`P` MUST be published with retain true and QoS 1.

Publishers MUST publish `P` on connection, before publishing any `E`, `M`, `D`, or `STATUS`. A consumer that has received `P` knows what devices to expect, how often to expect snapshots, and what software it is talking to.

Publishers MUST republish `P` when any field changes, with `since` updated. In particular, `devices` MUST be updated whenever the set of reported devices changes.

Publishers SHOULD clear their retained `P` message on orderly shutdown, by publishing a zero-length payload.

### 9.2 The `STATUS` stream: publisher liveness

#### 9.2.1 Purpose

`STATUS` allows consumers to distinguish "the publisher is offline" from "no quantity has changed", which is otherwise indistinguishable in a change-only protocol.

`STATUS` carries only what the last-will mechanism forces it to carry. Its structure is fixed at connect time and MUST remain valid for however long the session lasts, because the payload the broker eventually emits was registered before any of the session's events occurred. Fields whose value could plausibly change during a session — versions, cadences, device lists — belong on `P` (§9.1), not here.

#### 9.2.2 Topic and payload

```
CAST/STATUS/mf/inorganic/spinbot/sf
```

Online:

```json
{"sv": 1, "state": "online", "t": 1756040400.0}
```

Offline, published as the last-will message:

```json
{"sv": 1, "state": "offline"}
```

The publisher path is carried by the topic (`CAST/STATUS/<publisher-path>`) and is not duplicated in the payload. The offline form omits `t` because the broker publishes it at an unknown future time and cannot supply a meaningful observation timestamp.

#### 9.2.3 Fields

| Field | Required | Description |
|---|---|---|
| `sv` | yes | Schema version |
| `state` | yes | `"online"` or `"offline"` |
| `t` | online only | Timestamp at which the publisher declared itself online |

#### 9.2.4 Semantics

`STATUS` MUST be published with retain true and QoS 1.

Publishers MUST register the offline payload as the MQTT last-will message before connecting, so that unclean disconnection is reported by the broker.

Publishers MUST publish the online payload immediately after connecting and after publishing `P`, `D`, and `M`. The ordering matters: a consumer receiving `state: online` uses it as a signal that the publisher's declared metadata is now current, so the metadata must have arrived first.

Publishers SHOULD publish the offline payload explicitly on orderly shutdown.

---

## 10. The `FILE` stream: bulk data notification

### 10.1 Purpose

MQTT is unsuitable for payloads above a few hundred kilobytes, and time-series storage is unsuitable for array data. Instruments producing spectra, waveforms, images, or measurement datasets MUST write those to a file in an appropriate format — HDF5, NetCDF, or Zarr — and publish only a notification.

### 10.2 Topic and payload

```
CAST/FILE/mf/inorganic/spinbot/sf
```

```json
{
  "sv": 1,
  "t": 1756040998.4,
  "event": "closed",
  "path": "/data/2026-08-24/apd_scan_4471.h5",
  "uri": "gs://crucible-cast-bulk/2026-08-24/apd_scan_4471.h5",
  "run_id": "4471",
  "bytes": 184320512,
  "sha256": "9f2c...",
  "format": "hdf5",
  "dev_path": "mf/inorganic/spinbot/sf/measurement/apd-scan"
}
```

`event` is one of `opened`, `closed`, or `archived`. The publisher is identified by the topic (`CAST/FILE/<publisher-path>`) and is not duplicated in the payload. `dev_path`, when present, associates the file with a specific registered device.

### 10.3 Relationship to `run_id`

Where a publisher associates events with an experimental run, it SHOULD include `run_id` in `FILE` notifications and SHOULD publish `run_id` as a quantity, so that the value of `run_id` at any instant is recoverable from the event stream.

This provides bidirectional linkage: the continuous telemetry record identifies which run was active at any time, and the bulk data file identifies which run it belongs to. The join between instrument configuration and measurement data is thereby expressible as a query.

---

## 11. The `CMD` stream: reserved

`CMD` is reserved for setpoint writes to quantities whose `M` metadata declares `"ro": false`.

```
CAST/CMD/<quantity-path>
```

Command semantics are not specified in this version. The namespace is reserved so that write access can be granted separately from read access in broker access control from the outset.

**Commands MUST NOT be used for safety interlocking.** A command path traverses TCP, a broker, and one or more subscriber processes with no bounded latency guarantee at any stage, and does not function when the network or the subscriber is unavailable. Interlocks MUST be implemented in hardware or in instrument firmware.

---

## 12. The registry

### 12.1 Purpose

The registry is the authoritative record of which publishers, devices, and quantities exist, independent of whether they are currently connected. It is populated from the `M`, `D`, and `P` streams and persists their content.

The retained metadata streams provide current state; the registry provides history. A quantity's unit two years ago is recoverable only from the registry.

### 12.2 Structure

The registry SHOULD follow the entity separation of OGC SensorThings, adapted:

| Table | Corresponds to | Key |
|---|---|---|
| `publishers` | `P` | publisher path (topic-derived), `since` |
| `devices` | `D` | `path`, `since` |
| `quantities` | `M` | `path`, `since` |

Metadata rows are versioned by `since` rather than updated in place, so that historical interpretation remains available. Ingestion MUST be idempotent on the natural key.

### 12.3 Prefix-freedom validation

The registry is the point at which §3.4 is enforced. A publisher's startup validation SHOULD query the registry, and a periodic job SHOULD verify the constraint across all registered paths and alert on violation.

---

## 13. Storage schema (informative)

The following schema is recommended and is not normative. It reflects the payload structure directly, using column names that match the JSON wire format (§4.3, §5) 1:1 with the single exception of `null` (renamed to `is_null` to avoid the SQL reserved keyword).

```sql
CREATE TABLE lq_events (
  time        TIMESTAMPTZ NOT NULL,   -- observation timestamp t (§4.2, §5.5)
  path        TEXT NOT NULL,          -- full quantity path (§3.5)
  v           DOUBLE PRECISION,       -- numeric value (§4.3, §4.4)
  vb          BOOLEAN,                -- boolean value (§4.3)
  vs          TEXT,                   -- UTF-8 string value (§4.3)
  vd          TEXT,                   -- base64-encoded binary value (§4.3)
  is_null     BOOLEAN NOT NULL DEFAULT FALSE, -- true if quantity has no current value (renamed from 'null')
  snap        BOOLEAN NOT NULL DEFAULT FALSE, -- true if batch is a full snapshot (§5.8)
  seq         BIGINT,                 -- monotonic batch sequence counter (§5.6)
  sid         BIGINT,                 -- atomic sample identifier (§5.9)
  tsrc        SMALLINT NOT NULL,      -- clock provenance code (§5.7, see tsrc_types)
  run_id      TEXT,                   -- optional experimental run id (§10.3)
  ingest_time TIMESTAMPTZ NOT NULL DEFAULT now()
);

SELECT create_hypertable('lq_events', 'time');
CREATE INDEX ON lq_events (path, time DESC);
-- text_pattern_ops enables efficient prefix scans on the hierarchy,
-- e.g. `WHERE path LIKE 'mf/inorganic/spinbot/sf/%'`. If the
-- deployment prefers `ltree`, cast path to ltree in a generated
-- column and index that instead.
CREATE INDEX ON lq_events (path text_pattern_ops, time DESC);

ALTER TABLE lq_events SET (
  timescaledb.compress,
  timescaledb.compress_segmentby = 'path',
  timescaledb.compress_orderby   = 'time DESC'
);
```

No `pub_path` or `dev_path` column is stored, because §3.5 makes both derivable from `path` via prefix match against the registry (§12). A materialised view or generated column may cache the join if a workload requires it, but the ground truth is the single `path`.

Three query patterns follow directly. Reconstructing a quantity on a regular grid uses last-observation-carried-forward:

```sql
SELECT time_bucket_gapfill('1 s', time) AS t,
       locf(last(v, time)) AS value
FROM lq_events
WHERE path = $1 AND time BETWEEN $2 AND $3
GROUP BY t ORDER BY t;
```

Reconstructing full publisher state at an instant is bounded by the snapshot interval. A publisher's quantities are those whose `path` starts with the publisher path:

```sql
SELECT DISTINCT ON (path) path, time, v, vb, vs, vd, is_null
FROM lq_events
WHERE path LIKE $1 || '/%' AND time <= $2 AND time > $2 - INTERVAL '2 minutes'
ORDER BY path, time DESC;
```

Recovering an atomic multi-channel sample is an exact-equality grouping on `sid`, not a tolerance join. Selection by device is by prefix match on the device path:

```sql
SELECT time, sid,
       max(v) FILTER (WHERE path LIKE '%/temp_c')       AS temp_c,
       max(v) FILTER (WHERE path LIKE '%/humidity_pct') AS humidity_pct
FROM lq_events
WHERE path LIKE $1 || '/%' AND time BETWEEN $2 AND $3
GROUP BY time, sid;
```

---

## 14. Reserved namespaces for protocol-internal quantities

Two path segments are reserved for observed quantities that describe the CAST infrastructure itself rather than scientific data: `_pub` immediately following a publisher path, and `_dev` immediately following any registered device path. Both exist because the correct place for observed facts is the event stream (§2.1), not a metadata document.

### 14.1 Publisher self-monitoring: `_pub`

Every publisher MUST report its own health as quantities under the path prefix `<pub>/_pub`:

| Quantity | Type | `s` | Description |
|---|---|---|---|
| `events_published` | int | true | Cumulative event count |
| `batches_published` | int | true | Cumulative batch count |
| `events_dropped` | int | true | Events discarded due to queue overflow |
| `queue_depth` | int | — | Current outbound queue depth (instantaneous) |
| `reconnects` | int | true | Cumulative reconnection count |
| `last_snapshot_t` | float | — | Timestamp of most recent snapshot |

The `s` column indicates the value of the `s` (sum) field in each quantity's `M` metadata (§7.6). Cumulative counters MUST declare `s: true` so consumers computing rates use monotonic-difference rather than last-observation-carried-forward.

`_pub` is a reserved path segment, not a device: the publisher MUST NOT publish a `D` message for `<pub>/_pub`, MUST NOT list `<pub>/_pub` in `P.devices` (§9.1), and consumers MUST NOT treat any quantity under this prefix as belonging to a registered device. `M` messages for these quantities carry no `dev` field (§7.3). Because `_pub` sits at a well-known location immediately below the publisher path, consumers wanting self-monitoring subscribe to `CAST/{E,V,M}/<pub>/_pub/#` directly rather than enumerating it. This distinguishes publisher-internal telemetry — which lives and dies with the publisher process — from device state, which persists independently.

### 14.2 Device liveness: `_dev`

For every device path listed in `P.devices`, a publisher MUST report device liveness as quantities under the path prefix `<dev>/_dev`:

| Quantity | Type | `s` | Description |
|---|---|---|---|
| `online` | bool | — | `true` if the device is currently responsive to the publisher |
| `last_seen` | float | — | Timestamp of last successful communication with the device |
| `errors` | int | true | Cumulative communication failures |

For a bridge, this is the mechanism that distinguishes bridge failure from single-sensor failure. `CAST/STATUS/mf/b67/env-bridge` going offline means every bridged sensor is dark. `mf/b67/env-bridge/bme-a4c1/_dev/online` going `false` while STATUS remains online means one battery died. For instrument-control software, it is the mechanism by which a powered-off translation stage is visible as such while the application keeps running.

`_dev` quantities are ordinary device quantities in every other respect. Their `M` messages carry the enclosing `dev` field (§7.3); they are covered by the device's `D` registration (§8); prefix-freedom (§3.4) applies as elsewhere.

A subtlety: because `_dev` values are `V`-retained (§6), a subscriber connecting after a publisher has gone offline will receive stale liveness values that no longer reflect reality. Consumers MUST treat `_dev/*` values as valid only while the corresponding `CAST/STATUS/<pub>` is `online`; the same rule applies to any other retained value from an offline publisher (§6.5).

Bridges MUST additionally report per bridged device an `unmapped_messages` counter under `_dev/unmapped_messages` (`s: true`), counting third-party messages the bridge received but could not map to a CAST quantity.

The distinction from `_pub` is structural: `_pub` sits directly under the publisher path and describes the publisher process; `_dev` sits under a device path and describes the device. Both reservations are single-segment and apply only immediately following the qualifying path — a quantity segment literally named `_pub` or `_dev` elsewhere in the tree is not reserved.

### 14.3 Rationale

Self-reporting through the event stream means publisher and device health are subject to the same storage, alerting, and archival as the scientific data, and require no separate monitoring infrastructure. The declared-versus-observed split (§2.1) is why these are quantities and not metadata fields.

---

## 15. Consumer roles

### 15.1 Archiver

The archiver subscribes to `CAST/#` and writes every received message verbatim to append-only storage, without parsing payloads.

Its purpose is to preserve the received bytes independently of any interpretation. It protects against the failure mode in which a parsing or schema configuration silently discards or corrupts data, producing a database that appears complete and is not.

The archiver MUST NOT parse payloads; a malformed payload is precisely the message most worth preserving. It MUST record the receive time, topic, QoS, and retain flag alongside the payload. It MUST NOT depend on any database. It MUST use its own client identifier and MUST run as a separate process from any other consumer.

Line-oriented JSON is RECOMMENDED for the archival format, because it is append-only and remains readable when truncated. Compression SHOULD be applied on file rotation rather than during writing, so that an interrupted write costs at most one line.

### 15.2 Ingester

The ingester subscribes to `CAST/E/#` only, and writes to persistent time-series storage.

It MUST NOT subscribe to `V`, which would double-write, nor to `#`, which would receive the full retained set on every reconnection.

It SHOULD use a stable client identifier with a persistent session, so that the broker queues during restarts.

It MAY additionally subscribe to `CAST/M/#`, `CAST/D/#`, `CAST/P/#`, and `CAST/STATUS/#` to populate the registry, subject to the idempotency requirement of §7.7.

### 15.3 Live consumers

Dashboards and interactive tools subscribe to `CAST/V/#` or narrower filters, and to `CAST/M/#` for units and labels, and to `CAST/STATUS/#` for liveness.

Live consumers MUST NOT be relied upon for completeness and MUST NOT write to persistent storage.

### 15.4 Bridges

A bridge subscribes to a third-party namespace and republishes into CAST. Bridges are required where device firmware cannot be configured to publish CAST natively.

Where firmware is configurable — as with ESPHome or Tasmota — direct publication is RECOMMENDED over bridging, as it removes a process from the durable path.

A bridge MUST set `tsrc` to `bridge` where it assigns timestamps itself. It MUST declare the devices it reports for in `P.devices` (§9.1) — `STATUS` (§9.2) carries only liveness and no device list. It MUST report per-device liveness separately from its own via `_dev` quantities (§14.2), since a bridge failure and a sensor failure are distinct events. Where a bridged device publishes channels on separate topics, the bridge MUST collect them into a single event batch with a shared timestamp and `sid`, applying a bounded debounce window.

Bridged devices are placed under the bridge's publisher path, following the structural hierarchy of §3.5. For a bridge at `mf/b67/_/shelly-bridge`, a bridged BME sensor might have path `mf/b67/_/shelly-bridge/bme-a4c1` with quantities `.../bme-a4c1/temp_c` and `.../bme-a4c1/humidity_pct`. `D` metadata for `mf/b67/_/shelly-bridge/bme-a4c1` carries the sensor's own `serial`, `model`, and calibration details; the bridge itself is identified only by its publisher path in the `STATUS` topic.

Bridges SHOULD run as dedicated services, one per third-party protocol, rather than as flows within a general-purpose automation tool subject to interactive editing.

---

## 16. Broker configuration

The broker MUST enable persistence.

`max_queued_messages` MUST be raised substantially above the Mosquitto default of 1000, which silently discards beyond that limit and defeats persistent sessions for any consumer restart of meaningful duration.

Access control SHOULD grant each publisher write access only to its own path prefix across the stream classes it uses:

```
user spinbot-sf
topic write CAST/E/mf/inorganic/spinbot/sf
topic write CAST/V/mf/inorganic/spinbot/sf/#
topic write CAST/M/mf/inorganic/spinbot/sf/#
topic write CAST/D/mf/inorganic/spinbot/sf/#
topic write CAST/P/mf/inorganic/spinbot/sf
topic write CAST/STATUS/mf/inorganic/spinbot/sf
topic write CAST/FILE/mf/inorganic/spinbot/sf
```

Embedded sensors SHOULD have no read access. `CMD` write access MUST be granted separately and only to authorised control clients.

MQTT 5 is RECOMMENDED where all clients support it, principally for message expiry intervals (§6.5). Note that this precludes NATS as a broker at the time of writing, as its MQTT support is limited to 3.1.1.

---

## 17. Conformance

A conforming publisher MUST implement §3 (topic construction and validation), §4 (payload conventions), §5 (`E`), §7 (`M`), §9.1 (`P`), §9.2 (`STATUS`), §14.1 (`_pub` self-monitoring), and §14.2 (`_dev` liveness for every declared device). It SHOULD implement §6 (`V`) and §8 (`D`).

A conforming ingester MUST implement §15.2 and MUST preserve `seq`, `sid`, `tsrc`, and `snap`.

A conforming archiver MUST implement §15.1.

Publishers SHOULD be implemented against a shared library that owns topic construction, batching, the E/V/M/D fan-out, sequence and sample numbering, deadband evaluation, and type coercion. Reimplementing these per publisher is the primary mechanism by which the specification will drift.

---

## Appendix A: Reserved and future considerations

The following are deliberately unspecified in version 1 and are noted so that implementers do not foreclose them.

**Command semantics** (§11): the request-response pattern, acknowledgement, and authorisation model for `CMD`.

**Payload alternatives:** SenML (RFC 8428) is structurally close to the `E` payload and its typed value fields map directly onto §4.3. A future version may define a SenML-conformant encoding. Implementers SHOULD NOT introduce alternative encodings ad hoc.

**Transport migration:** NATS with JetStream would provide durable replay of the `E` stream while accepting existing MQTT clients unchanged. The topic-to-subject mapping requires attention to segments containing `.`, which NATS treats as a separator. This is a plausible future direction if replay from the archive becomes a routine operation rather than a recovery mechanism.

**Schema validation:** JSON Schema documents for each payload class SHOULD be maintained alongside this specification and enforced at ingest, so that a malformed publisher produces an alert rather than silent nulls.