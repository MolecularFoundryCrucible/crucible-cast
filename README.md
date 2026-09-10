# Crucible CAST

Reference implementation of **Crucible CAST** (Acquisition and Sensor Telemetry), an MQTT-based protocol for publishing, distributing, and archiving telemetry from scientific instruments and environmental sensors.

The protocol itself is specified in [crucible-cast-spec.md](crucible-cast-spec.md). This repository contains publishers, a broker-cleanup utility, and worked examples.

## Contents

- [crucible-cast-spec.md](crucible-cast-spec.md) — the protocol specification (v1.0-draft).
- [scopefoundry/](scopefoundry/) — a [ScopeFoundry](https://github.com/ScopeFoundry/ScopeFoundry) `HardwareComponent` that bridges LoggedQuantities onto CAST topics.
  - [crucible_cast_publisher_hw.py](scopefoundry/crucible_cast_publisher_hw.py) — the publisher component.
  - [example_app.py](scopefoundry/example_app.py) — a minimal microscope app wiring up a dummy stage.
  - [test_crucible_cast_publisher_hw.py](scopefoundry/test_crucible_cast_publisher_hw.py) — component tests.
- [circuitpython/](circuitpython/) — a CircuitPython publisher for embedded environmental sensors.
  - [code.py](circuitpython/code.py) — BME688 temperature/humidity publisher for an ESP32-class board.
  - [crucible_cast.py](circuitpython/crucible_cast.py) — the CAST publisher library, sized for MCU RAM.
  - [test_crucible_cast.py](circuitpython/test_crucible_cast.py) — library tests.
- [clear_mqtt_retained.py](clear_mqtt_retained.py) — utility that walks a topic filter and drops every retained message the broker returns. Useful during development when the retained metadata streams (`M`, `D`, `P`, `STATUS`) get stale.

## Setup

The desktop side uses [uv](https://docs.astral.sh/uv/):

```
uv sync
```

Copy [.env.example](.env.example) to `.env` and fill in broker credentials:

```
MQTT_BROKER=mqtt.mfdata.org
MQTT_PORT=8883
MQTT_TLS=true
MQTT_USER=
MQTT_PASS=
```

## Running the ScopeFoundry example

```
uv run python scopefoundry/example_app.py
```

Then in the ScopeFoundry UI, set the `crucible_cast_publisher` broker/port, tick `connected`, and change any LoggedQuantity. Follow the traffic with:

```
mosquitto_sub -h <broker> -v -t 'CAST/#'
```

## Running the CircuitPython publisher

Copy [circuitpython/](circuitpython/) contents onto the CIRCUITPY drive, then copy `settings.toml.example` to `settings.toml` and fill in WiFi and broker settings. The board publishes on boot.

Required CircuitPython libraries in `/lib`:

- `adafruit_bme680`
- `adafruit_minimqtt`
- `adafruit_connection_manager`

## Clearing retained state

To remove stale retained messages on MQTT broker (for example after spec changes):

```
uv run python clear_mqtt_retained.py
```

Reads the same `.env`. Defaults to `CAST/#`; override with `MQTT_CLEAR_TOPIC`.
