"""Clear all retained MQTT messages under a topic filter.

Reads broker/auth/TLS config from .env (see .env.example). Subscribes to the
filter, collects every retained topic that arrives within MQTT_CLEAR_DWELL_S,
then publishes a zero-byte retained payload to each so the broker drops the
retention.

Run:  uv run python clear_mqtt_retained.py
"""

import os
import ssl
import sys
import time

import paho.mqtt.client as mqtt
from dotenv import load_dotenv


def _bool(v, default=False):
    if v is None:
        return default
    return v.strip().lower() in ("1", "true", "yes", "on")


def main():
    load_dotenv()

    broker    = os.getenv("MQTT_BROKER", "127.0.0.1")
    port      = int(os.getenv("MQTT_PORT", "1883"))
    use_tls   = _bool(os.getenv("MQTT_TLS"))
    user      = os.getenv("MQTT_USER") or None
    password  = os.getenv("MQTT_PASS") or None
    topic     = os.getenv("MQTT_CLEAR_TOPIC", "CAST/#")
    dwell_s   = float(os.getenv("MQTT_CLEAR_DWELL_S", "3.0"))

    print(f"Clearing retained messages on {topic!r} from "
          f"{'mqtts' if use_tls else 'mqtt'}://{broker}:{port} "
          f"(dwell {dwell_s}s)")

    seen = set()
    last_msg_t = [time.monotonic()]

    def on_msg(client, userdata, m):
        if m.retain and m.topic not in seen:
            seen.add(m.topic)
            client.publish(m.topic, payload=None, qos=1, retain=True)
            last_msg_t[0] = time.monotonic()

    client = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2)
    client.on_message = on_msg
    if user:
        client.username_pw_set(user, password)
    if use_tls:
        # tls_set with no args uses the system CA bundle, which is what
        # mqtt.mfdata.org (a publicly-trusted cert) needs.
        client.tls_set(cert_reqs=ssl.CERT_REQUIRED, tls_version=ssl.PROTOCOL_TLS_CLIENT)

    try:
        client.connect(broker, port, keepalive=30)
    except Exception as e:
        print(f"connect failed: {e}", file=sys.stderr)
        sys.exit(1)

    client.subscribe(topic, qos=1)
    client.loop_start()

    # Wait for the retained flurry to go quiet. The broker delivers all
    # matching retained messages immediately after SUBSCRIBE, but there's
    # no protocol-level "done" marker — we watch for a quiet interval.
    deadline = time.monotonic() + dwell_s
    while time.monotonic() < deadline:
        time.sleep(0.1)
        # Extend the deadline if we're still receiving messages.
        if time.monotonic() - last_msg_t[0] < dwell_s:
            deadline = last_msg_t[0] + dwell_s

    client.loop_stop()
    try:
        client.disconnect()
    except Exception:
        pass

    print(f"cleared {len(seen)} retained topics")


if __name__ == "__main__":
    main()
