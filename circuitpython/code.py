# BME688 environmental publisher for Crucible CAST v1.0.
#
# Reads temperature and humidity from a Bosch BME688 over I2C and publishes
# them to an MQTT broker under the CAST topic namespace, with the sensor
# reading treated as a single atomic sample (shared t and sid).
#
# Requires the following libraries in /lib:
#   - adafruit_bme680        (drives BME680 and BME688)
#   - adafruit_minimqtt
#   - adafruit_connection_manager
#
# Configuration goes in settings.toml (see settings.toml.example).

import time
import os
import board
import busio
import wifi
import socketpool
import ssl

import adafruit_bme680
from adafruit_minimqtt.adafruit_minimqtt import MQTT

import crucible_cast


# ---- configuration -------------------------------------------------------

SSID       = os.getenv("WIFI_SSID")
PASSWORD   = os.getenv("WIFI_PASSWORD")
BROKER     = os.getenv("MQTT_BROKER")
BROKER_PORT = int(os.getenv("MQTT_PORT") or 1883)
MQTT_USER  = os.getenv("MQTT_USER")
MQTT_PASS  = os.getenv("MQTT_PASS")
USE_TLS    = (os.getenv("MQTT_TLS") or "false").lower() == "true"

# Publisher identity. Device paths should be derived from stable hardware
# identity, not location (§8.4) — the MAC suffix is a reasonable stand-in.
MAC_SUFFIX = "".join("%02x" % b for b in wifi.radio.mac_address[-3:])
PUB_PATH   = os.getenv("CAST_PUB") or ("mf/env/bme688-" + MAC_SUFFIX)
DEV_PATH   = PUB_PATH + "/sensor"
LOCATION   = os.getenv("CAST_LOCATION") or "unspecified"

SAMPLE_PERIOD_S  = float(os.getenv("SAMPLE_PERIOD_S") or 5.0)
SNAP_INTERVAL_S  = int(os.getenv("SNAP_INTERVAL_S") or 60)
BME_I2C_ADDRESS  = int(os.getenv("BME_I2C_ADDRESS") or 0x77)

TEMP_PATH = DEV_PATH + "/temperature"
HUM_PATH  = DEV_PATH + "/humidity"


# ---- I2C + sensor --------------------------------------------------------

i2c = busio.I2C(board.SCL, board.SDA)
bme = adafruit_bme680.Adafruit_BME680_I2C(i2c, address=BME_I2C_ADDRESS)


# ---- WiFi + MQTT ---------------------------------------------------------

print("Connecting to WiFi:", SSID)
wifi.radio.connect(SSID, PASSWORD)
print("IP:", wifi.radio.ipv4_address)

pool = socketpool.SocketPool(wifi.radio)
client_id = "crucible-cast-" + MAC_SUFFIX

mqtt = MQTT(
    broker=BROKER,
    port=BROKER_PORT,
    username=MQTT_USER,
    password=MQTT_PASS,
    client_id=client_id,
    socket_pool=pool,
    ssl_context=ssl.create_default_context() if USE_TLS else None,
    is_ssl=USE_TLS,
)


# ---- CAST publisher ---------------------------------------------------

pub = crucible_cast.Publisher(
    mqtt_client=mqtt,
    pub_path=PUB_PATH,
    host="esp32-" + MAC_SUFFIX,
    app="bme688-env",
    app_version="0.1.0",
    # ESP32 has no NTP unless explicitly synced; be honest about the clock.
    tsrc="local",
    snap_interval_s=SNAP_INTERVAL_S,
    client_id=client_id,
)

pub.add_device(crucible_cast.Device(
    path=DEV_PATH,
    model="Bosch BME688",
    location=LOCATION,
))

pub.add_quantity(crucible_cast.Quantity(
    path=TEMP_PATH, dev=DEV_PATH,
    dtype="float", unit="Cel",
    label="Air temperature",
    standard_name="crucible_cast:air_temperature",
    vmin=-40.0, vmax=85.0,
    deadband=0.05, ut=SNAP_INTERVAL_S,
))
pub.add_quantity(crucible_cast.Quantity(
    path=HUM_PATH, dev=DEV_PATH,
    dtype="float", unit="%",
    label="Relative humidity",
    standard_name="crucible_cast:relative_humidity",
    vmin=0.0, vmax=100.0,
    deadband=0.5, ut=SNAP_INTERVAL_S,
))


def connect_and_register():
    pub.setup_last_will()
    print("Connecting to broker %s:%d" % (BROKER, BROKER_PORT))
    # §5.12: stable client id + clean_session=false so the broker queues
    # QoS 1 traffic across reconnects.
    mqtt.connect(clean_session=False)
    pub.on_connect()


connect_and_register()


# ---- main loop -----------------------------------------------------------

next_sample = time.monotonic()

while True:
    try:
        mqtt.loop(timeout=0.1)
    except Exception as e:
        print("mqtt loop error:", e)
        try:
            mqtt.reconnect()
            pub.note_reconnect()
            pub.on_connect()
        except Exception as e2:
            print("reconnect failed:", e2)
            time.sleep(2)
        continue

    now = time.monotonic()
    if now >= next_sample:
        next_sample = now + SAMPLE_PERIOD_S
        try:
            # §5.9: read once, timestamp once. Publisher.sample() assigns
            # a shared sid and evaluates deadband across the whole sample.
            t = time.time()
            temp = bme.temperature
            hum = bme.humidity
        except Exception as e:
            print("sensor read error:", e)
            continue
        pub.sample({TEMP_PATH: temp, HUM_PATH: hum}, t=t)

    try:
        pub.tick()
    except Exception as e:
        # Pending events stay queued (flush rolls back seq on failure);
        # force a reconnect so the next tick can drain them.
        print("publish error:", e)
        try:
            mqtt.reconnect()
            pub.note_reconnect()
            pub.on_connect()
        except Exception as e2:
            print("reconnect failed:", e2)
            time.sleep(2)
