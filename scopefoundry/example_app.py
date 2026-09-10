"""
Minimal ScopeFoundry app demonstrating the Crucible CAST publisher HW component.

Run:

    uv run python scopefoundry/example_app.py

Then in the ScopeFoundry UI:
1. Under "Hardware", set ``crucible_cast_publisher`` broker/port to your MQTT
   broker (defaults to 127.0.0.1:1883).
2. Optionally adjust ``pub_path``.
3. Tick the ``connected`` checkbox on ``crucible_cast_publisher``.
4. Change any LQ (e.g. the dummy hardware's ``setpoint`` or the app's
   ``sample`` field) and watch CAST/E/... and CAST/V/... traffic on
   your broker.

To follow along with mosquitto_sub:

    mosquitto_sub -h 127.0.0.1 -v -t 'CAST/#'
"""

import sys
import time
import random

from ScopeFoundry import BaseMicroscopeApp, HardwareComponent
from ScopeFoundry.measurement import Measurement

# Ensure this file's directory is importable so crucible_cast_publisher_hw is found
# regardless of where the interpreter is launched from.
import pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from crucible_cast_publisher_hw import CrucibleCastPublisherHW


class DummyHW(HardwareComponent):
    """A stand-in hardware component: a setpoint and a noisy readback."""

    name = "dummy_stage"

    def setup(self):
        S = self.settings
        S.New("setpoint", dtype=float, initial=1e-9, unit="m",
              vmin=-1e-3, vmax=1e-3, si=True, description="Commanded X position")
        self.readback = S.New("readback", dtype=float, initial=0.0, unit="m", ro=True, si=True,
                         description="Measured X position")
        # A per-LQ CAST policy: only publish readback changes larger than 1 nm,
        # and force at least one event per minute (§5.10).
        self.readback.crucible_cast_deadband = 1e-9
        self.readback.crucible_cast_ut = 60
        self.readback.crucible_cast_ut_agg = "mean"
        self.readback.crucible_cast_standard_name = "crucible_cast:stage_position_x"

        S.New("range", dtype=str, initial="10um",
              choices=[("1um", "1um"), ("10um", "10um"), ("100um", "100um")])
        S.New("interlocked", dtype=bool, initial=False)

    def connect(self):
        rb = self.settings.get_lq("readback")
        rb.update_value(self.settings["setpoint"])

    def threaded_update(self):
        # σ chosen so P(|noise| > 1 nm deadband) ≈ 0.5%; at 20 Hz that's ~1 exceedance / 10 s.
        self.settings["readback"] = (
            self.settings["setpoint"] + random.gauss(0.0, 3.56e-10)
        )
        time.sleep(0.05)

    def disconnect(self):
        pass


class DummyMeasurement(Measurement):
    name = "dummy_scan"

    def setup(self):
        S = self.settings
        S.New("n_points", dtype=int, initial=100, vmin=1, vmax=1_000_000)
        S.New("integration_ms", dtype=float, initial=10.0, unit="ms")
        S.New("run_id", dtype=str, initial="")


class ExampleApp(BaseMicroscopeApp):
    name = "crucible_cast_example"

    def setup(self):
        self.add_hardware(DummyHW(app=self))
        self.add_measurement(DummyMeasurement(app=self))
        # Add the publisher LAST so its own settings are already fully built
        # when connect() enumerates hardware.
        self.add_hardware(CrucibleCastPublisherHW(app=self))


if __name__ == "__main__":
    app = ExampleApp(sys.argv)
    sys.exit(app.exec_())
