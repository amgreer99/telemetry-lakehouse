"""Unit tests: the channel functions on small hand-made Polars frames. No lake, under a second."""
from channels.batt_temp_rate import batt_temp_rate
from channels.batt_warming import batt_warming
from lakekit.derive import run_local


def test_rate_of_a_linear_ramp():
    out = run_local(batt_temp_rate, BATT_TEMP=[18 + s / 3600 for s in range(3600)])     # +1 degC per hour
    assert out["value"][:1800].is_null().all()                                          # not enough history yet
    assert abs(out["value"][3599] - 1.0) < 1e-9


def test_warming_flag_threshold():
    assert run_local(batt_warming, BATT_TEMP=[18 + 2 * s / 3600 for s in range(3600)])["value"][3599] == 1
    assert run_local(batt_warming, BATT_TEMP=[18.0] * 3600)["value"].sum() == 0
