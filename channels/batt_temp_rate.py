"""BATT_TEMP_RATE: battery temperature rate of change over the trailing 30 minutes."""
import narwhals as nw

from lakekit.derive import channel


@channel("BATT_TEMP_RATE", units="degC/h", inputs=["BATT_TEMP"], owner="analyst1", lookback="30 minutes")
def batt_temp_rate(f):
    """Battery temperature rate of change over the trailing 30 minutes (1 Hz input, so 1800 rows)."""
    return f.with_columns(value=((nw.col("BATT_TEMP") - nw.col("BATT_TEMP").shift(1800)) * 2).over(order_by="t"))
