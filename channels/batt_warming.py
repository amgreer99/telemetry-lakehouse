"""BATT_WARMING: 1 while the battery warms faster than 1 degC/h over 30 minutes."""
import narwhals as nw

from lakekit.derive import channel


@channel("BATT_WARMING", units="flag", inputs=["BATT_TEMP"], owner="analyst1", lookback="30 minutes")
def batt_warming(f):
    """1 while the 30-minute temperature rise exceeds 1 degC/h, else 0."""
    rate = ((nw.col("BATT_TEMP") - nw.col("BATT_TEMP").shift(1800)) * 2).over(order_by="t")
    return f.with_columns(value=nw.when(rate > 1.0).then(1).otherwise(0))
