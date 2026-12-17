"""Demo D2: an Iceberg copy of a testbed dataset for the swap test.   SYNTHETIC DATA ONLY.

Written by lakehouse-testbed's iceberg-pyiceberg adapter (SQLite catalog, local warehouse, one append per day) and
kept, so the Flight SQL front can read it through DuckDB's iceberg extension (source `iceberg:<warehouse>`).

    python testbed/d2/make_iceberg_copy.py data/week-s0 data/iceberg-week-s0
"""
import sys
import time

from lakehouse_testbed.adapters.iceberg_pyiceberg import IcebergPyIceberg
from lakehouse_testbed.generate import load_manifest

d, w = sys.argv[1], sys.argv[2]
a = IcebergPyIceberg(warehouse=w, keep=True)
t = time.time()
a.load(d, load_manifest(d))
print(f"loaded in {time.time() - t:.1f}s", a.stats())
a.close()
