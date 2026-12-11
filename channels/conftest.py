# Lets `pytest channels` find lakekit (lake/) and the channels package from a checkout.
import sys
from pathlib import Path

root = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(root / "lake"), str(root)]
