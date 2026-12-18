"""D7 smoke check (SYNTHETIC): run Q01-Q10 once through one adapter and compare with the answer key."""
import json, os, sys, time
from lakehouse_testbed import answers
import d7_adapters as A
d = sys.argv[2] if len(sys.argv) > 2 else "/home/user/data/week-s0"
idx = json.load(open(os.path.join(d, "answers", "index.json")))["queries"]
params = answers.load_params(d)
a = getattr(A, sys.argv[1])(threads=4)
a.connect()
for q in sorted(idx):
    t = time.perf_counter()
    try:
        r = a.run(q, params)
        ok, msg = answers.compare(answers.expected(d, q), r, idx[q]["keys"])
    except Exception as e:
        ok, msg = False, f"error: {str(e)[:300]}"
    print(q, "ok " if ok else "BAD", f"{time.perf_counter()-t:7.3f}s", msg)
a.close()
