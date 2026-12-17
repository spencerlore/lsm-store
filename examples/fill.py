# Fills examples/demo-store with made-up sensor readings, using a small memtable so that a few
# thousand writes are enough to build three levels.
import random
import shutil
import sys
from pathlib import Path

here = Path(__file__).parent
sys.path.insert(0, str(here.parent))
from lsm_store import Store  # noqa: E402

shutil.rmtree(here / "demo-store", ignore_errors=True)
rng = random.Random(7)
with Store(here / "demo-store", memtable_bytes=4096, growth=4, sync=False) as db:
    for _ in range(20_000):
        key = f"sensor-{rng.randrange(3000):04}"
        if rng.random() < 0.1:
            db.delete(key)
        else:
            db.put(key, f"{rng.uniform(15, 25):.1f} C")
print(f"wrote {here / 'demo-store'}")
