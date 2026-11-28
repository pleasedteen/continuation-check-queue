#!/usr/bin/env python3
"""测试入口：一条命令跑完，带计时与可读摘要。

    python3 tests/run_tests.py

退出码 0 = 全部通过。测试套件有 80 秒硬预算。
"""

import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "tests"))

import test_queue  # noqa: E402

if __name__ == "__main__":
    start = time.monotonic()
    rc = test_queue.main()
    elapsed = time.monotonic() - start
    print(f"total wall time: {elapsed:.2f}s (budget 80s)")
    if elapsed > 80:
        print("FAIL: exceeded 80s budget")
        rc = 1
    sys.exit(rc)
