"""Start the layered demo services (OneQuery + Compute Engine).

Usage:
    python scripts/start_layers.py                 # 8771 + 8772
    python scripts/start_layers.py --with-app      # also start ChatBI (8765)
"""
from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def wait_health(url: str, timeout: float = 20.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(url + "/health", timeout=1.5) as response:
                if response.status == 200:
                    return True
        except Exception:
            time.sleep(0.5)
    return False


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--onequery-port", type=int, default=8771)
    parser.add_argument("--engine-port", type=int, default=8772)
    parser.add_argument("--app-port", type=int, default=8765)
    parser.add_argument("--with-app", action="store_true")
    args = parser.parse_args()

    commands = [
        ([sys.executable, "-m", "onequery.service", "--port", str(args.onequery_port)], None),
        ([sys.executable, "-m", "compute_engine.service", "--port", str(args.engine_port)], None),
    ]
    if args.with_app:
        app_env = os.environ.copy()
        app_env["ONEQUERY_URL"] = f"http://127.0.0.1:{args.onequery_port}"
        app_env["ENGINE_URL"] = f"http://127.0.0.1:{args.engine_port}"
        commands.append(
            ([sys.executable, "app.py", "--port", str(args.app_port)], app_env)
        )

    processes = []
    try:
        for command, env in commands:
            print("starting:", " ".join(command))
            processes.append(subprocess.Popen(command, cwd=str(ROOT), env=env))
            time.sleep(0.8)
        ok = wait_health(f"http://127.0.0.1:{args.onequery_port}") and wait_health(
            f"http://127.0.0.1:{args.engine_port}"
        )
        print("layers ready" if ok else "layers did not become healthy in time")
        print(f"  OneQuery : http://127.0.0.1:{args.onequery_port}")
        print(f"  Engine   : http://127.0.0.1:{args.engine_port}")
        if args.with_app:
            print(f"  ChatBI   : http://127.0.0.1:{args.app_port}")
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nstopping...")
    finally:
        for process in processes:
            if process.poll() is None:
                process.terminate()
        time.sleep(0.5)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
