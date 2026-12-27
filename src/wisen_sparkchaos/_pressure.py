"""Bounded resource pressure in a child process. Standard library only; run by file path.

The process ends itself at its deadline and also when its parent goes away (its stdin closes), so
pressure cannot outlive the experiment even if the driver is killed.
"""

from __future__ import annotations

import os
import sys
import threading
import time


def _watch(deadline: float) -> None:
    def parent_gone() -> None:
        try:
            while os.read(0, 4096):  # unbuffered: a buffered read holds a lock that interpreter shutdown needs
                pass
        finally:
            os._exit(0)

    def expire() -> None:
        time.sleep(max(0.0, deadline - time.monotonic()))
        os._exit(0)

    threading.Thread(target=parent_gone, daemon=True).start()
    threading.Thread(target=expire, daemon=True).start()


def main(argv: list[str]) -> None:
    kind, seconds, amount, path = argv[0], float(argv[1]), float(argv[2]), argv[3] if len(argv) > 3 else ""
    deadline = time.monotonic() + min(seconds, 3600)
    _watch(deadline)
    held: list[bytearray] = []
    if kind == "memory":
        for _ in range(int(amount)):
            block = bytearray(1024 * 1024)
            block[::4096] = b"x" * len(block[::4096])  # touch every page so that it is really resident
            held.append(block)
    elif kind == "disk":
        with open(path, "wb") as fh:
            for _ in range(int(amount)):
                fh.write(b"\0" * 1024 * 1024)
            fh.flush()
            os.fsync(fh.fileno())
    print("ready", flush=True)
    while time.monotonic() < deadline:
        if kind == "cpu":
            slice_end = time.perf_counter() + 0.05 * amount
            while time.perf_counter() < slice_end:
                pass
            time.sleep(0.05 * (1 - amount))
        else:
            time.sleep(0.2)


if __name__ == "__main__":
    main(sys.argv[1:])
    os._exit(0)  # the watcher threads are still blocked; skip the normal shutdown
