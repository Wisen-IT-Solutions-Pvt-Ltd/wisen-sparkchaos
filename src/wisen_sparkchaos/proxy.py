"""Network fault controllers: a built-in TCP proxy and an adapter for a running Toxiproxy server."""

from __future__ import annotations

import contextlib
import socket
import struct
import threading
import time
from typing import Any, Protocol

from .exceptions import ConfigurationError, SafetyViolation, UnsupportedError

LOOPBACK = ("127.0.0.1", "localhost", "::1")


class NetworkController(Protocol):
    def apply(self, mode: str, *, latency_ms: int, bandwidth_kbps: int) -> None: ...

    def clear(self) -> None: ...

    def is_clear(self) -> bool: ...


class ChaosProxy:
    """A TCP proxy on loopback for one test endpoint. Point the workload at ``host``/``port``.

    Upstreams must be loopback addresses unless they are named in ``allowed_hosts``; the proxy listens on
    loopback only. Modes: ``latency`` (delay per chunk), ``bandwidth``, ``blackhole`` (accept, then silence),
    ``reset`` (TCP RST) and ``refuse`` (close without an answer).
    """

    def __init__(self, upstream_host: str, upstream_port: int, *, port: int = 0, allowed_hosts: tuple[str, ...] = ()) -> None:
        if upstream_host not in LOOPBACK and upstream_host not in allowed_hosts:
            raise SafetyViolation(f"upstream {upstream_host!r} is not local; list it in allowed_hosts if it is a test system")
        self.upstream = (upstream_host, upstream_port)
        self._mode: tuple[str, int, int] | None = None
        self._stop = threading.Event()
        self._conns: set[socket.socket] = set()
        self._lock = threading.Lock()
        self._listener = socket.create_server(("127.0.0.1", port))
        self._listener.settimeout(0.2)
        self.host, self.port = "127.0.0.1", int(self._listener.getsockname()[1])
        self._thread = threading.Thread(target=self._accept, name="sparkchaos-proxy", daemon=True)
        self._thread.start()

    def apply(self, mode: str, *, latency_ms: int = 500, bandwidth_kbps: int = 64) -> None:
        if mode not in ("latency", "reset", "blackhole", "refuse", "bandwidth"):
            raise ConfigurationError(f"unknown network mode {mode!r}")
        self._mode = (mode, latency_ms, bandwidth_kbps)
        if mode in ("reset", "refuse"):
            self._drop(reset=mode == "reset")

    def clear(self) -> None:
        if self._mode is not None and self._mode[0] == "blackhole":
            self._mode = None
            self._drop(reset=False)  # those clients still wait for bytes that were discarded
        self._mode = None

    def is_clear(self) -> bool:
        return self._mode is None

    def close(self) -> None:
        self._stop.set()
        self._thread.join(2)
        self._listener.close()
        self._drop(reset=False)

    def __enter__(self) -> ChaosProxy:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def _drop(self, reset: bool) -> None:
        with self._lock:
            conns, self._conns = list(self._conns), set()
        for c in conns:
            _close(c, reset)

    def _accept(self) -> None:
        while not self._stop.is_set():
            try:
                client, _ = self._listener.accept()
            except TimeoutError:
                continue
            except OSError:
                return
            mode = self._mode
            if mode and mode[0] in ("reset", "refuse"):
                _close(client, reset=mode[0] == "reset")
                continue
            try:
                server = socket.create_connection(self.upstream, timeout=5)
            except OSError:
                _close(client, reset=True)
                continue
            for s in (client, server):
                s.settimeout(0.2)
            with self._lock:
                self._conns |= {client, server}
            for a, b in ((client, server), (server, client)):
                threading.Thread(target=self._pump, args=(a, b), daemon=True).start()

    def _pump(self, src: socket.socket, dst: socket.socket) -> None:
        with contextlib.suppress(OSError):
            while not self._stop.is_set():
                try:
                    data = src.recv(16_384)
                except TimeoutError:
                    continue
                mode = self._mode
                if data and mode and mode[0] == "blackhole":
                    continue
                if data and mode and mode[0] == "latency":
                    time.sleep(mode[1] / 1000)
                if data and mode and mode[0] == "bandwidth":
                    time.sleep(len(data) * 8 / (mode[2] * 1000))
                if not data:
                    dst.shutdown(socket.SHUT_WR)
                    return
                dst.settimeout(5)
                dst.sendall(data)
                dst.settimeout(0.2)


def _close(sock: socket.socket, reset: bool) -> None:
    with contextlib.suppress(OSError):
        if reset:  # zero linger makes close() send RST instead of FIN
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("hh" if _WINDOWS else "ii", 1, 0))
        else:
            sock.shutdown(socket.SHUT_RDWR)
    with contextlib.suppress(OSError):
        sock.close()


_WINDOWS = hasattr(socket, "SIO_RCVALL")


class ToxiproxyController:
    """Adds and removes one toxic on an existing proxy of a Toxiproxy server.

    Written against the documented HTTP API and tested with a stub server, not with a real Toxiproxy.
    The control address must be loopback or listed in ``allowed_hosts``. Only the toxic that this
    controller created is ever removed.
    """

    TOXIC = "wisen-sparkchaos"

    def __init__(
        self, proxy: str, control_url: str = "http://127.0.0.1:8474", *, allowed_hosts: tuple[str, ...] = (), client: Any = None
    ) -> None:
        import httpx

        if not proxy.replace("-", "").replace("_", "").isalnum():
            raise ConfigurationError("a Toxiproxy proxy name may contain letters, digits, '-' and '_'")
        host = httpx.URL(control_url).host
        if host not in LOOPBACK and host not in allowed_hosts:
            raise SafetyViolation(f"Toxiproxy control host {host!r} is not allowlisted")
        self.proxy = proxy
        self._client = client or httpx.Client(base_url=control_url, timeout=5, trust_env=False)

    def _toxics(self) -> list[dict[str, Any]]:
        r = self._client.get(f"/proxies/{self.proxy}/toxics")
        r.raise_for_status()
        data: list[dict[str, Any]] = r.json()
        return data

    def apply(self, mode: str, *, latency_ms: int = 500, bandwidth_kbps: int = 64) -> None:
        kinds: dict[str, tuple[str, dict[str, int]]] = {
            "latency": ("latency", {"latency": latency_ms, "jitter": 0}),
            "bandwidth": ("bandwidth", {"rate": max(1, bandwidth_kbps // 8)}),  # Toxiproxy counts kilobytes per second
            "blackhole": ("timeout", {"timeout": 0}),
            "reset": ("reset_peer", {"timeout": 0}),
        }
        if mode not in kinds:
            raise UnsupportedError(f"mode {mode!r} is not available through Toxiproxy")
        kind, attributes = kinds[mode]
        body = {"name": self.TOXIC, "type": kind, "stream": "downstream", "toxicity": 1.0, "attributes": attributes}
        self._client.post(f"/proxies/{self.proxy}/toxics", json=body).raise_for_status()

    def clear(self) -> None:
        r = self._client.delete(f"/proxies/{self.proxy}/toxics/{self.TOXIC}")
        if r.status_code != 404:
            r.raise_for_status()

    def is_clear(self) -> bool:
        return all(t.get("name") != self.TOXIC for t in self._toxics())
