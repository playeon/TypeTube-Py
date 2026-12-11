import json
import socket
import struct
import threading
import time
from concurrent.futures import Future
from typing import Any, Callable, Optional

from .errors import TypeTubeError
from .neatpack import (
    FRAME_HEADER_SIZE,
    ORIGIN_GENERIC,
    NeatIntent,
    encode_pong_frame,
    encode_ping_frame,
    encode_rpc_frame,
    is_allowed_origin,
    is_neatpack,
    unpack,
)

MAX_PAYLOAD_SIZE = 16 * 1024 * 1024


def _decode_payload(payload: bytes) -> Any:
    if not payload:
        return None
    if is_neatpack(payload):
        return unpack(payload)
    if payload[0] in (0x7B, 0x5B):
        try:
            return json.loads(payload.decode("utf-8"))
        except Exception:
            pass
    return payload.decode("utf-8", errors="replace")


class NeatClient:
    def __init__(
        self,
        host: str = "api.typetube.xyz",
        port: int = 5678,
        origin: int = ORIGIN_GENERIC,
        timeout_ms: int = 30_000,
        connect_timeout_ms: int = 5_000,
    ) -> None:
        self.host = host
        self.port = port
        self.origin = origin
        self.timeout_s = (timeout_ms if timeout_ms > 0 else 30_000) / 1000.0
        self.connect_timeout_s = (connect_timeout_ms if connect_timeout_ms > 0 else 5_000) / 1000.0

        self._lock = threading.Lock()
        self._sock: Optional[socket.socket] = None
        self._connected = False
        self._closed = False
        self._next_trace_id = 1
        self._pending_rpcs: dict[int, Future] = {}
        self._pending_pings: dict[int, tuple[Future, float]] = {}
        self._event_handlers: dict[str, list[Callable[[Any], None]]] = {}

        self._connect()

    @property
    def is_connected(self) -> bool:
        return self._connected and not self._closed and self._sock is not None

    @property
    def closed(self) -> bool:
        return self._closed

    def on(self, event: str, handler: Callable[[Any], None]) -> "NeatClient":
        self._event_handlers.setdefault(event, []).append(handler)
        return self

    def _emit(self, event: str, payload: Any = None) -> None:
        for h in list(self._event_handlers.get(event, [])):
            try:
                h(payload)
            except Exception:
                pass

    def _connect(self) -> None:
        if self._closed:
            raise TypeTubeError("Client is closed", "ECONNRESET", 503)
        try:
            sock = socket.create_connection((self.host, self.port), timeout=self.connect_timeout_s)
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            sock.settimeout(None)
        except OSError as exc:
            raise TypeTubeError(f"TCP connect failed ({self.host}:{self.port}): {exc}", "ECONNREFUSED", 503) from exc

        self._sock = sock
        self._connected = True
        t = threading.Thread(target=self._read_loop, args=(sock,), daemon=True)
        t.start()

    def _read_loop(self, sock: socket.socket) -> None:
        buf = bytearray()
        try:
            while not self._closed:
                chunk = sock.recv(65536)
                if not chunk:
                    break
                buf.extend(chunk)
                off = 0
                while off + FRAME_HEADER_SIZE <= len(buf):
                    origin = struct.unpack_from(">I", buf, off)[0]
                    if not is_allowed_origin(origin):
                        off += 1
                        continue
                    intent = buf[off + 4]
                    payload_len, trace_id = struct.unpack_from(">IQ", buf, off + 5)
                    if payload_len > MAX_PAYLOAD_SIZE:
                        off += 1
                        continue
                    total = FRAME_HEADER_SIZE + payload_len
                    if off + total > len(buf):
                        break
                    payload = bytes(buf[off + FRAME_HEADER_SIZE : off + total])
                    off += total
                    self._dispatch_packet(intent, trace_id, payload)
                if off > 0:
                    del buf[:off]
        except Exception:
            pass
        finally:
            self._connected = False
            self._sock = None
            self._fail_all_pending("ECONNRESET", "Connection closed by server")
            self._emit("close")

    def _dispatch_packet(self, intent: int, trace_id: int, payload: bytes) -> None:
        if intent == NeatIntent.PONG:
            with self._lock:
                item = self._pending_pings.pop(trace_id, None)
            if item:
                fut, started = item
                if not fut.done():
                    fut.set_result(max(0, int((time.monotonic() - started) * 1000)))
            return

        if intent == NeatIntent.PING:
            sock = self._sock
            if sock is not None and not self._closed:
                try:
                    sock.sendall(encode_pong_frame(self.origin, trace_id))
                except Exception:
                    pass
            return

        if intent == NeatIntent.GOAWAY:
            self._emit("goaway", _decode_payload(payload))
            return

        if intent == NeatIntent.ERROR:
            with self._lock:
                fut = self._pending_rpcs.pop(trace_id, None)
            if fut and not fut.done():
                decoded = _decode_payload(payload)
                code = "RPC_ERROR"
                msg = "RPC Error"
                if isinstance(decoded, dict):
                    code = str(decoded.get("code") or decoded.get("error") or code)
                    msg = str(decoded.get("message") or decoded.get("error") or msg)
                elif isinstance(decoded, str) and decoded:
                    msg = decoded
                fut.set_exception(TypeTubeError(msg, code, 500))
            return

        if intent in (NeatIntent.RPC, NeatIntent.ATOMIC_RPC):
            with self._lock:
                fut = self._pending_rpcs.pop(trace_id, None)
            if fut and not fut.done():
                try:
                    fut.set_result(_decode_payload(payload))
                except Exception as exc:
                    fut.set_exception(exc)
            return

        if intent == NeatIntent.EVENT and len(payload) >= 1:
            nlen = payload[0]
            if len(payload) >= 1 + nlen:
                ev = payload[1 : 1 + nlen].decode("utf-8", errors="replace")
                self._emit(ev, _decode_payload(payload[1 + nlen :]))

    def _fail_all_pending(self, code: str, message: str) -> None:
        with self._lock:
            rpcs = list(self._pending_rpcs.values())
            pings = [p[0] for p in self._pending_pings.values()]
            self._pending_rpcs.clear()
            self._pending_pings.clear()
        for fut in rpcs + pings:
            if not fut.done():
                fut.set_exception(TypeTubeError(message, code, 503))

    def invoke(self, method: str, data: Any = None, timeout_ms: Optional[int] = None) -> Any:
        if self._closed or self._sock is None:
            raise TypeTubeError("Client is closed", "ECONNRESET", 503)

        fut: Future = Future()
        with self._lock:
            trace_id = self._next_trace_id
            self._next_trace_id += 1
            self._pending_rpcs[trace_id] = fut
            sock = self._sock

        frame = encode_rpc_frame(self.origin, trace_id, method, data)
        try:
            assert sock is not None
            sock.sendall(frame)
        except Exception as exc:
            with self._lock:
                self._pending_rpcs.pop(trace_id, None)
            raise TypeTubeError(f"Write failed: {exc}", "ECONNRESET", 503) from exc

        t_s = (timeout_ms / 1000.0) if (timeout_ms and timeout_ms > 0) else self.timeout_s
        try:
            return fut.result(timeout=t_s)
        except TimeoutError as exc:
            with self._lock:
                self._pending_rpcs.pop(trace_id, None)
            raise TypeTubeError("RPC timed out", "RPC_TIMEOUT", 504) from exc

    def ping(self, timeout_ms: Optional[int] = None) -> int:
        if self._closed or self._sock is None:
            raise TypeTubeError("Client is closed", "ECONNRESET", 503)

        fut: Future = Future()
        with self._lock:
            trace_id = self._next_trace_id
            self._next_trace_id += 1
            self._pending_pings[trace_id] = (fut, time.monotonic())
            sock = self._sock

        frame = encode_ping_frame(self.origin, trace_id)
        try:
            assert sock is not None
            sock.sendall(frame)
        except Exception as exc:
            with self._lock:
                self._pending_pings.pop(trace_id, None)
            raise TypeTubeError(f"Write failed: {exc}", "ECONNRESET", 503) from exc

        t_s = (timeout_ms / 1000.0) if (timeout_ms and timeout_ms > 0) else self.timeout_s
        try:
            return fut.result(timeout=t_s)
        except TimeoutError as exc:
            with self._lock:
                self._pending_pings.pop(trace_id, None)
            raise TypeTubeError("Ping timed out", "RPC_TIMEOUT", 504) from exc

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._connected = False
        sock = self._sock
        self._sock = None
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except Exception:
                pass
            try:
                sock.close()
            except Exception:
                pass
        self._fail_all_pending("ECONNRESET", "Client closed")
