import struct
from typing import Any

TAG_NULL = 0x00
TAG_FALSE = 0x01
TAG_TRUE = 0x02
TAG_INT32 = 0x10
TAG_INT64 = 0x11
TAG_FLOAT64 = 0x12
TAG_STRING = 0x20
TAG_BINARY = 0x30
TAG_ARRAY = 0x40
TAG_OBJECT = 0x50

NEATPACK_ORIGIN = 0xDA
ORIGIN_GENERIC = 0x7E3A9F1B
ORIGIN_BROWSER = 0x8B2C4D9A
ORIGIN_NATIVE = 0x9D5E1F3C

FRAME_HEADER_SIZE = 17


class NeatIntent:
    RPC = 0x01
    EVENT = 0x02
    PING = 0x03
    PONG = 0x04
    AUTH = 0x05
    NEGOTIATE = 0x06
    GOAWAY = 0x07
    ATOMIC_RPC = 0x08
    UNAUTH = 0x09
    ERROR = 0x7F


def is_allowed_origin(origin: int) -> bool:
    return origin in (ORIGIN_GENERIC, ORIGIN_BROWSER, ORIGIN_NATIVE)


def is_neatpack(data: bytes | bytearray | memoryview | None) -> bool:
    return bool(data and len(data) >= 2 and data[0] == NEATPACK_ORIGIN)


def _pack_value(buf: bytearray, val: Any) -> None:
    if val is None:
        buf.append(TAG_NULL)
    elif isinstance(val, bool):
        buf.append(TAG_TRUE if val else TAG_FALSE)
    elif isinstance(val, int):
        if -2147483648 <= val <= 2147483647:
            buf.append(TAG_INT32)
            buf.extend(struct.pack(">i", val))
        else:
            buf.append(TAG_INT64)
            buf.extend(struct.pack(">q", val))
    elif isinstance(val, float):
        buf.append(TAG_FLOAT64)
        buf.extend(struct.pack(">d", val))
    elif isinstance(val, str):
        raw = val.encode("utf-8")
        buf.append(TAG_STRING)
        buf.extend(struct.pack(">i", len(raw)))
        buf.extend(raw)
    elif isinstance(val, (bytes, bytearray, memoryview)):
        raw = bytes(val)
        buf.append(TAG_BINARY)
        buf.extend(struct.pack(">i", len(raw)))
        buf.extend(raw)
    elif isinstance(val, (list, tuple)):
        buf.append(TAG_ARRAY)
        buf.extend(struct.pack(">i", len(val)))
        for item in val:
            _pack_value(buf, item)
    elif isinstance(val, dict):
        buf.append(TAG_OBJECT)
        buf.extend(struct.pack(">i", len(val)))
        for k, v in val.items():
            kb = str(k).encode("utf-8")
            buf.extend(struct.pack(">i", len(kb)))
            buf.extend(kb)
            _pack_value(buf, v)
    else:
        buf.append(TAG_NULL)


class _Reader:
    def __init__(self, data: bytes | bytearray | memoryview) -> None:
        self.buf = memoryview(data)
        self.off = 0

    def read_u8(self) -> int:
        if self.off + 1 > len(self.buf):
            raise ValueError("NeatPack truncated uint8")
        v = self.buf[self.off]
        self.off += 1
        return v

    def read_i32(self) -> int:
        if self.off + 4 > len(self.buf):
            raise ValueError("NeatPack truncated int32")
        (v,) = struct.unpack_from(">i", self.buf, self.off)
        self.off += 4
        return v

    def read_i64(self) -> int:
        if self.off + 8 > len(self.buf):
            raise ValueError("NeatPack truncated int64")
        (v,) = struct.unpack_from(">q", self.buf, self.off)
        self.off += 8
        return v

    def read_f64(self) -> float:
        if self.off + 8 > len(self.buf):
            raise ValueError("NeatPack truncated float64")
        (v,) = struct.unpack_from(">d", self.buf, self.off)
        self.off += 8
        return v

    def read_bytes(self, n: int) -> bytes:
        if n < 0 or self.off + n > len(self.buf):
            raise ValueError("NeatPack invalid byte length")
        out = bytes(self.buf[self.off : self.off + n])
        self.off += n
        return out


def _unpack_value(r: _Reader, depth: int = 0) -> Any:
    if depth > 64:
        raise ValueError("NeatPack max nesting depth exceeded")
    tag = r.read_u8()
    if tag == TAG_NULL:
        return None
    if tag == TAG_FALSE:
        return False
    if tag == TAG_TRUE:
        return True
    if tag == TAG_INT32:
        return r.read_i32()
    if tag == TAG_INT64:
        return r.read_i64()
    if tag == TAG_FLOAT64:
        return r.read_f64()
    if tag == TAG_STRING:
        n = r.read_i32()
        return r.read_bytes(n).decode("utf-8")
    if tag == TAG_BINARY:
        n = r.read_i32()
        return r.read_bytes(n)
    if tag == TAG_ARRAY:
        cnt = r.read_i32()
        if cnt < 0:
            raise ValueError("NeatPack invalid array count")
        return [_unpack_value(r, depth + 1) for _ in range(cnt)]
    if tag == TAG_OBJECT:
        cnt = r.read_i32()
        if cnt < 0:
            raise ValueError("NeatPack invalid object count")
        obj: dict[str, Any] = {}
        for _ in range(cnt):
            kn = r.read_i32()
            k = r.read_bytes(kn).decode("utf-8")
            obj[k] = _unpack_value(r, depth + 1)
        return obj
    return None


def pack(value: Any) -> bytes:
    buf = bytearray([NEATPACK_ORIGIN])
    _pack_value(buf, value)
    return bytes(buf)


def unpack(data: bytes | bytearray | memoryview | None) -> Any:
    if not data or len(data) < 2 or data[0] != NEATPACK_ORIGIN:
        return None
    r = _Reader(data)
    r.read_u8()
    return _unpack_value(r)


def encode_neat_frame(
    origin: int,
    intent: int,
    trace_id: int,
    payload: bytes | None = None,
) -> bytes:
    p = payload or b""
    header = struct.pack(">IBIQ", origin & 0xFFFFFFFF, intent & 0xFF, len(p), trace_id & 0xFFFFFFFFFFFFFFFF)
    return header + p


def encode_rpc_frame(origin: int, trace_id: int, method: str, data: Any = None) -> bytes:
    mb = method.encode("utf-8")
    if len(mb) > 255:
        raise ValueError("RPC method name exceeds 255 bytes")
    pb = pack(data)
    payload = bytes([len(mb)]) + mb + pb
    return encode_neat_frame(origin, NeatIntent.RPC, trace_id, payload)


def encode_ping_frame(origin: int, trace_id: int) -> bytes:
    return encode_neat_frame(origin, NeatIntent.PING, trace_id, b"PING")


def encode_pong_frame(origin: int, trace_id: int) -> bytes:
    return encode_neat_frame(origin, NeatIntent.PONG, trace_id, b"")
