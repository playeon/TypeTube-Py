import gzip
import http.server
import json
import socket
import struct
import threading
import unittest

from typetube import (
    FRAME_HEADER_SIZE,
    NEATPACK_ORIGIN,
    ORIGIN_GENERIC,
    NeatClient,
    NeatIntent,
    TypeTubeClient,
    TypeTubeError,
    canonical_platform,
    encode_neat_frame,
    pack,
    unpack,
)


class TestTypeTubePythonSDK(unittest.TestCase):
    def test_neatpack_roundtrip(self) -> None:
        sample = {
            "str": "hello typetube",
            "int32": 42,
            "neg": -123456,
            "int64": 9007199254740999,
            "float": 3.14159,
            "boolT": True,
            "boolF": False,
            "nil": None,
            "bin": b"\x01\x02\x03\xff",
            "arr": [1, "two", {"nested": True}],
        }
        packed = pack(sample)
        self.assertEqual(packed[0], NEATPACK_ORIGIN)
        self.assertEqual(unpack(packed), sample)

    def test_canonical_platform(self) -> None:
        self.assertEqual(canonical_platform("YouTube Music"), "youtube/music")
        self.assertEqual(canonical_platform("ytm"), "youtube/music")
        self.assertEqual(canonical_platform("Apple Music"), "apple-music")
        self.assertEqual(canonical_platform("twitter"), "x")
        self.assertIsNone(canonical_platform("auto"))
        self.assertIsNone(canonical_platform(None))

    def test_neat_client_rpc_ping_and_error(self) -> None:
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.bind(("127.0.0.1", 0))
        srv.listen(4)
        port = srv.getsockname()[1]

        def handle() -> None:
            conn, _ = srv.accept()
            buf = bytearray()
            try:
                while True:
                    chunk = conn.recv(4096)
                    if not chunk:
                        break
                    buf.extend(chunk)
                    while len(buf) >= FRAME_HEADER_SIZE:
                        origin, intent, plen, trace_id = struct.unpack_from(">IBIQ", buf, 0)
                        total = FRAME_HEADER_SIZE + plen
                        if len(buf) < total:
                            break
                        payload = bytes(buf[FRAME_HEADER_SIZE:total])
                        del buf[:total]
                        if intent == NeatIntent.PING:
                            conn.sendall(encode_neat_frame(origin, NeatIntent.PONG, trace_id, b""))
                        elif intent == NeatIntent.RPC:
                            mlen = payload[0]
                            method = payload[1 : 1 + mlen].decode("utf-8")
                            if method == "fail":
                                err = pack({"code": "BAD_INPUT", "message": "Invalid input"})
                                conn.sendall(encode_neat_frame(origin, NeatIntent.ERROR, trace_id, err))
                            else:
                                body = pack({"success": True, "data": {"echo": method}})
                                # Send fragmented in two chunks
                                frame = encode_neat_frame(origin, NeatIntent.RPC, trace_id, body)
                                conn.sendall(frame[:10])
                                conn.sendall(frame[10:])
            finally:
                conn.close()
                srv.close()

        t = threading.Thread(target=handle, daemon=True)
        t.start()

        nc = NeatClient(host="127.0.0.1", port=port)
        try:
            rtt = nc.ping()
            self.assertGreaterEqual(rtt, 0)
            res = nc.invoke("youtube/music", {"q": "test"})
            self.assertEqual(res["data"]["echo"], "youtube/music")
            with self.assertRaises(TypeTubeError) as ctx:
                nc.invoke("fail", {})
            self.assertEqual(ctx.exception.code, "BAD_INPUT")
        finally:
            nc.close()

    def test_rest_neatpack_gzip_and_json(self) -> None:
        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                fmt = (self.headers.get("X-TypeTube-Format") or "").lower()
                if self.path.startswith("/me/quota"):
                    if fmt == "neatpack":
                        raw = gzip.compress(pack({"success": True, "data": {"plan": "pro"}}))
                        self.send_response(200)
                        self.send_header("Content-Type", "application/x-neatpack")
                        self.send_header("Content-Encoding", "gzip")
                        self.send_header("Content-Length", str(len(raw)))
                        self.end_headers()
                        self.wfile.write(raw)
                    else:
                        raw = json.dumps({"success": True, "data": {"plan": "pro"}}).encode()
                        self.send_response(200)
                        self.send_header("Content-Type", "application/json")
                        self.end_headers()
                        self.wfile.write(raw)
                else:
                    self.send_response(404)
                    self.end_headers()

            def log_message(self, *_args) -> None:
                pass

        httpd = http.server.HTTPServer(("127.0.0.1", 0), Handler)
        port = httpd.server_address[1]
        t = threading.Thread(target=httpd.serve_forever, daemon=True)
        t.start()
        try:
            with TypeTubeClient(transport="rest", base_url=f"http://127.0.0.1:{port}", api_key="k") as c:
                q = c.quota()
                self.assertEqual(q["plan"], "pro")
        finally:
            httpd.shutdown()
            httpd.server_close()


if __name__ == "__main__":
    unittest.main()
