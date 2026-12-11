import asyncio
import gzip
import json
import os
import re
import struct
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Callable, Optional

from .client import (
    _clean_params,
    _is_media_result,
    _normalize_input,
    _parse_rate_limit_headers,
    _unwrap_envelope,
)
from .downloader import (
    DownloadProgress,
    DownloadResult,
    _http_get_bytes,
    _http_head,
    select_audio_stream,
    select_video_stream,
)
from .errors import TypeTubeError
from .neat_client import MAX_PAYLOAD_SIZE, _decode_payload
from .neatpack import (
    FRAME_HEADER_SIZE,
    ORIGIN_GENERIC,
    NeatIntent,
    encode_ping_frame,
    encode_pong_frame,
    encode_rpc_frame,
    is_allowed_origin,
    unpack,
)
from .platforms import canonical_platform


class AsyncNeatClient:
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

        self._reader: Optional[asyncio.StreamReader] = None
        self._writer: Optional[asyncio.StreamWriter] = None
        self._read_task: Optional[asyncio.Task] = None
        self._connected = False
        self._closed = False
        self._next_trace_id = 1
        self._pending_rpcs: dict[int, asyncio.Future] = {}
        self._pending_pings: dict[int, tuple[asyncio.Future, float]] = {}

    @property
    def is_connected(self) -> bool:
        return self._connected and not self._closed and self._writer is not None and not self._writer.is_closing()

    @property
    def closed(self) -> bool:
        return self._closed

    async def connect(self) -> None:
        if self._closed:
            raise TypeTubeError("Client is closed", "ECONNRESET", 503)
        if self.is_connected:
            return
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(self.host, self.port),
                timeout=self.connect_timeout_s,
            )
            sock = writer.get_extra_info("socket")
            if sock is not None:
                import socket
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except Exception as exc:
            raise TypeTubeError(f"TCP connect failed ({self.host}:{self.port}): {exc}", "ECONNREFUSED", 503) from exc

        self._reader = reader
        self._writer = writer
        self._connected = True
        self._read_task = asyncio.create_task(self._read_loop(reader))

    async def _read_loop(self, reader: asyncio.StreamReader) -> None:
        buf = bytearray()
        try:
            while not self._closed:
                chunk = await reader.read(65536)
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
            self._fail_all_pending("ECONNRESET", "Connection closed by server")

    def _dispatch_packet(self, intent: int, trace_id: int, payload: bytes) -> None:
        if intent == NeatIntent.PONG:
            item = self._pending_pings.pop(trace_id, None)
            if item:
                fut, started = item
                if not fut.done():
                    fut.set_result(max(0, int((time.monotonic() - started) * 1000)))
            return

        if intent == NeatIntent.PING:
            if self._writer is not None and not self._writer.is_closing():
                self._writer.write(encode_pong_frame(self.origin, trace_id))
            return

        if intent == NeatIntent.ERROR:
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
            fut = self._pending_rpcs.pop(trace_id, None)
            if fut and not fut.done():
                try:
                    fut.set_result(_decode_payload(payload))
                except Exception as exc:
                    fut.set_exception(exc)

    def _fail_all_pending(self, code: str, message: str) -> None:
        rpcs = list(self._pending_rpcs.values())
        pings = [p[0] for p in self._pending_pings.values()]
        self._pending_rpcs.clear()
        self._pending_pings.clear()
        for fut in rpcs + pings:
            if not fut.done():
                fut.set_exception(TypeTubeError(message, code, 503))

    async def invoke(self, method: str, data: Any = None, timeout_ms: Optional[int] = None) -> Any:
        await self.connect()
        if self._closed or self._writer is None or self._writer.is_closing():
            raise TypeTubeError("Client is closed", "ECONNRESET", 503)

        loop = asyncio.get_running_loop()
        fut = loop.create_future()
        trace_id = self._next_trace_id
        self._next_trace_id += 1
        self._pending_rpcs[trace_id] = fut

        frame = encode_rpc_frame(self.origin, trace_id, method, data)
        try:
            self._writer.write(frame)
            await self._writer.drain()
        except Exception as exc:
            self._pending_rpcs.pop(trace_id, None)
            raise TypeTubeError(f"Write failed: {exc}", "ECONNRESET", 503) from exc

        t_s = (timeout_ms / 1000.0) if (timeout_ms and timeout_ms > 0) else self.timeout_s
        try:
            return await asyncio.wait_for(fut, timeout=t_s)
        except asyncio.TimeoutError as exc:
            self._pending_rpcs.pop(trace_id, None)
            raise TypeTubeError("RPC timed out", "RPC_TIMEOUT", 504) from exc

    async def ping(self, timeout_ms: Optional[int] = None) -> int:
        await self.connect()
        if self._closed or self._writer is None or self._writer.is_closing():
            raise TypeTubeError("Client is closed", "ECONNRESET", 503)

        loop = asyncio.get_running_loop()
        fut = loop.create_future()
        trace_id = self._next_trace_id
        self._next_trace_id += 1
        self._pending_pings[trace_id] = (fut, time.monotonic())

        try:
            self._writer.write(encode_ping_frame(self.origin, trace_id))
            await self._writer.drain()
        except Exception as exc:
            self._pending_pings.pop(trace_id, None)
            raise TypeTubeError(f"Write failed: {exc}", "ECONNRESET", 503) from exc

        t_s = (timeout_ms / 1000.0) if (timeout_ms and timeout_ms > 0) else self.timeout_s
        try:
            return await asyncio.wait_for(fut, timeout=t_s)
        except asyncio.TimeoutError as exc:
            self._pending_pings.pop(trace_id, None)
            raise TypeTubeError("Ping timed out", "RPC_TIMEOUT", 504) from exc

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._connected = False
        if self._read_task is not None:
            self._read_task.cancel()
        if self._writer is not None:
            try:
                self._writer.close()
                await self._writer.wait_closed()
            except Exception:
                pass
            self._writer = None
        self._fail_all_pending("ECONNRESET", "Client closed")


async def async_download_stream_url(
    url: str,
    stage: str = "downloading",
    output: Optional[str] = None,
    workers: Optional[int] = None,
    chunk_size: Optional[int] = None,
    on_progress: Optional[Callable[[DownloadProgress], None]] = None,
) -> DownloadResult:
    w = max(1, min(16, workers or 6))
    cs = max(262144, chunk_size or (8 * 1024 * 1024))

    total_length, accepts_ranges = await asyncio.to_thread(_http_head, url)
    started_at = time.monotonic()

    if total_length <= 0 or total_length <= cs or not accepts_ranges:
        def single() -> DownloadResult:
            req = urllib.request.Request(url, method="GET", headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"})
            with urllib.request.urlopen(req, timeout=120.0) as resp:
                if resp.status >= 400:
                    raise TypeTubeError(f"HTTP {resp.status}", "DOWNLOAD_FAILED", resp.status)
                data = resp.read()
                if output:
                    os.makedirs(os.path.dirname(os.path.abspath(output)), exist_ok=True)
                    with open(output, "wb") as f:
                        f.write(data)
                    return DownloadResult(size=len(data), output=output)
                return DownloadResult(size=len(data), buffer=data)

        res = await asyncio.to_thread(single)
        if on_progress:
            elapsed = max(0.001, time.monotonic() - started_at)
            on_progress(DownloadProgress(res.size, res.size, 100.0, res.size / elapsed, stage))
        return res

    ranges: list[tuple[int, int]] = []
    curr = 0
    while curr < total_length:
        end = min(curr + cs - 1, total_length - 1)
        ranges.append((curr, end))
        curr = end + 1

    sem = asyncio.Semaphore(w)
    downloaded_total = 0

    if output:
        os.makedirs(os.path.dirname(os.path.abspath(output)), exist_ok=True)
        fh = open(output, "wb")
        fh.truncate(total_length)
        fd = fh.fileno()

        async def fetch_to_disk(item: tuple[int, int]) -> None:
            nonlocal downloaded_total
            s, e = item
            async with sem:
                data = await asyncio.to_thread(_http_get_bytes, url, s, e)
                os.pwrite(fd, data, s)
                downloaded_total += len(data)
                if on_progress:
                    elapsed = max(0.001, time.monotonic() - started_at)
                    pct = min(100.0, downloaded_total / total_length * 100.0)
                    on_progress(DownloadProgress(downloaded_total, total_length, pct, downloaded_total / elapsed, stage))

        try:
            await asyncio.gather(*(fetch_to_disk(r) for r in ranges))
            fh.close()
            return DownloadResult(size=total_length, output=output)
        except Exception:
            try:
                fh.close()
            except Exception:
                pass
            try:
                os.unlink(output)
            except OSError:
                pass
            raise

    out_buf = bytearray(total_length)

    async def fetch_to_mem(item: tuple[int, int]) -> None:
        nonlocal downloaded_total
        s, e = item
        async with sem:
            data = await asyncio.to_thread(_http_get_bytes, url, s, e)
            out_buf[s : s + len(data)] = data
            downloaded_total += len(data)
            if on_progress:
                elapsed = max(0.001, time.monotonic() - started_at)
                pct = min(100.0, downloaded_total / total_length * 100.0)
                on_progress(DownloadProgress(downloaded_total, total_length, pct, downloaded_total / elapsed, stage))

    await asyncio.gather(*(fetch_to_mem(r) for r in ranges))
    return DownloadResult(size=total_length, buffer=bytes(out_buf))


async def async_download_audio(media: dict[str, Any], **opts: Any) -> DownloadResult:
    s = select_audio_stream(media, opts.get("quality"))
    res = await async_download_stream_url(
        s["url"],
        stage="downloading",
        output=opts.get("output"),
        workers=opts.get("workers"),
        chunk_size=opts.get("chunk_size"),
        on_progress=opts.get("on_progress"),
    )
    res.mime_type = s.get("mimeType")
    res.title = media.get("title")
    return res


async def async_download_video(media: dict[str, Any], **opts: Any) -> DownloadResult:
    s = select_video_stream(media, opts.get("quality"))
    res = await async_download_stream_url(
        s["url"],
        stage="downloading",
        output=opts.get("output"),
        workers=opts.get("workers"),
        chunk_size=opts.get("chunk_size"),
        on_progress=opts.get("on_progress"),
    )
    res.mime_type = s.get("mimeType")
    res.title = media.get("title")
    return res


async def async_download_media(media: dict[str, Any], **opts: Any) -> DownloadResult:
    quality = opts.get("quality")
    video_q = quality.get("video") if isinstance(quality, dict) else quality
    audio_q = quality.get("audio") if isinstance(quality, dict) else None
    vs = select_video_stream(media, video_q)
    aus = select_audio_stream(media, audio_q)

    output = opts.get("output")
    tmp_dir = tempfile.mkdtemp(prefix="typetube-mux-")
    tmp_v = os.path.join(tmp_dir, "video.bin")
    tmp_a = os.path.join(tmp_dir, "audio.bin")
    tmp_out = output or os.path.join(tmp_dir, "out.mp4")
    mux_workers = opts.get("workers") if opts.get("workers") is not None else 4
    cs = opts.get("chunk_size")
    on_prog = opts.get("on_progress")
    ffmpeg = opts.get("ffmpeg_path") or "ffmpeg"

    try:
        await asyncio.gather(
            async_download_stream_url(vs["url"], "downloading_video", tmp_v, mux_workers, cs, on_prog),
            async_download_stream_url(aus["url"], "downloading_audio", tmp_a, mux_workers, cs, on_prog),
        )
        if on_prog:
            on_prog(DownloadProgress(0, 0, 100.0, 0.0, "muxing"))
        if output:
            os.makedirs(os.path.dirname(os.path.abspath(output)), exist_ok=True)
        proc = await asyncio.create_subprocess_exec(
            ffmpeg, "-y", "-i", tmp_v, "-i", tmp_a, "-c", "copy", "-movflags", "+faststart", tmp_out,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        _, stderr = await proc.communicate()
        if proc.returncode != 0:
            raise TypeTubeError(f"ffmpeg failed (code {proc.returncode}): {stderr.decode(errors='replace')[:300]}", "MUX_FAILED", 500)
        if output:
            return DownloadResult(size=os.path.getsize(tmp_out), output=tmp_out, mime_type="video/mp4", title=media.get("title"))
        with open(tmp_out, "rb") as f:
            buf = f.read()
        return DownloadResult(size=len(buf), buffer=buf, mime_type="video/mp4", title=media.get("title"))
    finally:
        for p in (tmp_v, tmp_a):
            try:
                os.unlink(p)
            except OSError:
                pass
        if not output:
            try:
                os.unlink(tmp_out)
            except OSError:
                pass
        try:
            os.rmdir(tmp_dir)
        except OSError:
            pass


class AsyncResolvedMedia(dict):
    async def download_audio(self, **opts: Any) -> DownloadResult:
        return await async_download_audio(self, **opts)

    async def download_video(self, **opts: Any) -> DownloadResult:
        return await async_download_video(self, **opts)

    async def download_media(self, **opts: Any) -> DownloadResult:
        return await async_download_media(self, **opts)


class AsyncTypeTubeClient:
    def __init__(
        self,
        api_key: Optional[str] = None,
        token: Optional[str] = None,
        transport: str = "rpc",
        host: Optional[str] = None,
        port: Optional[int] = None,
        base_url: Optional[str] = None,
        timeout_ms: int = 30_000,
        auto_auth: bool = True,
        auto_refresh_token: bool = True,
        auto_reconnect: bool = True,
        retry_on_429: bool = False,
        max_rate_limit_retries: int = 2,
        max_retry_after_seconds: int = 60,
        origin: Optional[int] = None,
    ) -> None:
        self.transport = "rest" if transport == "rest" else "rpc"
        self.host = host or "api.typetube.xyz"
        self.port = port or 5678
        self.timeout_ms = timeout_ms
        self.auto_auth = auto_auth
        self.auto_refresh_token = auto_refresh_token
        self.auto_reconnect = auto_reconnect
        self.retry_on_429 = retry_on_429
        self.max_rate_limit_retries = max_rate_limit_retries
        self.max_retry_after_seconds = max_retry_after_seconds
        self.origin = origin

        if base_url:
            self.base_url = base_url.rstrip("/")
            parsed = urllib.parse.urlparse(self.base_url)
            if not host and parsed.hostname:
                self.host = parsed.hostname
            if not port and parsed.port:
                self.port = parsed.port
        elif not host and not port:
            self.base_url = "https://api.typetube.xyz"
        elif self.port == 443:
            self.base_url = f"https://{self.host}"
        else:
            self.base_url = f"http://{self.host}:{self.port}"

        self.api_key = api_key
        self.token = token
        self._neat: Optional[AsyncNeatClient] = None

    async def __aenter__(self) -> "AsyncTypeTubeClient":
        return self

    async def __aexit__(self, *_args: Any) -> None:
        await self.close()

    async def connect(self) -> None:
        if self.transport == "rest":
            return
        if self._neat is not None and self._neat.is_connected and not self._neat.closed:
            return
        kwargs: dict[str, Any] = {"host": self.host, "port": self.port, "timeout_ms": self.timeout_ms}
        if self.origin is not None:
            kwargs["origin"] = self.origin
        self._neat = AsyncNeatClient(**kwargs)
        await self._neat.connect()

    async def disconnect(self) -> None:
        if self._neat is not None:
            await self._neat.close()
            self._neat = None

    async def close(self) -> None:
        await self.disconnect()

    async def exchange_token(self, api_key: Optional[str] = None) -> dict[str, Any]:
        key = api_key or self.api_key
        if not key:
            raise TypeTubeError("api_key is required to exchange an SRT token", "MISSING_API_KEY", 400)
        res = await self._request("auth/token", {"apiKey": key}, http_method="POST")
        if isinstance(res, dict) and res.get("token"):
            self.token = res["token"]
        return res

    async def ping(self) -> dict[str, Any]:
        if self.transport == "rest":
            t0 = time.monotonic()
            await self._perform_request("", {}, http_method="GET")
            return {"pong": True, "latencyMs": max(0, int((time.monotonic() - t0) * 1000))}
        await self.connect()
        assert self._neat is not None
        return {"pong": True, "latencyMs": await self._neat.ping(timeout_ms=self.timeout_ms)}

    async def rpc(self, method: str, params: Optional[dict[str, Any]] = None, timeout_ms: Optional[int] = None) -> Any:
        return await self._request(method, params or {}, timeout_ms=timeout_ms)

    async def _request(
        self,
        method: str,
        params: Optional[dict[str, Any]] = None,
        timeout_ms: Optional[int] = None,
        http_method: str = "GET",
    ) -> Any:
        is_token_exchange = method == "auth/token"
        token_refreshed = False
        reconnected = False
        rate_limit_attempts = 0

        while True:
            try:
                return await self._perform_request(method, params or {}, timeout_ms=timeout_ms, http_method=http_method)
            except TypeTubeError as err:
                if (
                    not is_token_exchange
                    and self.auto_refresh_token
                    and not token_refreshed
                    and err.status_code == 401
                    and self.token
                    and self.api_key
                ):
                    token_refreshed = True
                    self.token = None
                    try:
                        await self.exchange_token(self.api_key)
                    except Exception:
                        raise err
                    continue

                if (
                    self.transport == "rpc"
                    and self.auto_reconnect
                    and not reconnected
                    and err.code in ("ECONNRESET", "EPIPE", "ECONNREFUSED")
                ):
                    reconnected = True
                    await self.disconnect()
                    await self.connect()
                    continue

                if (
                    not is_token_exchange
                    and self.retry_on_429
                    and err.status_code == 429
                    and rate_limit_attempts < self.max_rate_limit_retries
                ):
                    rate_limit_attempts += 1
                    wait_s = min(err.retry_after if err.retry_after is not None else 1, self.max_retry_after_seconds)
                    if wait_s > 0:
                        await asyncio.sleep(wait_s)
                    continue

                raise

    async def _perform_request(
        self,
        method: str,
        params: dict[str, Any],
        timeout_ms: Optional[int] = None,
        http_method: str = "GET",
    ) -> Any:
        cleaned = _clean_params(params)
        t_ms = timeout_ms if (timeout_ms and timeout_ms > 0) else self.timeout_ms

        if self.transport == "rpc":
            await self.connect()
            assert self._neat is not None
            payload = dict(cleaned)
            payload["_gz"] = 1
            if self.auto_auth:
                if self.token and "token" not in payload:
                    payload["token"] = self.token
                elif self.api_key and "apiKey" not in payload and "api_key" not in payload and "key" not in payload:
                    payload["apiKey"] = self.api_key
            raw = await self._neat.invoke(method, payload, timeout_ms=t_ms)
            return _unwrap_envelope(raw)

        def do_http() -> Any:
            path = "/" + method.lstrip("/") if method else "/"
            headers: dict[str, str] = {
                "Accept": "application/x-neatpack, application/json",
                "Accept-Encoding": "gzip",
                "X-TypeTube-Format": "neatpack",
                "User-Agent": "typetube-python/4.0.0",
            }
            if self.auto_auth:
                if self.token:
                    headers["Authorization"] = f"Bearer {self.token}"
                elif self.api_key:
                    headers["x-api-key"] = self.api_key
            url = f"{self.base_url}{path}"
            body: Optional[bytes] = None
            if http_method == "POST":
                headers["Content-Type"] = "application/json"
                body = json.dumps(cleaned).encode("utf-8")
            elif cleaned:
                qs = urllib.parse.urlencode({k: v if isinstance(v, str) else json.dumps(v) for k, v in cleaned.items()})
                if qs:
                    url = f"{url}?{qs}"
            req = urllib.request.Request(url, data=body, headers=headers, method=http_method)
            status = 200
            resp_headers: Any = {}
            raw_bytes = b""
            try:
                with urllib.request.urlopen(req, timeout=t_ms / 1000.0) as resp:
                    status = resp.status
                    resp_headers = resp.headers
                    raw_bytes = resp.read()
            except urllib.error.HTTPError as e:
                status = e.code
                resp_headers = e.headers
                raw_bytes = e.read()
            except urllib.error.URLError as e:
                raise TypeTubeError(f"HTTP request failed: {e.reason}", "HTTP_ERROR", 503) from e

            if (resp_headers.get("Content-Encoding") or "").lower() == "gzip" or (len(raw_bytes) >= 2 and raw_bytes[0] == 0x1F and raw_bytes[1] == 0x8B):
                raw_bytes = gzip.decompress(raw_bytes)
            ct = (resp_headers.get("Content-Type") or "").lower()
            data_obj: dict[str, Any] = {}
            if "application/x-neatpack" in ct:
                decoded = unpack(raw_bytes)
                if isinstance(decoded, dict):
                    data_obj = decoded
            else:
                try:
                    parsed = json.loads(raw_bytes.decode("utf-8"))
                    if isinstance(parsed, dict):
                        data_obj = parsed
                except Exception:
                    pass
            if status >= 400 or data_obj.get("ok") is False or data_obj.get("success") is False:
                err_obj = data_obj.get("error") or {}
                rl = _parse_rate_limit_headers(resp_headers, err_obj.get("retryAfter"))
                raise TypeTubeError(
                    str(err_obj.get("message") or data_obj.get("message") or f"HTTP {status}"),
                    str(err_obj.get("code") or "HTTP_ERROR"),
                    int(err_obj.get("status") or status),
                    err_obj.get("details"),
                    retry_after=rl.retry_after if rl else None,
                    rate_limit=rl,
                )
            return data_obj["data"] if "data" in data_obj else data_obj

        return await asyncio.to_thread(do_http)

    def _attach(self, res: Any) -> AsyncResolvedMedia:
        return AsyncResolvedMedia(res if isinstance(res, dict) else {})

    async def resolve(self, input_val: str | dict[str, Any], platform: Optional[str] = None, **opts: Any) -> AsyncResolvedMedia:
        merged = _normalize_input(input_val, opts)
        p = canonical_platform(platform or merged.pop("platform", None))
        timeout_ms = merged.pop("timeout_ms", None)
        return self._attach(await self._request(p or "resolve", merged, timeout_ms=timeout_ms))

    async def search(self, query: str, platform: Optional[str] = None, **opts: Any) -> AsyncResolvedMedia:
        merged = dict(opts)
        merged["q"] = query
        p = canonical_platform(platform or merged.pop("platform", None))
        timeout_ms = merged.pop("timeout_ms", None)
        return self._attach(await self._request(p or "resolve", merged, timeout_ms=timeout_ms))

    async def music(self, input_val: str | dict[str, Any], platform: Optional[str] = None, **opts: Any) -> AsyncResolvedMedia:
        merged = _normalize_input(input_val, opts)
        p = canonical_platform(platform or merged.pop("platform", None))
        timeout_ms = merged.pop("timeout_ms", None)
        return self._attach(await self._request(p or "music", merged, timeout_ms=timeout_ms))

    async def media(self, input_val: str | dict[str, Any], platform: Optional[str] = None, **opts: Any) -> AsyncResolvedMedia:
        merged = _normalize_input(input_val, opts)
        p = canonical_platform(platform or merged.pop("platform", None))
        timeout_ms = merged.pop("timeout_ms", None)
        return self._attach(await self._request(p or "media", merged, timeout_ms=timeout_ms))

    async def photo(self, input_val: str | dict[str, Any], platform: Optional[str] = None, **opts: Any) -> AsyncResolvedMedia:
        merged = _normalize_input(input_val, opts)
        p = canonical_platform(platform or merged.pop("platform", None))
        timeout_ms = merged.pop("timeout_ms", None)
        return self._attach(await self._request(p or "photo", merged, timeout_ms=timeout_ms))

    async def lyrics(self, input_val: str | dict[str, Any], platform: Optional[str] = None, **opts: Any) -> dict[str, Any]:
        merged = _normalize_input(input_val, opts)
        p = canonical_platform(platform or merged.pop("platform", None))
        timeout_ms = merged.pop("timeout_ms", None)
        return await self._request(f"{p}/lyrics" if p else "music/lyrics", merged, timeout_ms=timeout_ms)

    async def subtitles(self, input_val: str | dict[str, Any], **opts: Any) -> dict[str, Any]:
        merged = _normalize_input(input_val, opts)
        if merged.get("id") and not merged.get("url") and not merged.get("q"):
            merged["q"] = merged["id"]
        timeout_ms = merged.pop("timeout_ms", None)
        return await self._request("youtube/subtitles", merged, timeout_ms=timeout_ms)

    async def playlist(self, input_val: str | dict[str, Any], platform: Optional[str] = None, **opts: Any) -> dict[str, Any]:
        merged = _normalize_input(input_val, opts)
        p = canonical_platform(platform or merged.pop("platform", None))
        timeout_ms = merged.pop("timeout_ms", None)
        return await self._request(f"{p}/playlist" if p else "music/playlist", merged, timeout_ms=timeout_ms)

    async def media_playlist(self, input_val: str | dict[str, Any], **opts: Any) -> dict[str, Any]:
        merged = _normalize_input(input_val, opts)
        merged.pop("platform", None)
        timeout_ms = merged.pop("timeout_ms", None)
        return await self._request("media/playlist", merged, timeout_ms=timeout_ms)

    async def up_next(self, id_val: str, platform: Optional[str] = None, **opts: Any) -> dict[str, Any]:
        merged = _normalize_input(id_val, opts)
        p = canonical_platform(platform or merged.pop("platform", None))
        timeout_ms = merged.pop("timeout_ms", None)
        method = "youtube/upnext" if p == "youtube" else "youtube/music/upnext"
        return await self._request(method, merged, timeout_ms=timeout_ms)

    async def related(self, id_val: str, **opts: Any) -> dict[str, Any]:
        timeout_ms = opts.pop("timeout_ms", None)
        return await self._request("youtube/music/related", _normalize_input(id_val, opts), timeout_ms=timeout_ms)

    async def radio(self, input_val: str | dict[str, Any], **opts: Any) -> dict[str, Any]:
        params = dict(opts)
        params.pop("platform", None)
        timeout_ms = params.pop("timeout_ms", None)
        if isinstance(input_val, str):
            s = input_val.strip()
            if not s:
                raise TypeTubeError("Artist, playlist, or cursor is required", "INVALID_INPUT", 400)
            if re.match(r"^(PL|OLAK|RD|UU|FL|LP|LL)", s) or "list=" in s:
                params["playlist"] = s
            else:
                params["artist"] = s
        elif isinstance(input_val, dict):
            params.update(input_val)
        return await self._request("youtube/music/radio", params, timeout_ms=timeout_ms)

    async def artist(self, id_val: str, **opts: Any) -> dict[str, Any]:
        timeout_ms = opts.pop("timeout_ms", None)
        return await self._request("youtube/music/artist", _normalize_input(id_val, opts), timeout_ms=timeout_ms)

    async def album(self, id_val: str, **opts: Any) -> dict[str, Any]:
        timeout_ms = opts.pop("timeout_ms", None)
        return await self._request("youtube/music/album", _normalize_input(id_val, opts), timeout_ms=timeout_ms)

    async def charts(self, **opts: Any) -> dict[str, Any]:
        opts.pop("platform", None)
        timeout_ms = opts.pop("timeout_ms", None)
        return await self._request("youtube/music/charts", opts, timeout_ms=timeout_ms)

    async def new_releases(self, **opts: Any) -> dict[str, Any]:
        opts.pop("platform", None)
        timeout_ms = opts.pop("timeout_ms", None)
        return await self._request("youtube/music/new-releases", opts, timeout_ms=timeout_ms)

    async def moods(self, id_or_opts: Optional[str | dict[str, Any]] = None, **opts: Any) -> dict[str, Any]:
        params = dict(opts)
        params.pop("platform", None)
        timeout_ms = params.pop("timeout_ms", None)
        if isinstance(id_or_opts, str):
            params["id"] = id_or_opts
        elif isinstance(id_or_opts, dict):
            params.update(id_or_opts)
        return await self._request("youtube/music/moods", params, timeout_ms=timeout_ms)

    async def suggestions(self, query: str) -> dict[str, Any]:
        return await self._request("youtube/music/suggestions", {"q": query})

    async def quota(self) -> dict[str, Any]:
        return await self._request("me/quota")

    async def download_audio(self, input_val: str | dict[str, Any], **opts: Any) -> DownloadResult:
        m = input_val if _is_media_result(input_val) else await self.resolve(input_val)
        return await async_download_audio(m, **opts)

    async def download_video(self, input_val: str | dict[str, Any], **opts: Any) -> DownloadResult:
        m = input_val if _is_media_result(input_val) else await self.resolve(input_val)
        return await async_download_video(m, **opts)

    async def download_media(self, input_val: str | dict[str, Any], **opts: Any) -> DownloadResult:
        m = input_val if _is_media_result(input_val) else await self.resolve(input_val)
        return await async_download_media(m, **opts)
