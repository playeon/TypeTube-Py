import gzip
import json
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Callable, Optional

from .downloader import (
    DownloadProgress,
    DownloadResult,
    download_audio,
    download_media,
    download_video,
)
from .errors import RateLimitInfo, TypeTubeError
from .neat_client import NeatClient
from .neatpack import unpack
from .platforms import canonical_platform


class ResolvedMedia(dict):
    def __init__(self, data: dict[str, Any]) -> None:
        super().__init__(data)

    def download_audio(
        self,
        quality: Optional[str] = None,
        output: Optional[str] = None,
        workers: Optional[int] = None,
        chunk_size: Optional[int] = None,
        on_progress: Optional[Callable[[DownloadProgress], None]] = None,
    ) -> DownloadResult:
        return download_audio(self, quality=quality, output=output, workers=workers, chunk_size=chunk_size, on_progress=on_progress)

    def download_video(
        self,
        quality: Optional[str] = None,
        output: Optional[str] = None,
        workers: Optional[int] = None,
        chunk_size: Optional[int] = None,
        on_progress: Optional[Callable[[DownloadProgress], None]] = None,
    ) -> DownloadResult:
        return download_video(self, quality=quality, output=output, workers=workers, chunk_size=chunk_size, on_progress=on_progress)

    def download_media(
        self,
        quality: Optional[str | dict[str, str]] = None,
        output: Optional[str] = None,
        workers: Optional[int] = None,
        chunk_size: Optional[int] = None,
        ffmpeg_path: str = "ffmpeg",
        on_progress: Optional[Callable[[DownloadProgress], None]] = None,
    ) -> DownloadResult:
        return download_media(
            self,
            quality=quality,
            output=output,
            workers=workers,
            chunk_size=chunk_size,
            ffmpeg_path=ffmpeg_path,
            on_progress=on_progress,
        )


def _is_media_result(val: Any) -> bool:
    return isinstance(val, dict) and any(k in val for k in ("audioStreams", "videoStreams", "bestAudio"))


def _normalize_input(input_val: str | dict[str, Any], params: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    out = dict(params or {})
    if isinstance(input_val, str):
        s = input_val.strip()
        if not s:
            raise TypeTubeError("Input is required (url or search query)", "INVALID_INPUT", 400)
        if re.match(r"^https?://", s, re.IGNORECASE):
            out["url"] = s
        else:
            out["q"] = s
    elif isinstance(input_val, dict):
        out.update(input_val)
    return out


def _clean_params(params: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in params.items() if v is not None}


def _parse_rate_limit_headers(headers: Any, env_retry_after: Any = None) -> Optional[RateLimitInfo]:
    def num(key: str) -> Optional[int]:
        raw = headers.get(key) if headers else None
        if raw is None:
            return None
        try:
            return int(float(raw))
        except Exception:
            return None

    ra = num("retry-after")
    if ra is None and isinstance(env_retry_after, (int, float)):
        ra = int(env_retry_after)
    info = RateLimitInfo(
        limit=num("x-ratelimit-limit"),
        remaining=num("x-ratelimit-remaining"),
        reset=num("x-ratelimit-reset"),
        retry_after=ra,
    )
    if any(v is not None for v in (info.limit, info.remaining, info.reset, info.retry_after)):
        return info
    return None


def _unwrap_envelope(res: Any) -> Any:
    if isinstance(res, dict) and isinstance(res.get("_gz"), (bytes, bytearray, memoryview)):
        res = unpack(gzip.decompress(res["_gz"]))
    if isinstance(res, dict):
        if res.get("success") is False or res.get("ok") is False:
            err = res.get("error") or {}
            ra = err.get("retryAfter") if isinstance(err.get("retryAfter"), (int, float)) else None
            rl = RateLimitInfo(retry_after=int(ra)) if ra is not None else None
            raise TypeTubeError(
                str(err.get("message") or res.get("message") or "Request failed"),
                str(err.get("code") or "RPC_ERROR"),
                int(err.get("status") or 500),
                err.get("details"),
                retry_after=int(ra) if ra is not None else None,
                rate_limit=rl,
            )
        if "data" in res:
            return res["data"]
    return res


class TypeTubeClient:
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
        self._neat: Optional[NeatClient] = None

    def __enter__(self) -> "TypeTubeClient":
        return self

    def __exit__(self, *_args: Any) -> None:
        self.close()

    @property
    def is_connected(self) -> bool:
        return self.transport == "rest" or (self._neat is not None and self._neat.is_connected and not self._neat.closed)

    def connect(self) -> None:
        if self.transport == "rest":
            return
        if self._neat is not None and self._neat.is_connected and not self._neat.closed:
            return
        kwargs: dict[str, Any] = {"host": self.host, "port": self.port, "timeout_ms": self.timeout_ms}
        if self.origin is not None:
            kwargs["origin"] = self.origin
        self._neat = NeatClient(**kwargs)

    def disconnect(self) -> None:
        if self._neat is not None:
            self._neat.close()
            self._neat = None

    def close(self) -> None:
        self.disconnect()

    def auth(self, api_key: Optional[str] = None, token: Optional[str] = None) -> dict[str, Any]:
        if api_key:
            self.api_key = api_key
        if token:
            self.token = token
        if self.transport == "rest":
            if self.api_key and not self.token:
                return self.exchange_token(self.api_key)
            return {"authenticated": True}
        self.connect()
        assert self._neat is not None
        res = self._neat.invoke("auth", {"apiKey": self.api_key, "token": self.token}, timeout_ms=self.timeout_ms)
        return _unwrap_envelope(res)

    def exchange_token(self, api_key: Optional[str] = None) -> dict[str, Any]:
        key = api_key or self.api_key
        if not key:
            raise TypeTubeError("api_key is required to exchange an SRT token", "MISSING_API_KEY", 400)
        res = self._request("auth/token", {"apiKey": key}, http_method="POST")
        if isinstance(res, dict) and res.get("token"):
            self.token = res["token"]
        return res

    def ping(self) -> dict[str, Any]:
        if self.transport == "rest":
            t0 = time.monotonic()
            self._perform_request("", {}, http_method="GET")
            return {"pong": True, "latencyMs": max(0, int((time.monotonic() - t0) * 1000))}
        self.connect()
        assert self._neat is not None
        return {"pong": True, "latencyMs": self._neat.ping(timeout_ms=self.timeout_ms)}

    def rpc(self, method: str, params: Optional[dict[str, Any]] = None, timeout_ms: Optional[int] = None) -> Any:
        return self._request(method, params or {}, timeout_ms=timeout_ms)

    def _request(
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
                return self._perform_request(method, params or {}, timeout_ms=timeout_ms, http_method=http_method)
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
                        self.exchange_token(self.api_key)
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
                    self.disconnect()
                    self.connect()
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
                        time.sleep(wait_s)
                    continue

                raise

    def _perform_request(
        self,
        method: str,
        params: dict[str, Any],
        timeout_ms: Optional[int] = None,
        http_method: str = "GET",
    ) -> Any:
        cleaned = _clean_params(params)
        t_ms = timeout_ms if (timeout_ms and timeout_ms > 0) else self.timeout_ms

        if self.transport == "rpc":
            self.connect()
            assert self._neat is not None
            payload = dict(cleaned)
            payload["_gz"] = 1
            if self.auto_auth:
                if self.token and "token" not in payload:
                    payload["token"] = self.token
                elif self.api_key and "apiKey" not in payload and "api_key" not in payload and "key" not in payload:
                    payload["apiKey"] = self.api_key
            raw = self._neat.invoke(method, payload, timeout_ms=t_ms)
            return _unwrap_envelope(raw)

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
            qs = urllib.parse.urlencode(
                {k: v if isinstance(v, str) else json.dumps(v) for k, v in cleaned.items()}
            )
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

    def _attach(self, res: Any) -> ResolvedMedia:
        return ResolvedMedia(res if isinstance(res, dict) else {})

    def resolve(self, input_val: str | dict[str, Any], platform: Optional[str] = None, **opts: Any) -> ResolvedMedia:
        merged = _normalize_input(input_val, opts)
        p = canonical_platform(platform or merged.pop("platform", None))
        timeout_ms = merged.pop("timeout_ms", None)
        return self._attach(self._request(p or "resolve", merged, timeout_ms=timeout_ms))

    def search(self, query: str, platform: Optional[str] = None, **opts: Any) -> ResolvedMedia:
        merged = dict(opts)
        merged["q"] = query
        p = canonical_platform(platform or merged.pop("platform", None))
        timeout_ms = merged.pop("timeout_ms", None)
        return self._attach(self._request(p or "resolve", merged, timeout_ms=timeout_ms))

    def music(self, input_val: str | dict[str, Any], platform: Optional[str] = None, **opts: Any) -> ResolvedMedia:
        merged = _normalize_input(input_val, opts)
        p = canonical_platform(platform or merged.pop("platform", None))
        timeout_ms = merged.pop("timeout_ms", None)
        return self._attach(self._request(p or "music", merged, timeout_ms=timeout_ms))

    def media(self, input_val: str | dict[str, Any], platform: Optional[str] = None, **opts: Any) -> ResolvedMedia:
        merged = _normalize_input(input_val, opts)
        p = canonical_platform(platform or merged.pop("platform", None))
        timeout_ms = merged.pop("timeout_ms", None)
        return self._attach(self._request(p or "media", merged, timeout_ms=timeout_ms))

    def photo(self, input_val: str | dict[str, Any], platform: Optional[str] = None, **opts: Any) -> ResolvedMedia:
        merged = _normalize_input(input_val, opts)
        p = canonical_platform(platform or merged.pop("platform", None))
        timeout_ms = merged.pop("timeout_ms", None)
        return self._attach(self._request(p or "photo", merged, timeout_ms=timeout_ms))

    def lyrics(self, input_val: str | dict[str, Any], platform: Optional[str] = None, **opts: Any) -> dict[str, Any]:
        merged = _normalize_input(input_val, opts)
        p = canonical_platform(platform or merged.pop("platform", None))
        timeout_ms = merged.pop("timeout_ms", None)
        return self._request(f"{p}/lyrics" if p else "music/lyrics", merged, timeout_ms=timeout_ms)

    def subtitles(self, input_val: str | dict[str, Any], **opts: Any) -> dict[str, Any]:
        merged = _normalize_input(input_val, opts)
        if merged.get("id") and not merged.get("url") and not merged.get("q"):
            merged["q"] = merged["id"]
        timeout_ms = merged.pop("timeout_ms", None)
        return self._request("youtube/subtitles", merged, timeout_ms=timeout_ms)

    def playlist(self, input_val: str | dict[str, Any], platform: Optional[str] = None, **opts: Any) -> dict[str, Any]:
        merged = _normalize_input(input_val, opts)
        p = canonical_platform(platform or merged.pop("platform", None))
        timeout_ms = merged.pop("timeout_ms", None)
        return self._request(f"{p}/playlist" if p else "music/playlist", merged, timeout_ms=timeout_ms)

    def media_playlist(self, input_val: str | dict[str, Any], **opts: Any) -> dict[str, Any]:
        merged = _normalize_input(input_val, opts)
        merged.pop("platform", None)
        timeout_ms = merged.pop("timeout_ms", None)
        return self._request("media/playlist", merged, timeout_ms=timeout_ms)

    def up_next(self, id_val: str, platform: Optional[str] = None, **opts: Any) -> dict[str, Any]:
        merged = _normalize_input(id_val, opts)
        p = canonical_platform(platform or merged.pop("platform", None))
        timeout_ms = merged.pop("timeout_ms", None)
        method = "youtube/upnext" if p == "youtube" else "youtube/music/upnext"
        return self._request(method, merged, timeout_ms=timeout_ms)

    def related(self, id_val: str, **opts: Any) -> dict[str, Any]:
        timeout_ms = opts.pop("timeout_ms", None)
        return self._request("youtube/music/related", _normalize_input(id_val, opts), timeout_ms=timeout_ms)

    def radio(self, input_val: str | dict[str, Any], **opts: Any) -> dict[str, Any]:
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
        return self._request("youtube/music/radio", params, timeout_ms=timeout_ms)

    def artist(self, id_val: str, **opts: Any) -> dict[str, Any]:
        timeout_ms = opts.pop("timeout_ms", None)
        return self._request("youtube/music/artist", _normalize_input(id_val, opts), timeout_ms=timeout_ms)

    def album(self, id_val: str, **opts: Any) -> dict[str, Any]:
        timeout_ms = opts.pop("timeout_ms", None)
        return self._request("youtube/music/album", _normalize_input(id_val, opts), timeout_ms=timeout_ms)

    def charts(self, **opts: Any) -> dict[str, Any]:
        opts.pop("platform", None)
        timeout_ms = opts.pop("timeout_ms", None)
        return self._request("youtube/music/charts", opts, timeout_ms=timeout_ms)

    def new_releases(self, **opts: Any) -> dict[str, Any]:
        opts.pop("platform", None)
        timeout_ms = opts.pop("timeout_ms", None)
        return self._request("youtube/music/new-releases", opts, timeout_ms=timeout_ms)

    def moods(self, id_or_opts: Optional[str | dict[str, Any]] = None, **opts: Any) -> dict[str, Any]:
        params = dict(opts)
        params.pop("platform", None)
        timeout_ms = params.pop("timeout_ms", None)
        if isinstance(id_or_opts, str):
            params["id"] = id_or_opts
        elif isinstance(id_or_opts, dict):
            params.update(id_or_opts)
        return self._request("youtube/music/moods", params, timeout_ms=timeout_ms)

    def suggestions(self, query: str) -> dict[str, Any]:
        return self._request("youtube/music/suggestions", {"q": query})

    def quota(self) -> dict[str, Any]:
        return self._request("me/quota")

    def download_audio(self, input_val: str | dict[str, Any], **opts: Any) -> DownloadResult:
        m = input_val if _is_media_result(input_val) else self.resolve(input_val)
        return download_audio(m, **opts)

    def download_video(self, input_val: str | dict[str, Any], **opts: Any) -> DownloadResult:
        m = input_val if _is_media_result(input_val) else self.resolve(input_val)
        return download_video(m, **opts)

    def download_media(self, input_val: str | dict[str, Any], **opts: Any) -> DownloadResult:
        m = input_val if _is_media_result(input_val) else self.resolve(input_val)
        return download_media(m, **opts)
