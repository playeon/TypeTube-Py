import os
import re
import subprocess
import tempfile
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any, Callable, Optional

from .errors import TypeTubeError


@dataclass
class DownloadProgress:
    downloaded_bytes: int
    total_bytes: int
    percent: float
    speed_bps: float
    stage: str


@dataclass
class DownloadResult:
    size: int
    buffer: Optional[bytes] = None
    output: Optional[str] = None
    mime_type: Optional[str] = None
    title: Optional[str] = None


def _http_head(url: str, timeout_s: float = 30.0) -> tuple[int, bool]:
    ua = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
    try:
        req = urllib.request.Request(url, method="HEAD", headers={"User-Agent": ua})
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            cl = int(resp.headers.get("Content-Length") or 0)
            if cl > 0:
                return cl, True
    except Exception:
        pass
    try:
        req = urllib.request.Request(url, method="GET", headers={"User-Agent": ua, "Range": "bytes=0-0"})
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            cr = resp.headers.get("Content-Range") or ""
            m = re.search(r"/(\d+)$", cr)
            if m:
                return int(m.group(1)), True
            cl = int(resp.headers.get("Content-Length") or 0)
            if cl > 0:
                return cl, True
    except Exception:
        pass
    return 0, False


def _http_get_bytes(url: str, start: Optional[int] = None, end: Optional[int] = None, timeout_s: float = 60.0) -> bytes:
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"}
    if start is not None and end is not None:
        headers["Range"] = f"bytes={start}-{end}"
    req = urllib.request.Request(url, method="GET", headers=headers)
    with urllib.request.urlopen(req, timeout=timeout_s) as resp:
        if resp.status >= 400:
            raise TypeTubeError(f"HTTP {resp.status}", "DOWNLOAD_FAILED", resp.status)
        return resp.read()


def download_stream_url(
    url: str,
    stage: str = "downloading",
    output: Optional[str] = None,
    workers: Optional[int] = None,
    chunk_size: Optional[int] = None,
    on_progress: Optional[Callable[[DownloadProgress], None]] = None,
) -> DownloadResult:
    w = max(1, min(16, workers or 6))
    cs = max(262144, chunk_size or (8 * 1024 * 1024))

    total_length, accepts_ranges = _http_head(url)
    started_at = time.monotonic()

    if total_length <= 0 or total_length <= cs or not accepts_ranges:
        req = urllib.request.Request(url, method="GET", headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"})
        with urllib.request.urlopen(req, timeout=120.0) as resp:
            if resp.status >= 400:
                raise TypeTubeError(f"Download failed with HTTP {resp.status}", "DOWNLOAD_FAILED", resp.status)
            total = int(resp.headers.get("Content-Length") or total_length or 0)
            downloaded = 0
            if output:
                os.makedirs(os.path.dirname(os.path.abspath(output)), exist_ok=True)
                try:
                    with open(output, "wb") as f:
                        while True:
                            chunk = resp.read(262144)
                            if not chunk:
                                break
                            f.write(chunk)
                            downloaded += len(chunk)
                            if on_progress:
                                elapsed = max(0.001, time.monotonic() - started_at)
                                pct = (downloaded / total * 100.0) if total > 0 else 0.0
                                on_progress(DownloadProgress(downloaded, total or downloaded, pct, downloaded / elapsed, stage))
                    return DownloadResult(size=downloaded, output=output)
                except Exception:
                    try:
                        os.unlink(output)
                    except OSError:
                        pass
                    raise
            chunks: list[bytes] = []
            while True:
                chunk = resp.read(262144)
                if not chunk:
                    break
                chunks.append(chunk)
                downloaded += len(chunk)
                if on_progress:
                    elapsed = max(0.001, time.monotonic() - started_at)
                    pct = (downloaded / total * 100.0) if total > 0 else 0.0
                    on_progress(DownloadProgress(downloaded, total or downloaded, pct, downloaded / elapsed, stage))
            raw = b"".join(chunks)
            return DownloadResult(size=len(raw), buffer=raw)

    ranges: list[tuple[int, int]] = []
    curr = 0
    while curr < total_length:
        end = min(curr + cs - 1, total_length - 1)
        ranges.append((curr, end))
        curr = end + 1

    prog_lock = threading.Lock()
    downloaded_total = 0

    def report(delta: int) -> None:
        nonlocal downloaded_total
        if not on_progress:
            return
        with prog_lock:
            downloaded_total += delta
            elapsed = max(0.001, time.monotonic() - started_at)
            pct = min(100.0, downloaded_total / total_length * 100.0)
            on_progress(DownloadProgress(downloaded_total, total_length, pct, downloaded_total / elapsed, stage))

    if output:
        os.makedirs(os.path.dirname(os.path.abspath(output)), exist_ok=True)
        fh = open(output, "wb")
        try:
            fh.truncate(total_length)
            write_lock = threading.Lock()

            def run_chunk_disk(item: tuple[int, int]) -> None:
                s, e = item
                data = _http_get_bytes(url, s, e)
                with write_lock:
                    fh.seek(s)
                    fh.write(data)
                report(len(data))

            with ThreadPoolExecutor(max_workers=w) as ex:
                list(ex.map(run_chunk_disk, ranges))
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

    def run_chunk_mem(item: tuple[int, int]) -> None:
        s, e = item
        data = _http_get_bytes(url, s, e)
        out_buf[s : s + len(data)] = data
        report(len(data))

    with ThreadPoolExecutor(max_workers=w) as ex:
        list(ex.map(run_chunk_mem, ranges))

    return DownloadResult(size=total_length, buffer=bytes(out_buf))


def _stream_bitrate(s: dict[str, Any]) -> int:
    return int(s.get("bitrate") or s.get("audioBitrate") or 0)


def select_audio_stream(media: dict[str, Any], quality: Optional[str] = None) -> dict[str, Any]:
    streams = list(media.get("audioStreams") or [])
    if not streams and media.get("bestAudio"):
        streams = [media["bestAudio"]]
    if not streams:
        raise TypeTubeError("No audio streams available in media result", "NO_STREAMS", 404)
    if quality and quality not in ("highest", "lowest"):
        by_itag = next((s for s in streams if str(s.get("itag")) == str(quality)), None)
        if by_itag:
            return by_itag
    sorted_streams = sorted(streams, key=_stream_bitrate, reverse=True)
    return sorted_streams[-1] if quality == "lowest" else sorted_streams[0]


def select_video_stream(media: dict[str, Any], quality: Optional[str] = None) -> dict[str, Any]:
    streams = list(media.get("videoStreams") or [])
    if not streams and media.get("bestVideo"):
        streams = [media["bestVideo"]]
    if not streams:
        raise TypeTubeError("No video streams available in media result", "NO_STREAMS", 404)
    if quality and quality not in ("highest", "lowest"):
        by_itag = next((s for s in streams if str(s.get("itag")) == str(quality)), None)
        if by_itag:
            return by_itag
        q_norm = quality.lower()
        by_label = next(
            (
                s
                for s in streams
                if (s.get("qualityLabel") or s.get("quality") or "").lower().startswith(q_norm)
            ),
            None,
        )
        if by_label:
            return by_label

    def score(s: dict[str, Any]) -> tuple[int, int]:
        h = int(s.get("height") or 0)
        if h == 0:
            m = re.search(r"(\d+)", str(s.get("qualityLabel") or s.get("quality") or ""))
            if m:
                h = int(m.group(1))
        return (h, _stream_bitrate(s))

    sorted_streams = sorted(streams, key=score, reverse=True)
    return sorted_streams[-1] if quality == "lowest" else sorted_streams[0]


def download_audio(
    media: dict[str, Any],
    quality: Optional[str] = None,
    output: Optional[str] = None,
    workers: Optional[int] = None,
    chunk_size: Optional[int] = None,
    on_progress: Optional[Callable[[DownloadProgress], None]] = None,
) -> DownloadResult:
    stream = select_audio_stream(media, quality)
    res = download_stream_url(
        stream["url"],
        stage="downloading",
        output=output,
        workers=workers,
        chunk_size=chunk_size,
        on_progress=on_progress,
    )
    res.mime_type = stream.get("mimeType")
    res.title = media.get("title")
    return res


def download_video(
    media: dict[str, Any],
    quality: Optional[str] = None,
    output: Optional[str] = None,
    workers: Optional[int] = None,
    chunk_size: Optional[int] = None,
    on_progress: Optional[Callable[[DownloadProgress], None]] = None,
) -> DownloadResult:
    stream = select_video_stream(media, quality)
    res = download_stream_url(
        stream["url"],
        stage="downloading",
        output=output,
        workers=workers,
        chunk_size=chunk_size,
        on_progress=on_progress,
    )
    res.mime_type = stream.get("mimeType")
    res.title = media.get("title")
    return res


def download_media(
    media: dict[str, Any],
    quality: Optional[str | dict[str, str]] = None,
    output: Optional[str] = None,
    workers: Optional[int] = None,
    chunk_size: Optional[int] = None,
    ffmpeg_path: str = "ffmpeg",
    on_progress: Optional[Callable[[DownloadProgress], None]] = None,
) -> DownloadResult:
    video_q = quality.get("video") if isinstance(quality, dict) else quality
    audio_q = quality.get("audio") if isinstance(quality, dict) else None
    video_stream = select_video_stream(media, video_q)
    audio_stream = select_audio_stream(media, audio_q)

    tmp_dir = tempfile.mkdtemp(prefix="typetube-mux-")
    tmp_v = os.path.join(tmp_dir, "video.bin")
    tmp_a = os.path.join(tmp_dir, "audio.bin")
    tmp_out = output or os.path.join(tmp_dir, "out.mp4")
    mux_workers = workers if workers is not None else 4

    try:
        with ThreadPoolExecutor(max_workers=2) as ex:
            fv = ex.submit(
                download_stream_url,
                video_stream["url"],
                "downloading_video",
                tmp_v,
                mux_workers,
                chunk_size,
                on_progress,
            )
            fa = ex.submit(
                download_stream_url,
                audio_stream["url"],
                "downloading_audio",
                tmp_a,
                mux_workers,
                chunk_size,
                on_progress,
            )
            fv.result()
            fa.result()

        if on_progress:
            on_progress(DownloadProgress(0, 0, 100.0, 0.0, "muxing"))

        if output:
            os.makedirs(os.path.dirname(os.path.abspath(output)), exist_ok=True)

        proc = subprocess.run(
            [ffmpeg_path, "-y", "-i", tmp_v, "-i", tmp_a, "-c", "copy", "-movflags", "+faststart", tmp_out],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        if proc.returncode != 0:
            raise TypeTubeError(f"ffmpeg failed (code {proc.returncode}): {proc.stderr[:300]}", "MUX_FAILED", 500)

        if output:
            size = os.path.getsize(tmp_out)
            return DownloadResult(size=size, output=tmp_out, mime_type="video/mp4", title=media.get("title"))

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
