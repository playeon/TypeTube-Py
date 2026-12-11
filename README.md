# TypeTube Python SDK

**TypeTube** is a high-speed media and music extraction platform supporting **18 audio, video, and social platforms** through a single unified SDK.

Resolve direct stream URLs (up to **4K video** and **HiFi / 272kbps Opus audio**), search across platforms, fetch synced or translated lyrics and word-timed subtitles, browse playlists/artists/albums/charts, and download files at multi-gigabit speeds with **zero external dependencies**.

> **Need an API key?** Message [@TypeTubeBot](https://t.me/TypeTubeBot) on Telegram to generate a free key, view plans and quotas, or ask the built-in AI support assistant.

## Installation

```bash
pip install git+https://github.com/playeon/TypeTube-Py.git
```

Requires **Python 3.10+**. Pure standard library with zero third-party runtime dependencies.

## Quick Start

### Async (Recommended)

```python
import asyncio
import os
from typetube import AsyncTypeTubeClient

async def main():
    async with AsyncTypeTubeClient(api_key=os.environ["TYPETUBE_API_KEY"]) as client:
        song = await client.resolve("blinding lights", platform="youtube-music")
        await song.download_audio(output="./song.m4a")

asyncio.run(main())
```

### Sync

```python
import os
from typetube import TypeTubeClient

with TypeTubeClient(api_key=os.environ["TYPETUBE_API_KEY"]) as client:
    song = client.resolve("blinding lights", platform="youtube-music")
    song.download_audio(output="./song.m4a")
```

## Key Benefits

- **Native Async & Non-Blocking:** `AsyncTypeTubeClient` uses `asyncio` streams and non-blocking parallel workers so high-concurrency bots and APIs never stall.
- **Multi-Gigabit Download Engine:** Streams directly to disk using parallel range workers (`workers=6` and `8 MB` chunks by default) with bounded memory, reaching multi-gigabit speeds out of the box without loading large files into RAM.
- **Fast Resolution:** Persistent connections and response caching keep typical resolutions around ~20-200 ms, even under concurrent workloads.
- **18 Platforms, One API:** Switch platforms with a single `platform` option using display names, slugs, or common aliases (`'YouTube Music'`, `'youtube-music'`, `'youtube_music'`, `'ytmusic'` all work identically).
- **Zero External Dependencies:** Built purely on the Python standard library. Small install footprint and no supply-chain bloat.
- **Resolve Once, Download Directly:** `resolve()`, `music()`, and `media()` return `AsyncResolvedMedia` / `ResolvedMedia` with `download_audio()`, `download_video()`, and `download_media()` attached, avoiding extra round trips.
- **Resilient by Default:** Automatically refreshes expired session tokens, reconnects dropped sockets, and supports opt-in rate-limit backoff (`retry_on_429=True`).
- **Predictable Error Handling:** Every failure raises a typed `TypeTubeError` containing `.code`, `.status_code`, and `.details` for clean `try / except` handling.

## Supported Platforms (18)

| Category | Platforms |
|---|---|
| **Video & Social** | YouTube (`youtube`), X / Twitter (`x`), Pinterest (`pinterest`), MX Player (`mxplayer`), Prime Video (`primevideo`) |
| **Music & Audio** | YouTube Music (`youtube-music`), Spotify (`spotify`), Apple Music (`apple-music`), Deezer (`deezer`), SoundCloud (`soundcloud`), Tidal (`tidal`), JioSaavn (`jiosaavn`), Gaana (`gaana`), Audiomack (`audiomack`), Audius (`audius`), Hearthis (`hearthis`), Mixcloud (`mixcloud`) |

## Configuration

```python
client = AsyncTypeTubeClient(
    api_key=os.environ["TYPETUBE_API_KEY"],
    transport="rpc",            # 'rpc' (default, lowest latency) | 'rest' (HTTPS)
    timeout_ms=30_000,          # per-request timeout in ms

    # Resilience options
    auto_refresh_token=True,    # refresh expired session tokens automatically
    auto_reconnect=True,        # reconnect automatically on dropped connections
    retry_on_429=False,         # wait and retry when rate-limited
    max_rate_limit_retries=2,   # max retry attempts on 429
    max_retry_after_seconds=60, # max wait duration per 429 retry
)
```

## API Overview

### Resolve & Search

| Method | Description |
|---|---|
| `resolve(input, platform=None, **opts)` | Auto-detects any supported URL or search query and returns stream URLs + download helpers. |
| `search(query, platform=None, **opts)` | Searches by query string across any supported platform. |
| `music(input, platform=None, **opts)` | Audio-first music resolution pipeline. |
| `media(input, platform=None, **opts)` | Video + audio resolution pipeline. |
| `photo(input, platform=None, **opts)` | High-resolution image and photo extraction (Pinterest, X). |

### Lyrics, Subtitles & Discovery

| Method | Description |
|---|---|
| `lyrics(input, platform=None, **opts)` | Returns synced lyrics when available. Pass `translate="en"` for a target language. |
| `subtitles(input, **opts)` | Returns word-timed YouTube captions (`lang`, `source`). |
| `playlist(input, platform=None, **opts)` | Fetches music playlists and albums with pagination cursor support. |
| `media_playlist(input, **opts)` | Fetches video and media playlists. |
| `up_next(id, platform=None, **opts)` / `related(id, **opts)` | Returns up-next and related track recommendations. |
| `radio(input, **opts)` | Generates radio queues from a track, artist, or playlist. |
| `artist(id, **opts)` / `album(id, **opts)` | Fetches full artist profiles and album tracklists. |
| `charts(**opts)` / `new_releases(**opts)` / `moods(id=None, **opts)` / `suggestions(query)` | Browse charts, new releases, moods/genres, and search autocomplete suggestions. |
| `quota()` | Returns your API key's current plan and remaining usage quota. |

### Streaming Downloads & Muxing

| Method | Description |
|---|---|
| `download_audio(input, **opts)` | Downloads best audio (accepts a URL, search query, or resolved media object). |
| `download_video(input, **opts)` | Downloads best video (supports `quality='highest' \| '1080p' \| '720p' \| ...`). |
| `download_media(input, **opts)` | Downloads and muxes video + audio using `ffmpeg` (`ffmpeg_path` to override). |

```python
track = await client.music("never gonna give you up")

# Stream to disk with live progress
await track.download_audio(
    output="./track.m4a",
    on_progress=lambda p: print(
        f"\r{p.stage} {p.percent:.1f}% ({p.speed_bps / 1e6:.2f} MB/s)",
        end="",
    ),
)

# Or download into memory by omitting `output`
res = await client.download_video("https://youtu.be/dQw4w9WgXcQ")
```

## Error Handling

```python
from typetube import TypeTubeError

try:
    await client.resolve("https://example.com/unsupported")
except TypeTubeError as err:
    print(err.code, err.status_code, str(err))
    if err.is_rate_limited:
        # err.retry_after: seconds to wait before retrying
        # err.rate_limit:  RateLimitInfo(limit, remaining, reset, retry_after)
        pass
```

## Test

```bash
python3 -m unittest discover -s tests -v
```

## Note

TypeTube uses YouTube as its primary platform and audio/video source. For metadata-only or DRM-protected platforms such as Spotify and Apple Music, TypeTube matches track metadata to publicly available sources and does not attempt to bypass or evade FairPlay or any DRM protections.
