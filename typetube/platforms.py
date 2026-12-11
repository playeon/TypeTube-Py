import re
from typing import Optional

PLATFORM_METHODS: dict[str, str] = {
    "youtube": "youtube",
    "yt": "youtube",
    "youtubemusic": "youtube/music",
    "ytmusic": "youtube/music",
    "ytm": "youtube/music",
    "spotify": "spotify",
    "applemusic": "apple-music",
    "apple": "apple-music",
    "itunes": "apple-music",
    "deezer": "deezer",
    "soundcloud": "soundcloud",
    "sc": "soundcloud",
    "jiosaavn": "jiosaavn",
    "saavn": "jiosaavn",
    "tidal": "tidal",
    "audiomack": "audiomack",
    "gaana": "gaana",
    "audius": "audius",
    "hearthis": "hearthis",
    "mixcloud": "mixcloud",
    "x": "x",
    "twitter": "x",
    "pinterest": "pinterest",
    "pin": "pinterest",
    "mxplayer": "mxplayer",
    "primevideo": "primevideo",
}


def platform_key(platform: str) -> str:
    return re.sub(r"[^a-z0-9]", "", str(platform).lower())


def canonical_platform(platform: Optional[str] = None) -> Optional[str]:
    if platform is None:
        return None
    key = platform_key(platform)
    if key in ("", "auto", "universal"):
        return None
    return PLATFORM_METHODS.get(key, str(platform))
