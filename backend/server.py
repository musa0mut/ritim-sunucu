import asyncio
import os
import re
import time
from urllib.parse import parse_qs, urlparse

import httpx
import yt_dlp
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse

app = FastAPI(title="Ritim Cloud Audio Backend")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

CHUNK_SIZE = 65536
STREAM_TIMEOUT = httpx.Timeout(connect=15.0, read=60.0, write=15.0, pool=15.0)
_RESOLVE_CACHE: dict[str, dict] = {}
_CACHE_TTL_SEC = 1800

PIPED_INSTANCES = [
    "https://pipedapi.kavin.rocks",
    "https://pipedapi.adminforge.de",
    "https://api.piped.private.coffee",
]

INVIDIOUS_INSTANCES = [
    "https://inv.nadeko.net",
    "https://invidious.nerdvpn.de",
    "https://yewtu.be",
]


def _extract_video_id(url: str) -> str | None:
    parsed = urlparse(url)
    host = (parsed.hostname or "").lower()
    if "youtu.be" in host:
        vid = parsed.path.lstrip("/").split("/")[0]
        return vid or None
    if "youtube.com" in host or "music.youtube.com" in host:
        if parsed.path == "/watch":
            return parse_qs(parsed.query).get("v", [None])[0]
        match = re.match(r"^/(shorts|embed|v)/([^/?]+)", parsed.path)
        if match:
            return match.group(2)
    return None


def _is_hls(url: str, ext: str = "", protocol: str = "") -> bool:
    u = (url or "").lower()
    return ".m3u8" in u or "hls" in (protocol or "").lower() or "m3u8" in (protocol or "").lower() or (ext or "").lower() == "m4a" and ".m3u8" in u


def _ytdlp_extract(target: str, player_clients: list[str] | None = None) -> dict:
    ydl_opts = {
        "quiet": True,
        "no_warnings": True,
        "format": "bestaudio[ext=m4a][protocol!*=m3u8]/bestaudio[protocol!*=m3u8]/bestaudio/best",
        "noplaylist": True,
        "geo_bypass": True,
        "source_address": "0.0.0.0",
        "socket_timeout": 8,
    }
    if player_clients:
        ydl_opts["extractor_args"] = {"youtube": {"player_client": player_clients}}

    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        info = ydl.extract_info(target, download=False)
        if info and "entries" in info and info["entries"]:
            info = info["entries"][0]
        audio_url = (info or {}).get("url")
        headers = dict((info or {}).get("http_headers") or {})
        if not audio_url and (info or {}).get("requested_formats"):
            fmt = info["requested_formats"][0]
            audio_url = fmt.get("url")
            headers = dict(fmt.get("http_headers") or headers)
        if not audio_url or ".m3u8" in audio_url.lower():
            formats = (info or {}).get("formats") or []
            non_hls = [
                f for f in formats
                if f.get("url")
                and f.get("acodec") not in (None, "none")
                and ".m3u8" not in f.get("url", "").lower()
                and "m3u8" not in (f.get("protocol") or "").lower()
            ]
            if non_hls:
                chosen = max(non_hls, key=lambda f: (f.get("vcodec") == "none", f.get("abr") or 0))
                audio_url = chosen["url"]
                headers = dict(chosen.get("http_headers") or headers)
        if not audio_url:
            raise RuntimeError("Ses akışı bağlantısı bulunamadı")
        return {"audio_url": audio_url, "headers": headers, "ts": time.time()}


def _extract_audio_sync(target: str) -> dict:
    last_err = None
    for clients in (["android_vr", "tv_embedded"], ["android", "mweb", "web"]):
        try:
            return _ytdlp_extract(target, clients)
        except Exception as exc:
            last_err = exc
            print(f"yt-dlp ({clients}) failed: {exc}", flush=True)

    video_id = _extract_video_id(target)
    if video_id:
        for base in PIPED_INSTANCES:
            try:
                r = httpx.get(f"{base}/streams/{video_id}", timeout=4.0, follow_redirects=True)
                if r.status_code == 200:
                    streams = [s for s in (r.json().get("audioStreams") or []) if s.get("url") and ".m3u8" not in s["url"].lower()]
                    if streams:
                        best = max(streams, key=lambda s: s.get("bitrate") or 0)
                        return {"audio_url": best["url"], "headers": {}, "ts": time.time()}
            except Exception as exc:
                print(f"Piped ({base}) failed: {exc}", flush=True)

        for base in INVIDIOUS_INSTANCES:
            try:
                r = httpx.get(f"{base}/api/v1/videos/{video_id}", timeout=4.0, follow_redirects=True)
                if r.status_code == 200:
                    fmts = [f for f in (r.json().get("adaptiveFormats") or []) if (f.get("type") or "").startswith("audio/") and f.get("url") and ".m3u8" not in f["url"].lower()]
                    if fmts:
                        best = max(fmts, key=lambda f: int(f.get("bitrate") or 0))
                        return {"audio_url": best["url"], "headers": {}, "ts": time.time()}
            except Exception as exc:
                print(f"Invidious ({base}) failed: {exc}", flush=True)

    try:
        oembed = httpx.get("https://www.youtube.com/oembed", params={"url": target, "format": "json"}, timeout=4.0)
        if oembed.status_code == 200:
            title = (oembed.json().get("title") or "").strip()
            if title:
                return _ytdlp_extract(f"scsearch1:{title}")
    except Exception as exc:
        last_err = exc
        print(f"SoundCloud fallback failed: {exc}", flush=True)

    raise RuntimeError(str(last_err or "Ses akışı çözülemedi"))


async def _get_resolved(target: str, force_refresh: bool = False) -> dict:
    now = time.time()
    cached = _RESOLVE_CACHE.get(target)
    if not force_refresh and cached and (now - cached["ts"]) < _CACHE_TTL_SEC:
        return cached
    try:
        res = await asyncio.to_thread(_extract_audio_sync, target)
        _RESOLVE_CACHE[target] = res
        return res
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Çözümleme hatası: {exc}")


@app.get("/")
def root():
    return {"status": "ok", "service": "Ritim Cloud Audio Backend"}


@app.get("/search")
def search(q: str, limit: int = 15):
    term = (q or "").strip()
    if not term:
        return []
    safe_limit = max(1, min(limit, 25))
    ydl_opts = {
        "quiet": True,
        "no_warnings": True,
        "skip_download": True,
        "extract_flat": True,
        "noplaylist": True,
        "geo_bypass": True,
        "source_address": "0.0.0.0",
        "socket_timeout": 15,
    }
    try:
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            info = ydl.extract_info(f"ytsearch{safe_limit}:{term}", download=False)
            entries = info.get("entries") or []
            out = []
            for idx, e in enumerate(entries):
                if not e:
                    continue
                vid = e.get("id") or f"vid_{idx}"
                title = e.get("title") or term
                uploader = e.get("uploader") or e.get("channel") or "YouTube"
                duration = int(e.get("duration") or 0)
                url = e.get("url") or f"https://www.youtube.com/watch?v={vid}"
                if not url.startswith("http"):
                    url = f"https://www.youtube.com/watch?v={vid}"
                out.append({
                    "id": str(vid),
                    "title": str(title),
                    "artist": str(uploader),
                    "genre": "Müzik",
                    "durationSec": duration,
                    "thumbnailUrl": f"https://i.ytimg.com/vi/{vid}/hqdefault.jpg",
                    "url": url,
                })
            return out
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Arama hatası: {exc}")


@app.get("/resolve")
async def resolve(request: Request, url: str):
    target = (url or "").strip()
    if not target:
        raise HTTPException(status_code=400, detail="url parametresi gerekli")

    resolved = await _get_resolved(target)
    upstream_headers = dict(resolved["headers"])
    if "range" in request.headers:
        upstream_headers["Range"] = request.headers["range"]

    client = httpx.AsyncClient(follow_redirects=True, timeout=STREAM_TIMEOUT)
    try:
        req = client.build_request("GET", resolved["audio_url"], headers=upstream_headers)
        upstream = await client.send(req, stream=True)
        if upstream.status_code in (403, 410):
            await upstream.aclose()
            resolved = await _get_resolved(target, force_refresh=True)
            upstream_headers = dict(resolved["headers"])
            if "range" in request.headers:
                upstream_headers["Range"] = request.headers["range"]
            req = client.build_request("GET", resolved["audio_url"], headers=upstream_headers)
            upstream = await client.send(req, stream=True)
    except HTTPException:
        await client.aclose()
        raise
    except Exception as exc:
        await client.aclose()
        raise HTTPException(status_code=502, detail=f"Akış bağlantı hatası: {exc}")

    if upstream.status_code >= 400:
        status_code = upstream.status_code
        await upstream.aclose()
        await client.aclose()
        raise HTTPException(status_code=status_code, detail=f"Akış hatası: HTTP {status_code}")

    resp_headers = {"Accept-Ranges": "bytes"}
    for h in ("content-type", "content-length", "content-range"):
        if h in upstream.headers:
            resp_headers[h] = upstream.headers[h]

    async def body_iter():
        try:
            async for chunk in upstream.aiter_bytes(chunk_size=CHUNK_SIZE):
                yield chunk
        finally:
            await upstream.aclose()
            await client.aclose()

    return StreamingResponse(
        body_iter(),
        status_code=upstream.status_code,
        headers=resp_headers,
        media_type=upstream.headers.get("content-type", "audio/mp4"),
    )


if __name__ == "__main__":
    import uvicorn

    port = int(os.environ.get("PORT", "8000"))
    uvicorn.run("server:app", host="0.0.0.0", port=port)
