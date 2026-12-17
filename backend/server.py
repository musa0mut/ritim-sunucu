import asyncio
import os
import re
import time
from urllib.parse import parse_qs, urlparse

import httpx
import yt_dlp
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import RedirectResponse, StreamingResponse

app = FastAPI(title="Ritim Cloud Audio Backend")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

CHUNK_SIZE = 65536
STREAM_TIMEOUT = httpx.Timeout(connect=10.0, read=60.0, write=10.0, pool=10.0)
_RESOLVE_CACHE: dict[str, dict] = {}
_CACHE_TTL_SEC = 300

PIPED_INSTANCES = [
    "https://pipedapi.kavin.rocks",
    "https://api.piped.private.coffee",
]

INVIDIOUS_INSTANCES = [
    "https://inv.nadeko.net",
    "https://invidious.nerdvpn.de",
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


def _is_hls(url: str, protocol: str = "") -> bool:
    u = (url or "").lower()
    p = (protocol or "").lower()
    return ".m3u8" in u or "m3u8" in p or "hls" in p


def _ytdlp_extract(target: str, player_clients: list[str] | None = None, ignore_errors: bool = False) -> dict:
    ydl_opts = {
        "quiet": True,
        "no_warnings": True,
        "ignoreerrors": ignore_errors,
        "format": "bestaudio[ext=m4a][protocol!*=m3u8]/bestaudio[protocol!*=m3u8]/bestaudio/best",
        "noplaylist": True,
        "geo_bypass": True,
        "source_address": "0.0.0.0",
        "socket_timeout": 8,
        "retries": 1,
    }
    if player_clients:
        ydl_opts["extractor_args"] = {"youtube": {"player_client": player_clients}}

    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        info = ydl.extract_info(target, download=False)
        entries = [e for e in (info.get("entries") or []) if e] if info and "entries" in info else ([info] if info else [])

        # First pass: prefer non-HLS progressive stream
        for entry in entries:
            audio_url = entry.get("url")
            headers = dict(entry.get("http_headers") or {})
            proto = entry.get("protocol") or ""
            if audio_url and not _is_hls(audio_url, proto):
                return {"audio_url": audio_url, "headers": headers, "is_hls": False, "ts": time.time()}
            formats = entry.get("formats") or []
            non_hls = [
                f for f in formats
                if f.get("url")
                and f.get("acodec") not in (None, "none")
                and not _is_hls(f.get("url", ""), f.get("protocol", ""))
            ]
            if non_hls:
                chosen = max(non_hls, key=lambda f: (f.get("vcodec") == "none", f.get("abr") or 0))
                return {
                    "audio_url": chosen["url"],
                    "headers": dict(chosen.get("http_headers") or headers),
                    "is_hls": False,
                    "ts": time.time(),
                }

        # Second pass: allow HLS (.m3u8) stream (ExoPlayer has media3-exoplayer-hls)
        for entry in entries:
            audio_url = entry.get("url")
            headers = dict(entry.get("http_headers") or {})
            if audio_url:
                return {"audio_url": audio_url, "headers": headers, "is_hls": True, "ts": time.time()}
            formats = [f for f in (entry.get("formats") or []) if f.get("url") and f.get("acodec") not in (None, "none")]
            if formats:
                chosen = max(formats, key=lambda f: (f.get("vcodec") == "none", f.get("abr") or 0))
                return {
                    "audio_url": chosen["url"],
                    "headers": dict(chosen.get("http_headers") or headers),
                    "is_hls": True,
                    "ts": time.time(),
                }

        raise RuntimeError("Ses akışı bağlantısı bulunamadı")


def _clean_title(title: str) -> str:
    cleaned = re.sub(r"\b(official\s*(video|audio|music\s*video|lyric\s*video)|4k\s*remaster|lyrics?)\b", " ", title, flags=re.IGNORECASE)
    cleaned = re.sub(r"[\(\)\[\]\|/]+", " ", cleaned)
    return re.sub(r"\s+", " ", cleaned).strip()


def _is_preview_stream(res: dict) -> bool:
    """Detect 30s SoundCloud Go+ preview snippets by m3u8 EXTINF sum or Content-Length."""
    try:
        if res.get("is_hls"):
            r = httpx.get(res["audio_url"], headers=res.get("headers") or {}, timeout=3.0, follow_redirects=True)
            if r.status_code == 200:
                durations = [float(x) for x in re.findall(r"#EXTINF:([0-9]+(?:\.[0-9]+)?)", r.text)]
                if durations and sum(durations) < 45.0:
                    return True
        else:
            r = httpx.head(res["audio_url"], headers=res.get("headers") or {}, timeout=3.0, follow_redirects=True)
            cl = int(r.headers.get("content-length") or 0)
            if 0 < cl < 900_000:
                return True
    except Exception:
        pass
    return False


def _soundcloud_fallback_sync(target: str) -> dict:
    oembed = httpx.get("https://www.youtube.com/oembed", params={"url": target, "format": "json"}, timeout=3.0)
    if oembed.status_code != 200:
        raise RuntimeError(f"oEmbed HTTP {oembed.status_code}")
    raw_title = (oembed.json().get("title") or "").strip()
    title = _clean_title(raw_title) or raw_title
    if not title:
        raise RuntimeError("Parça başlığı alınamadı")

    flat_opts = {
        "quiet": True,
        "no_warnings": True,
        "extract_flat": True,
        "skip_download": True,
        "noplaylist": True,
        "socket_timeout": 5,
    }
    with yt_dlp.YoutubeDL(flat_opts) as ydl:
        info = ydl.extract_info(f"scsearch8:{title}", download=False)
        entries = [e for e in (info.get("entries") or []) if e and e.get("url")]

    full_tracks = [e for e in entries if (e.get("duration") or 0) >= 60]
    short_tracks = [e for e in entries if (e.get("duration") or 0) < 60]
    first_preview: dict | None = None

    for e in full_tracks + short_tracks:
        try:
            res = _ytdlp_extract(e["url"], ignore_errors=False)
            if _is_preview_stream(res):
                if first_preview is None:
                    first_preview = res
                continue
            return res
        except Exception:
            continue

    if first_preview is not None:
        return first_preview
    raise RuntimeError("Ses akışı bağlantısı bulunamadı")


async def _try_piped(video_id: str) -> dict:
    async with httpx.AsyncClient(follow_redirects=True, timeout=6.0) as hc:
        for base in PIPED_INSTANCES:
            try:
                r = await hc.get(f"{base}/streams/{video_id}")
                if r.status_code == 200:
                    streams = [s for s in (r.json().get("audioStreams") or []) if s.get("url")]
                    if streams:
                        best = max(streams, key=lambda s: s.get("bitrate") or 0)
                        return {"audio_url": best["url"], "headers": {}, "is_hls": _is_hls(best["url"]), "ts": time.time()}
            except Exception:
                pass
    raise RuntimeError("Piped yanıt vermedi")


async def _try_invidious(video_id: str) -> dict:
    async with httpx.AsyncClient(follow_redirects=True, timeout=6.0) as hc:
        for base in INVIDIOUS_INSTANCES:
            try:
                r = await hc.get(f"{base}/api/v1/videos/{video_id}")
                if r.status_code == 200:
                    fmts = [f for f in (r.json().get("adaptiveFormats") or []) if (f.get("type") or "").startswith("audio/") and f.get("url")]
                    if fmts:
                        best = max(fmts, key=lambda f: int(f.get("bitrate") or 0))
                        return {"audio_url": best["url"], "headers": {}, "is_hls": _is_hls(best["url"]), "ts": time.time()}
            except Exception:
                pass
    raise RuntimeError("Invidious yanıt vermedi")


async def _get_resolved(target: str, force_refresh: bool = False) -> dict:
    now = time.time()
    cached = _RESOLVE_CACHE.get(target)
    if not force_refresh and cached and (now - cached["ts"]) < _CACHE_TTL_SEC:
        return cached

    errors = []
    # Fast path: SoundCloud via oEmbed (avoids Render 0.1 vCPU contention with YouTube)
    try:
        res = await asyncio.wait_for(asyncio.to_thread(_soundcloud_fallback_sync, target), timeout=10.0)
        _RESOLVE_CACHE[target] = res
        return res
    except Exception as exc:
        errors.append(f"{type(exc).__name__}: {exc}")

    tasks = [
        asyncio.create_task(asyncio.wait_for(asyncio.to_thread(_ytdlp_extract, target, ["android_vr"]), timeout=10.0)),
    ]
    video_id = _extract_video_id(target)
    if video_id:
        tasks.append(asyncio.create_task(asyncio.wait_for(_try_piped(video_id), timeout=6.0)))
        tasks.append(asyncio.create_task(asyncio.wait_for(_try_invidious(video_id), timeout=6.0)))

    try:
        for fut in asyncio.as_completed(tasks):
            try:
                res = await fut
                _RESOLVE_CACHE[target] = res
                return res
            except Exception as exc:
                errors.append(f"{type(exc).__name__}: {exc}")
    finally:
        for t in tasks:
            if not t.done():
                t.cancel()

    raise HTTPException(status_code=500, detail=f"Çözümleme hatası: {' | '.join(errors)}")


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
        "socket_timeout": 10,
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
    if resolved.get("is_hls"):
        async with httpx.AsyncClient(follow_redirects=True, timeout=5.0) as hc:
            chk = await hc.get(resolved["audio_url"], headers=dict(resolved["headers"]))
            if chk.status_code in (403, 410):
                resolved = await _get_resolved(target, force_refresh=True)
        return RedirectResponse(url=resolved["audio_url"], status_code=302)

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
            if resolved.get("is_hls"):
                await client.aclose()
                return RedirectResponse(url=resolved["audio_url"], status_code=302)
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
