import os
import re
import time
from urllib.parse import parse_qs, quote, urlparse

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

# target_url -> {"audioUrl": str, "ext": str, "title": str, "durationSec": int, "headers": dict, "ts": float}
_STREAM_CACHE: dict[str, dict] = {}
_CACHE_TTL_SEC = 1800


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


def _is_hls_url(url: str, ext: str = "", protocol: str = "") -> bool:
    u = (url or "").lower()
    e = (ext or "").lower()
    p = (protocol or "").lower()
    return ".m3u8" in u or "hls" in p or "m3u8" in p or e == "m3u8" or "manifest/hls" in u


def _resolve_with_ytdlp(target: str, player_clients: list[str] | None = None) -> dict:
    ydl_opts = {
        "quiet": True,
        "no_warnings": True,
        "format": "bestaudio[ext=m4a][protocol!*=m3u8]/bestaudio[protocol!*=m3u8]/best[protocol!*=m3u8]",
        "noplaylist": True,
        "geo_bypass": True,
        "source_address": "0.0.0.0",
    }
    if player_clients:
        ydl_opts["extractor_args"] = {"youtube": {"player_client": player_clients}}

    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        info = ydl.extract_info(target, download=False)
        if "entries" in info and info["entries"]:
            info = info["entries"][0]
        audio_url = info.get("url")
        ext = info.get("ext") or "m4a"
        protocol = info.get("protocol") or ""
        headers = dict(info.get("http_headers") or {})
        if not audio_url and info.get("requested_formats"):
            fmt = info["requested_formats"][0]
            audio_url = fmt.get("url")
            ext = fmt.get("ext") or ext
            protocol = fmt.get("protocol") or protocol
            headers = dict(fmt.get("http_headers") or headers)
        if not audio_url or _is_hls_url(audio_url, ext, protocol):
            formats = info.get("formats") or []
            non_hls = [
                f for f in formats
                if f.get("url")
                and f.get("acodec") not in (None, "none")
                and not _is_hls_url(f.get("url", ""), f.get("ext", ""), f.get("protocol", ""))
            ]
            if non_hls:
                chosen = max(non_hls, key=lambda f: (f.get("vcodec") == "none", f.get("abr") or 0))
                audio_url = chosen["url"]
                ext = chosen.get("ext") or "m4a"
                headers = dict(chosen.get("http_headers") or headers)
            else:
                raise RuntimeError("HLS olmayan ses akışı bağlantısı bulunamadı")
        return {
            "audioUrl": audio_url,
            "ext": ext,
            "title": info.get("title") or "Parça",
            "durationSec": int(info.get("duration") or 0),
            "headers": headers,
        }


def _resolve_with_piped(video_id: str) -> dict | None:
    for base in PIPED_INSTANCES:
        try:
            resp = httpx.get(f"{base}/streams/{video_id}", timeout=5.0, follow_redirects=True)
            if resp.status_code != 200:
                continue
            data = resp.json()
            streams = [
                s for s in (data.get("audioStreams") or [])
                if s.get("url") and not _is_hls_url(s.get("url", ""))
            ]
            if not streams:
                continue
            m4a_streams = [s for s in streams if "mp4" in (s.get("mimeType") or "").lower() or s.get("format") == "M4A"]
            chosen = max(m4a_streams or streams, key=lambda s: s.get("bitrate") or 0)
            audio_url = chosen.get("url")
            if not audio_url:
                continue
            return {
                "audioUrl": audio_url,
                "ext": "m4a" if m4a_streams else "webm",
                "title": data.get("title") or "Parça",
                "durationSec": int(data.get("duration") or 0),
                "headers": {},
            }
        except Exception as exc:
            print(f"Piped fallback failed ({base}): {exc}", flush=True)
    return None


def _resolve_with_invidious(video_id: str) -> dict | None:
    for base in INVIDIOUS_INSTANCES:
        try:
            resp = httpx.get(f"{base}/api/v1/videos/{video_id}", timeout=5.0, follow_redirects=True)
            if resp.status_code != 200:
                continue
            data = resp.json()
            formats = data.get("adaptiveFormats") or []
            audio_formats = [
                f for f in formats
                if (f.get("type") or "").startswith("audio/")
                and f.get("url")
                and not _is_hls_url(f.get("url", ""))
            ]
            if not audio_formats:
                continue
            m4a_formats = [f for f in audio_formats if "mp4" in (f.get("type") or "").lower()]
            chosen = max(m4a_formats or audio_formats, key=lambda f: int(f.get("bitrate") or 0))
            audio_url = chosen.get("url")
            if not audio_url:
                continue
            return {
                "audioUrl": audio_url,
                "ext": "m4a" if m4a_formats else "webm",
                "title": data.get("title") or "Parça",
                "durationSec": int(data.get("lengthSeconds") or 0),
                "headers": {},
            }
        except Exception as exc:
            print(f"Invidious fallback failed ({base}): {exc}", flush=True)
    return None


def _fetch_youtube_title(target: str) -> str | None:
    try:
        resp = httpx.get(
            "https://www.youtube.com/oembed",
            params={"url": target, "format": "json"},
            timeout=5.0,
        )
        if resp.status_code == 200:
            return resp.json().get("title")
    except Exception:
        pass
    return None


def _resolve_upstream(target: str, force_refresh: bool = False) -> dict:
    now = time.time()
    cached = _STREAM_CACHE.get(target)
    if not force_refresh and cached and (now - cached["ts"]) < _CACHE_TTL_SEC:
        return cached

    errors = []
    for clients in (["android_vr", "ios"], ["tv_embedded", "mweb"], None):
        try:
            res = _resolve_with_ytdlp(target, clients)
            res["ts"] = now
            _STREAM_CACHE[target] = res
            return res
        except Exception as exc:
            errors.append(str(exc))
            print(f"yt-dlp resolve attempt ({clients}) failed: {exc}", flush=True)

    video_id = _extract_video_id(target)
    if video_id:
        for resolver in (_resolve_with_piped, _resolve_with_invidious):
            res = resolver(video_id)
            if res:
                res["ts"] = now
                _STREAM_CACHE[target] = res
                return res

    title = _fetch_youtube_title(target)
    if title:
        try:
            res = _resolve_with_ytdlp(f"scsearch1:{title}")
            res["ts"] = now
            _STREAM_CACHE[target] = res
            return res
        except Exception as exc:
            errors.append(f"SoundCloud fallback: {exc}")
            print(f"SoundCloud fallback failed: {exc}", flush=True)

    last_err = errors[-1] if errors else "Bilinmeyen hata"
    raise HTTPException(status_code=500, detail=f"Çözümleme hatası: {last_err}")


def _public_base_url(request: Request) -> str:
    proto = request.headers.get("x-forwarded-proto") or request.url.scheme
    host = request.headers.get("x-forwarded-host") or request.headers.get("host") or request.url.netloc
    return f"{proto}://{host}".rstrip("/")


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
                thumb = f"https://i.ytimg.com/vi/{vid}/hqdefault.jpg"
                out.append({
                    "id": str(vid),
                    "title": str(title),
                    "artist": str(uploader),
                    "genre": "Müzik",
                    "durationSec": duration,
                    "thumbnailUrl": thumb,
                    "url": url,
                })
            return out
    except Exception as exc:
        print(f"Search error: {exc}", flush=True)
        raise HTTPException(status_code=500, detail=f"Arama hatası: {exc}")


@app.get("/resolve")
def resolve(request: Request, url: str):
    target = (url or "").strip()
    if not target:
        raise HTTPException(status_code=400, detail="url parametresi gerekli")

    resolved = _resolve_upstream(target)
    proxy_url = f"{_public_base_url(request)}/stream?url={quote(target, safe='')}"
    return {
        "audioUrl": proxy_url,
        "ext": resolved.get("ext") or "m4a",
        "title": resolved.get("title") or "Parça",
        "durationSec": int(resolved.get("durationSec") or 0),
    }


@app.get("/stream")
async def stream(request: Request, url: str):
    target = (url or "").strip()
    if not target:
        raise HTTPException(status_code=400, detail="url parametresi gerekli")

    resolved = _resolve_upstream(target)
    req_headers = dict(resolved.get("headers") or {})
    if "range" in request.headers:
        req_headers["Range"] = request.headers["range"]

    client = httpx.AsyncClient(follow_redirects=True, timeout=httpx.Timeout(30.0, read=None))
    req = client.build_request("GET", resolved["audioUrl"], headers=req_headers)
    upstream = await client.send(req, stream=True)

    if upstream.status_code in (403, 410):
        await upstream.aclose()
        resolved = _resolve_upstream(target, force_refresh=True)
        req_headers = dict(resolved.get("headers") or {})
        if "range" in request.headers:
            req_headers["Range"] = request.headers["range"]
        req = client.build_request("GET", resolved["audioUrl"], headers=req_headers)
        upstream = await client.send(req, stream=True)

    if upstream.status_code >= 400:
        await upstream.aclose()
        await client.aclose()
        raise HTTPException(status_code=upstream.status_code, detail=f"Akış hatası: HTTP {upstream.status_code}")

    resp_headers = {"Accept-Ranges": "bytes"}
    for h in ("content-type", "content-length", "content-range"):
        if h in upstream.headers:
            resp_headers[h] = upstream.headers[h]

    async def body_iter():
        try:
            async for chunk in upstream.aiter_bytes(chunk_size=65536):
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
