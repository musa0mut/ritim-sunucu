from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
import yt_dlp
import urllib.request
import os

app = FastAPI(title="Ritim Cloud Audio Backend")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

PLAYER_CLIENTS = ["android", "ios", "tv_embedded", "mweb", "web"]


def _build_ydl_opts(clients=None, audio_only=True):
    opts = {
        "quiet": True,
        "no_warnings": True,
        "noplaylist": True,
        "geo_bypass": True,
        "extractor_args": {
            "youtube": {
                "player_client": clients or PLAYER_CLIENTS,
            }
        },
    }
    if audio_only:
        opts["format"] = "bestaudio[ext=m4a]/bestaudio/best"
    return opts


@app.get("/")
def root():
    return {"status": "ok", "service": "Ritim Cloud Audio Backend"}


@app.get("/search")
def search(q: str = Query(..., min_length=1), limit: int = Query(10, ge=1, le=30)):
    try:
        ydl_opts = _build_ydl_opts(clients=["android", "web"], audio_only=False)
        ydl_opts["extract_flat"] = True
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            info = ydl.extract_info(f"ytsearch{limit}:{q}", download=False)

        entries = info.get("entries") or [] if isinstance(info, dict) else []
        results = []
        for item in entries:
            if not item:
                continue
            vid = item.get("id") or item.get("url")
            url = item.get("webpage_url") or item.get("url")
            if url and not url.startswith("http") and vid:
                url = f"https://www.youtube.com/watch?v={vid}"
            results.append({
                "id": vid,
                "title": item.get("title"),
                "channel": item.get("uploader") or item.get("channel"),
                "duration": item.get("duration"),
                "url": url,
                "thumbnail": (
                    item.get("thumbnail")
                    or (item.get("thumbnails")[-1].get("url") if item.get("thumbnails") else None)
                ),
            })
        return {"query": q, "results": results}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Arama hatasi: {exc}")


def _extract_stream_info(url: str):
    last_error = None
    for client in PLAYER_CLIENTS:
        try:
            ydl_opts = _build_ydl_opts(clients=[client], audio_only=True)
            with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                info = ydl.extract_info(url, download=False)
            if not info:
                continue
            stream_url = info.get("url")
            if not stream_url and info.get("requested_formats"):
                for fmt in reversed(info["requested_formats"]):
                    if fmt.get("url"):
                        stream_url = fmt["url"]
                        break
            if stream_url:
                return {
                    "stream_url": stream_url,
                    "title": info.get("title"),
                    "ext": info.get("ext") or "m4a",
                    "http_headers": info.get("http_headers") or {},
                }
        except Exception as exc:
            last_error = exc
            continue
    raise RuntimeError(f"Failed to extract any player response ({last_error})")


@app.get("/resolve")
def resolve(url: str = Query(..., min_length=1), stream: bool = Query(True)):
    try:
        data = _extract_stream_info(url)
        if not stream:
            return data

        headers = {"User-Agent": "Mozilla/5.0"}
        for k, v in (data.get("http_headers") or {}).items():
            if k.lower() in ("user-agent", "cookie", "referer", "origin"):
                headers[k] = v

        req = urllib.request.Request(data["stream_url"], headers=headers)
        upstream = urllib.request.urlopen(req, timeout=30)
        media_type = upstream.headers.get("Content-Type") or "audio/mp4"

        def iter_chunks():
            try:
                while True:
                    chunk = upstream.read(65536)
                    if not chunk:
                        break
                    yield chunk
            finally:
                upstream.close()

        return StreamingResponse(iter_chunks(), media_type=media_type)
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Cozumleme hatasi: {exc}")


if __name__ == "__main__":
    import uvicorn
    port = int(os.environ.get("PORT", 8000))
    uvicorn.run("server:app", host="0.0.0.0", port=port)
