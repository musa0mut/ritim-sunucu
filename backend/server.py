import os
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
import yt_dlp

app = FastAPI(title="Ritim Cloud Audio Backend")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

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
        raise HTTPException(status_code=500, detail=f"Arama hatası: {exc}")

@app.get("/resolve")
def resolve(url: str):
    target = (url or "").strip()
    if not target:
        raise HTTPException(status_code=400, detail="url parametresi gerekli")
    ydl_opts = {
        "quiet": True,
        "no_warnings": True,
        "format": "bestaudio[ext=m4a]/bestaudio/best",
        "noplaylist": True,
    }
    try:
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            info = ydl.extract_info(target, download=False)
            audio_url = info.get("url")
            if not audio_url and info.get("requested_formats"):
                audio_url = info["requested_formats"][0].get("url")
            if not audio_url:
                raise RuntimeError("Ses akışı bağlantısı bulunamadı")
            return {
                "audioUrl": audio_url,
                "ext": info.get("ext") or "m4a",
                "title": info.get("title") or "Parça",
                "durationSec": int(info.get("duration") or 0),
            }
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Çözümleme hatası: {exc}")

if __name__ == "__main__":
    import uvicorn
    port = int(os.environ.get("PORT", "8000"))
    uvicorn.run("server:app", host="0.0.0.0", port=port)
