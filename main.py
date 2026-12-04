"""
Pulso Audio Downloader API (versión mejorada)

Endpoints:
  GET  /                      -> estado
  GET  /health                -> healthcheck (útil para mantener Render despierto)
  GET  /search?q=...&limit=10 -> busca videos en YouTube
  POST /get_audio_url         -> {url} -> metadatos + URL de streaming (/stream/{id})
  GET  /stream/{video_id}     -> proxy del audio (soporta Range; ?download=true para descargar)

Variables de entorno (Render -> Environment):
  API_KEY          (opcional) clave que debe enviar la app en el header X-API-Key
  PUBLIC_BASE_URL  (opcional) ej: https://tu-app.onrender.com
  COOKIES_FILE     (opcional) ruta del cookies.txt (por defecto /etc/secrets/cookies.txt,
                   que es donde Render monta los "Secret Files")
  YT_PLAYER_CLIENTS (opcional) ej: "tv,web_safari". Si no se define, yt-dlp decide solo.
  CACHE_TTL        (opcional) segundos de cache de la extracción (por defecto 1800)

Start command en Render:
  uvicorn main:app --host 0.0.0.0 --port $PORT --proxy-headers --forwarded-allow-ips='*'
"""

import os
import re
import shutil
import threading
import time
from typing import Any, Optional
from urllib.parse import quote, urlparse, parse_qs

import httpx
import yt_dlp
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import StreamingResponse
from pydantic import BaseModel
from starlette.background import BackgroundTask

# --------------------------------------------------------------------------- #
# Configuración
# --------------------------------------------------------------------------- #
API_KEY = os.getenv("API_KEY")
PUBLIC_BASE_URL = os.getenv("PUBLIC_BASE_URL", "").rstrip("/")
CACHE_TTL = int(os.getenv("CACHE_TTL", "1800"))
PLAYER_CLIENTS = [c.strip() for c in os.getenv("YT_PLAYER_CLIENTS", "").split(",") if c.strip()]

# yt-dlp puede intentar escribir en el cookiefile, y /etc/secrets es de solo lectura,
# así que lo copiamos a /tmp.
COOKIES_SRC = os.getenv("COOKIES_FILE", "/etc/secrets/cookies.txt")
COOKIES_PATH: Optional[str] = None
if os.path.exists(COOKIES_SRC):
    COOKIES_PATH = "/tmp/cookies.txt"
    shutil.copy(COOKIES_SRC, COOKIES_PATH)

VIDEO_ID_RE = re.compile(r"^[A-Za-z0-9_-]{11}$")

MIME_BY_EXT = {
    "m4a": "audio/mp4",
    "mp4": "audio/mp4",
    "webm": "audio/webm",
    "opus": "audio/ogg",
    "ogg": "audio/ogg",
    "mp3": "audio/mpeg",
}

app = FastAPI(title="Pulso Audio Downloader API")


# --------------------------------------------------------------------------- #
# Utilidades
# --------------------------------------------------------------------------- #
def check_key(
    x_api_key: Optional[str] = Header(default=None),
    key: Optional[str] = Query(default=None),
):
    """Protege la API si definiste API_KEY. Acepta header X-API-Key o ?key=."""
    if API_KEY and (x_api_key or key) != API_KEY:
        raise HTTPException(status_code=401, detail="API key inválida.")


def extract_video_id(value: str) -> str:
    """Acepta un ID de 11 caracteres o cualquier URL común de YouTube / YouTube Music."""
    value = value.strip()
    if VIDEO_ID_RE.match(value):
        return value

    parsed = urlparse(value if "://" in value else f"https://{value}")
    host = (parsed.hostname or "").lower().removeprefix("www.").removeprefix("m.")

    video_id = None
    if host == "youtu.be":
        video_id = parsed.path.lstrip("/").split("/")[0]
    elif host in ("youtube.com", "music.youtube.com", "youtube-nocookie.com"):
        if parsed.path == "/watch":
            video_id = parse_qs(parsed.query).get("v", [None])[0]
        else:
            parts = [p for p in parsed.path.split("/") if p]
            if len(parts) >= 2 and parts[0] in ("shorts", "embed", "live", "v"):
                video_id = parts[1]

    if not video_id or not VIDEO_ID_RE.match(video_id):
        raise HTTPException(status_code=400, detail="URL o ID de YouTube no válido.")
    return video_id


def base_ydl_opts() -> dict:
    opts: dict[str, Any] = {
        "quiet": True,
        "no_warnings": True,
        "noplaylist": True,
        "socket_timeout": 15,
        "retries": 3,
    }
    if COOKIES_PATH:
        opts["cookiefile"] = COOKIES_PATH
    if PLAYER_CLIENTS:
        opts["extractor_args"] = {"youtube": {"player_client": PLAYER_CLIENTS}}
    return opts


def map_ytdlp_error(e: Exception) -> HTTPException:
    msg = str(e)
    low = msg.lower()
    if "sign in to confirm" in low or "not a bot" in low:
        return HTTPException(
            503,
            "YouTube bloqueó la IP del servidor (anti-bot). Sube un cookies.txt "
            "como Secret File en Render o prueba otro YT_PLAYER_CLIENTS.",
        )
    if any(s in low for s in ("private video", "video unavailable", "removed", "does not exist")):
        return HTTPException(404, "El video no existe o no está disponible.")
    if "age" in low and "restricted" in low:
        return HTTPException(403, "Video con restricción de edad (requiere cookies).")
    return HTTPException(500, f"Error al procesar el video: {msg[:300]}")


# --------------------------------------------------------------------------- #
# Extracción con caché (las URLs de YouTube duran varias horas)
# --------------------------------------------------------------------------- #
_cache: dict[str, tuple[float, dict]] = {}
_cache_lock = threading.Lock()


def _cache_get(video_id: str) -> Optional[dict]:
    with _cache_lock:
        item = _cache.get(video_id)
        if item and time.time() - item[0] < CACHE_TTL:
            return item[1]
        _cache.pop(video_id, None)
    return None


def _cache_set(video_id: str, data: dict) -> None:
    with _cache_lock:
        # evita que crezca sin límite
        if len(_cache) > 200:
            oldest = sorted(_cache.items(), key=lambda kv: kv[1][0])[:50]
            for k, _ in oldest:
                _cache.pop(k, None)
        _cache[video_id] = (time.time(), data)


def _cache_invalidate(video_id: str) -> None:
    with _cache_lock:
        _cache.pop(video_id, None)


def resolve_audio(video_id: str, use_cache: bool = True) -> dict:
    """Devuelve metadatos + URL directa del mejor audio (preferencia m4a para Android)."""
    if use_cache:
        cached = _cache_get(video_id)
        if cached:
            return cached

    opts = base_ydl_opts()
    # m4a primero (compatible con todo Android), luego cualquier audio, luego lo que haya
    opts["format"] = "bestaudio[ext=m4a]/bestaudio/best"

    try:
        with yt_dlp.YoutubeDL(opts) as ydl:
            info = ydl.extract_info(
                f"https://www.youtube.com/watch?v={video_id}", download=False
            )
    except Exception as e:  # yt_dlp.utils.DownloadError y otros
        raise map_ytdlp_error(e)

    # Con un solo formato seleccionado, la URL viene en el nivel superior.
    fmt = info
    if not fmt.get("url") and info.get("requested_formats"):
        fmt = info["requested_formats"][0]

    url = fmt.get("url")
    if not url:
        raise HTTPException(404, "No se encontró ningún formato de audio válido.")
    if str(fmt.get("protocol", "")).startswith("m3u8"):
        raise HTTPException(502, "Solo hay formato HLS para este video; no soportado.")

    ext = fmt.get("ext") or "m4a"
    data = {
        "id": video_id,
        "title": info.get("title"),
        "artist": info.get("artist") or info.get("uploader") or info.get("channel"),
        "duration": info.get("duration"),
        "thumbnail": info.get("thumbnail"),
        "ext": ext,
        "mime": MIME_BY_EXT.get(ext, "audio/mpeg"),
        "abr": fmt.get("abr"),
        "url": url,
        "headers": fmt.get("http_headers") or info.get("http_headers") or {},
    }
    _cache_set(video_id, data)
    return data


def public_base(request: Request) -> str:
    return PUBLIC_BASE_URL or str(request.base_url).rstrip("/")


# --------------------------------------------------------------------------- #
# Modelos
# --------------------------------------------------------------------------- #
class VideoRequest(BaseModel):
    url: str


# --------------------------------------------------------------------------- #
# Endpoints
# --------------------------------------------------------------------------- #
@app.get("/")
def root():
    return {"message": "Pulso Audio Downloader API está funcionando."}


@app.get("/health")
def health():
    return {"status": "ok", "yt_dlp": yt_dlp.version.__version__}


@app.get("/search", dependencies=[Depends(check_key)])
def search(q: str = Query(..., min_length=1, max_length=200), limit: int = Query(10, ge=1, le=25)):
    opts = base_ydl_opts()
    opts["extract_flat"] = "in_playlist"
    try:
        with yt_dlp.YoutubeDL(opts) as ydl:
            info = ydl.extract_info(f"ytsearch{limit}:{q}", download=False)
    except Exception as e:
        raise map_ytdlp_error(e)

    results = []
    for e in info.get("entries", []) or []:
        if not e or not e.get("id"):
            continue
        thumbs = e.get("thumbnails") or []
        results.append(
            {
                "id": e["id"],
                "title": e.get("title"),
                "artist": e.get("uploader") or e.get("channel"),
                "duration": e.get("duration"),
                "thumbnail": thumbs[-1]["url"] if thumbs else None,
            }
        )
    return {"results": results}


@app.post("/get_audio_url", dependencies=[Depends(check_key)])
def get_audio_url(body: VideoRequest, request: Request):
    """
    Recibe una URL (o ID) de YouTube y devuelve metadatos y una URL de streaming
    que pasa por ESTE backend (evita errores 403 por IP distinta).
    """
    video_id = extract_video_id(body.url)
    data = resolve_audio(video_id)

    stream_url = f"{public_base(request)}/stream/{video_id}"
    if API_KEY:
        stream_url += f"?key={quote(API_KEY)}"

    return {
        "id": video_id,
        "audio_url": stream_url,
        "download_url": stream_url + ("&" if API_KEY else "?") + "download=true",
        "title": data["title"],
        "artist": data["artist"],
        "duration": data["duration"],
        "thumbnail": data["thumbnail"],
        "format": data["ext"],
        "bitrate": data["abr"],
    }


@app.get("/stream/{video_id}", dependencies=[Depends(check_key)])
async def stream_audio(video_id: str, request: Request, download: bool = False):
    """
    Proxy del audio. Reenvía el header Range, así ExoPlayer puede hacer seek
    y las descargas se pueden reanudar.
    """
    if not VIDEO_ID_RE.match(video_id):
        raise HTTPException(400, "ID de video no válido.")

    client = httpx.AsyncClient(
        timeout=httpx.Timeout(15.0, read=60.0), follow_redirects=True
    )
    upstream = None
    data = None

    # 2 intentos: si la URL cacheada expiró (403/410), re-extraemos una vez.
    for attempt in range(2):
        data = await run_in_threadpool(resolve_audio, video_id, attempt == 0)

        headers = dict(data["headers"])
        if "range" in request.headers:
            headers["Range"] = request.headers["range"]

        req = client.build_request("GET", data["url"], headers=headers)
        try:
            upstream = await client.send(req, stream=True)
        except httpx.HTTPError as e:
            await client.aclose()
            raise HTTPException(502, f"No se pudo conectar con YouTube: {e}")

        if upstream.status_code < 400:
            break

        await upstream.aclose()
        _cache_invalidate(video_id)
        upstream = None

    if upstream is None:
        await client.aclose()
        raise HTTPException(502, "YouTube rechazó la descarga del audio.")

    out_headers = {"Accept-Ranges": "bytes", "Cache-Control": "no-store"}
    for h in ("Content-Length", "Content-Range"):
        if h in upstream.headers:
            out_headers[h] = upstream.headers[h]

    if download:
        safe_title = re.sub(r'[\\/:*?"<>|]+', "", data["title"] or video_id).strip() or video_id
        filename = f"{safe_title}.{data['ext']}"
        out_headers["Content-Disposition"] = f"attachment; filename*=UTF-8''{quote(filename)}"

    async def cleanup():
        await upstream.aclose()
        await client.aclose()

    return StreamingResponse(
        upstream.aiter_raw(),
        status_code=upstream.status_code,  # 200 o 206 (Partial Content)
        media_type=data["mime"],
        headers=out_headers,
        background=BackgroundTask(cleanup),
    )