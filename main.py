from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
import yt_dlp
import os

os.environ["PATH"] += os.pathsep + os.path.expanduser("~/.deno/bin")

app = FastAPI(title="Pulso Audio Downloader API")

class VideoRequest(BaseModel):
    url: str

@app.post("/get_audio_url")
def get_audio_url(request: VideoRequest):
    """
    Recibe una URL de YouTube y devuelve la URL directa del audio.
    """
    ydl_opts = {
        'format': 'bestaudio/best/ba/b',
        'quiet': True,
        'no_warnings': True,
        'cookiefile': 'cookies.txt',
    }

    try:
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            # Extrae la información sin descargar el archivo
            info = ydl.extract_info(request.url, download=False)
            
            # Busca el mejor formato de audio
            if 'url' in info:
                return {"audio_url": info['url'], "title": info.get('title'), "artist": info.get('uploader')}
            
            # Si no hay URL directa, busca en los formatos
            if 'formats' in info:
                for f in reversed(info['formats']):
                    if f.get('acodec') != 'none' and f.get('vcodec') == 'none':
                        return {"audio_url": f['url'], "title": info.get('title'), "artist": info.get('uploader')}

            raise HTTPException(status_code=404, detail="No se encontró un formato de audio válido.")

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error al procesar el video: {str(e)}")

@app.get("/")
def root():
    return {"message": "Pulso Audio Downloader API está funcionando."}