"""
config.py - Configurações da aplicação Web / VPS
Google Drive Video Compressor Pro — VPS 24/7
Lista todos os arquivos da pasta (vídeos, PDFs, imagens, documentos, etc.),
comprime apenas os vídeos (~90% menores) na VPS, reupa na mesma pasta/subpasta
e exclui definitivamente os originais SOMENTE ao final de todo o lote confirmado.
"""

import os

# ─── Diretórios persistentes (compatível com Docker Volumes e VPS) ───────────
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.environ.get("DATA_DIR", os.path.join(BASE_DIR, "data"))
TEMP_DIR = os.environ.get("TEMP_DIR", os.path.join(DATA_DIR, "temp"))

os.makedirs(DATA_DIR, exist_ok=True)
os.makedirs(TEMP_DIR, exist_ok=True)

# ─── Autenticação OAuth2 Google Drive ────────────────────────────────────────
# Escopo completo 'drive' é necessário para poder excluir definitivamente
# arquivos originais que não foram criados originalmente por este OAuth client.
SCOPES = [
    "https://www.googleapis.com/auth/drive",
]

CREDENTIALS_FILE = os.path.join(DATA_DIR, "credentials.json")
TOKEN_FILE = os.path.join(DATA_DIR, "token.json")
BATCH_MANIFEST_FILE = os.path.join(DATA_DIR, "batch_manifest.json")

# ─── Servidor Web ───────────────────────────────────────────────────────────
HOST = os.environ.get("HOST", "0.0.0.0")
PORT = int(os.environ.get("PORT", "8001"))
WEB_PASSWORD = os.environ.get("WEB_PASSWORD", "").strip()

# ─── Transferência & Workers ─────────────────────────────────────────────────
CHUNK_SIZE = 1024 * 1024 * 8  # 8 MB por chunk resumível
MAX_CONCURRENT_WORKERS = int(os.environ.get("MAX_CONCURRENT_WORKERS", "2"))
MAX_STATIONS_CAP = int(os.environ.get("MAX_STATIONS_CAP", "8"))

# ─── Compressão de Vídeo (~90% menor = 10% do tamanho original) ──────────────
FFMPEG_PATH = os.environ.get("FFMPEG_PATH", None)
COMPRESS_CODEC = os.environ.get("COMPRESS_CODEC", "libx265")
COMPRESS_PRESET = os.environ.get("COMPRESS_PRESET", "fast")
COMPRESS_CRF = int(os.environ.get("COMPRESS_CRF", "28"))
COMPRESS_THREADS_PER_JOB = int(os.environ.get("COMPRESS_THREADS_PER_JOB", "2"))
TARGET_REDUCTION_PCT = float(os.environ.get("TARGET_REDUCTION_PCT", "90.0"))
MIN_ACCEPTABLE_REDUCTION_PCT = float(os.environ.get("MIN_ACCEPTABLE_REDUCTION_PCT", "80.0"))

# Marca gravada em appProperties no Google Drive para evitar recomprimir vídeos já processados
APP_PROPERTY_KEY = "compressed_by"
APP_PROPERTY_VALUE = "drive_compressor_vps"

# Faxina automática de TEMP_DIR para sobras órfãs antigas
TEMP_SWEEP_INTERVAL_S = int(os.environ.get("TEMP_SWEEP_INTERVAL_S", "600"))
TEMP_MAX_AGE_S = int(os.environ.get("TEMP_MAX_AGE_S", "7200"))

# ─── Classificação de Tipos de Arquivo ───────────────────────────────────────
VIDEO_EXTENSIONS = {
    ".mp4", ".avi", ".mkv", ".mov", ".wmv", ".flv",
    ".webm", ".m4v", ".3gp", ".mpg", ".mpeg", ".ogv",
    ".ts", ".divx", ".f4v", ".mts", ".m2ts",
}

PDF_EXTENSIONS = {".pdf"}

IMAGE_EXTENSIONS = {
    ".jpg", ".jpeg", ".png", ".webp", ".gif", ".bmp", ".tiff", ".tif", ".heic", ".svg",
}

DOC_EXTENSIONS = {
    ".doc", ".docx", ".xls", ".xlsx", ".ppt", ".pptx", ".odt", ".ods", ".odp",
    ".txt", ".md", ".csv", ".rtf", ".epub",
}


def classify_file(name: str, mime_type: str) -> str:
    """
    Classifica qualquer arquivo do Google Drive em:
    'video', 'pdf', 'image', 'document' ou 'other'.
    """
    mime = (mime_type or "").lower().strip()
    ext = os.path.splitext(name or "")[1].lower()

    if mime.startswith("video/") or ext in VIDEO_EXTENSIONS:
        return "video"
    if mime == "application/pdf" or ext in PDF_EXTENSIONS:
        return "pdf"
    if mime.startswith("image/") or ext in IMAGE_EXTENSIONS:
        return "image"
    if (
        mime.startswith("application/vnd.google-apps.document")
        or mime.startswith("application/vnd.google-apps.spreadsheet")
        or mime.startswith("application/vnd.google-apps.presentation")
        or "wordprocessingml" in mime
        or "spreadsheetml" in mime
        or "presentationml" in mime
        or mime.startswith("text/")
        or ext in DOC_EXTENSIONS
    ):
        return "document"
    return "other"
