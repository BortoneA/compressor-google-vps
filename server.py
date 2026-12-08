"""
server.py - Servidor Web FastAPI 24/7 para o Google Drive Video Compressor Pro (VPS)
Lista todos os arquivos de uma pasta do Drive (vídeos, PDFs, imagens, docs, outros),
comprime apenas os vídeos (~90% menores) na VPS, reupa na mesma pasta/subpasta e
exclui definitivamente os originais SOMENTE ao final de todo o lote confirmado.
"""

import os
import secrets
import threading
from typing import Any, Dict, List, Optional

import uvicorn
from fastapi import Depends, FastAPI, File, HTTPException, Request, UploadFile
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

import config
from batch_engine import BatchCompressionEngine
from drive_api import DriveAPI

app = FastAPI(title="Google Drive Video Compressor Pro — VPS 24/7", version="1.0.0")

# ─── Estado Global Persistente 24/7 ──────────────────────────────────────────
drive = DriveAPI()
drive.load_saved_token()
engine = BatchCompressionEngine(drive)
engine.start_temp_janitor()

scan_state: Dict[str, Any] = {
    "scanning": False,
    "folder_id": "",
    "folder_name": "",
    "progress": "",
    "error": "",
    "partial": False,
    "complete": False,
    "skipped_subfolders": [],
    "files": [],
}
scan_lock = threading.Lock()


# ─── Proteção Opcional por Senha ─────────────────────────────────────────────
def verify_auth(request: Request):
    if not config.WEB_PASSWORD:
        return True
    token = request.headers.get("X-Access-Key", "") or request.query_params.get("key", "")
    if not secrets.compare_digest(token, config.WEB_PASSWORD):
        raise HTTPException(status_code=401, detail="Senha de acesso inválida.")
    return True


# ─── Schemas ─────────────────────────────────────────────────────────────────
class OAuthFinishReq(BaseModel):
    code_or_url: str


class ScanReq(BaseModel):
    folder_url: str
    recursive: bool = True


class StartBatchReq(BaseModel):
    mode: str = "all_videos"  # "all_videos" ou "selected"
    file_ids: List[str] = []
    target_reduction_pct: float = config.TARGET_REDUCTION_PCT
    min_acceptable_reduction_pct: float = config.MIN_ACCEPTABLE_REDUCTION_PCT
    include_already_compressed: bool = False
    confirm_partial: bool = False


class LimitsReq(BaseModel):
    max_download_mbps: Optional[float] = None
    max_upload_mbps: Optional[float] = None
    max_concurrent_stations: Optional[int] = None
    daily_data_limit_gb: Optional[float] = None
    monthly_data_limit_gb: Optional[float] = None
    max_cpu_percent: Optional[float] = None
    max_ram_percent: Optional[float] = None
    max_disk_usage_percent: Optional[float] = None


class PresetReq(BaseModel):
    preset: str


# ─── Arquivos Estáticos & Painel ─────────────────────────────────────────────
STATIC_DIR = os.path.join(config.BASE_DIR, "static")
os.makedirs(STATIC_DIR, exist_ok=True)
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


@app.get("/", response_class=HTMLResponse)
def index():
    index_path = os.path.join(STATIC_DIR, "index.html")
    with open(index_path, "r", encoding="utf-8") as f:
        return HTMLResponse(content=f.read())


@app.get("/api/health")
def health():
    return {"ok": True, "password_required": bool(config.WEB_PASSWORD)}


def _compute_scan_summary(files: List[Dict[str, Any]], target_reduction_pct: float = 90.0) -> Dict[str, Any]:
    counts = {
        "total": len(files),
        "video": 0,
        "video_eligible": 0,
        "video_already_compressed": 0,
        "video_blocked": 0,
        "pdf": 0,
        "image": 0,
        "document": 0,
        "other": 0,
        "non_video_total": 0,
    }
    total_bytes = 0
    eligible_video_bytes = 0
    non_video_bytes = 0

    for f in files:
        cat = f.get("category", "other")
        sz = int(f.get("size", 0) or 0)
        total_bytes += sz
        if cat in counts:
            counts[cat] += 1
        else:
            counts["other"] += 1

        if cat == "video":
            if f.get("already_compressed"):
                counts["video_already_compressed"] += 1
            elif f.get("eligible_video") and f.get("can_delete", True):
                counts["video_eligible"] += 1
                eligible_video_bytes += sz
            else:
                counts["video_blocked"] += 1
        else:
            counts["non_video_total"] += 1
            non_video_bytes += sz

    est_compressed_video_bytes = int(eligible_video_bytes * (1.0 - max(0.0, min(97.0, target_reduction_pct)) / 100.0))
    est_saved_bytes = max(0, eligible_video_bytes - est_compressed_video_bytes)

    return {
        "counts": counts,
        "bytes": {
            "total_folder_bytes": total_bytes,
            "eligible_video_bytes": eligible_video_bytes,
            "non_video_kept_bytes": non_video_bytes,
            "estimated_video_after_bytes": est_compressed_video_bytes,
            "estimated_saved_bytes": est_saved_bytes,
        },
    }


@app.get("/api/state", dependencies=[Depends(verify_auth)])
def get_state():
    with scan_lock:
        files_snapshot = list(scan_state["files"])
        skipped = list(scan_state.get("skipped_subfolders") or [])
        summary = _compute_scan_summary(files_snapshot, config.TARGET_REDUCTION_PCT)
        scan_info = {
            "scanning": scan_state["scanning"],
            "folder_id": scan_state["folder_id"],
            "folder_name": scan_state["folder_name"],
            "progress": scan_state["progress"],
            "error": scan_state["error"],
            "partial": bool(scan_state.get("partial", False)),
            "complete": bool(scan_state.get("complete", False)),
            "skipped_subfolders": skipped,
            "skipped_subfolders_count": len(skipped),
            "summary": summary,
        }

    return {
        "auth": {
            "authenticated": drive.is_authenticated(),
            "email": drive.user_email,
            "has_credentials": os.path.exists(config.CREDENTIALS_FILE),
            "has_token": os.path.exists(config.TOKEN_FILE),
            "auth_error": drive.last_auth_error,
        },
        "scan": scan_info,
        "batch": engine.get_snapshot(),
        "monitor": engine.resource_guard.get_snapshot(),
    }


# ─── Rotas de Autenticação Google OAuth2 ─────────────────────────────────────
@app.post("/api/auth/upload/{kind}", dependencies=[Depends(verify_auth)])
async def upload_auth_file(kind: str, file: UploadFile = File(...)):
    mapping = {
        "credentials": config.CREDENTIALS_FILE,
        "token": config.TOKEN_FILE,
    }
    if kind not in mapping:
        raise HTTPException(status_code=400, detail="Tipo inválido (use 'credentials' ou 'token').")

    content = await file.read()
    if not content:
        raise HTTPException(status_code=400, detail="Arquivo enviado está vazio.")

    target = mapping[kind]
    with open(target, "wb") as f:
        f.write(content)

    msg = f"Arquivo {kind}.json salvo com sucesso."
    if kind == "token":
        ok = drive.load_saved_token()
        if ok:
            msg = f"Conectado como {drive.user_email}!"
            engine._log(f"🔑 Token OAuth carregado com sucesso ({drive.user_email}).")
        else:
            err = drive.last_auth_error or "token.json inválido ou sem escopo completo do Drive."
            raise HTTPException(status_code=400, detail=err)

    return {"ok": True, "message": msg, "email": drive.user_email}


@app.post("/api/auth/oauth-url", dependencies=[Depends(verify_auth)])
def get_oauth_url():
    try:
        url = drive.create_headless_oauth_url()
        return {"ok": True, "url": url}
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/api/auth/oauth-finish", dependencies=[Depends(verify_auth)])
def finish_oauth(req: OAuthFinishReq):
    try:
        email = drive.finish_headless_oauth(req.code_or_url)
        engine._log(f"✅ Autenticado no Google Drive (escopo completo) como: {email}")
        return {"ok": True, "email": email}
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/api/auth/logout", dependencies=[Depends(verify_auth)])
def logout():
    drive.logout()
    engine._log("🚪 Sessão Google Drive desconectada.")
    return {"ok": True}


# ─── Rotas de Varredura e Listagem Completa ──────────────────────────────────
@app.post("/api/scan", dependencies=[Depends(verify_auth)])
def start_scan(req: ScanReq):
    if not drive.is_authenticated():
        raise HTTPException(status_code=401, detail="Conecte sua conta Google Drive primeiro.")

    folder_id = DriveAPI.extract_folder_id(req.folder_url)
    if not folder_id:
        raise HTTPException(status_code=400, detail="Link ou ID de pasta do Google Drive inválido.")

    with scan_lock:
        if scan_state["scanning"]:
            raise HTTPException(status_code=409, detail="Já existe uma listagem em andamento.")
        scan_state["scanning"] = True
        scan_state["folder_id"] = folder_id
        scan_state["folder_name"] = ""
        scan_state["progress"] = "Acessando pasta no Google Drive..."
        scan_state["error"] = ""
        scan_state["partial"] = False
        scan_state["complete"] = False
        scan_state["skipped_subfolders"] = []
        scan_state["files"] = []

    def worker():
        try:
            info = drive.get_folder_info(folder_id)
            fname = info.get("name", "Pasta do Drive")
            with scan_lock:
                scan_state["folder_name"] = fname
            engine._log(f"📂 Listando todos os arquivos de '{fname}' ({folder_id})...")

            def on_prog(msg: str):
                with scan_lock:
                    scan_state["progress"] = msg

            files = drive.list_all_files_in_folder(folder_id, recursive=req.recursive, on_progress=on_prog)
            skipped = list(drive.last_scan_skipped_subfolders or [])
            is_partial = len(skipped) > 0
            summary = _compute_scan_summary(files)
            c = summary["counts"]

            with scan_lock:
                scan_state["files"] = files
                scan_state["skipped_subfolders"] = skipped
                scan_state["partial"] = is_partial
                scan_state["complete"] = not is_partial
                scan_state["progress"] = (
                    f"{c['total']} arquivo(s) listado(s): {c['video']} vídeo(s), "
                    f"{c['pdf']} PDF(s), {c['image'] + c['document'] + c['other']} outro(s)."
                )

            engine._log(
                f"📋 Listagem concluída em '{fname}': {c['total']} arquivo(s) total "
                f"({c['video_eligible']} vídeo(s) elegível(is) p/ -90%, "
                f"{c['video_already_compressed']} já comprimido(s), "
                f"{c['pdf']} PDF(s), {c['non_video_total'] - c['pdf']} outro(s) mantidos intactos)."
            )
        except Exception as e:
            with scan_lock:
                scan_state["files"] = []
                scan_state["partial"] = False
                scan_state["complete"] = False
                scan_state["error"] = str(e)
                scan_state["progress"] = f"Erro na listagem: {e}"
            engine._log(f"❌ Erro ao listar pasta: {e}")
        finally:
            with scan_lock:
                scan_state["scanning"] = False

    threading.Thread(target=worker, daemon=True, name="DriveFolderScanner").start()
    return {"ok": True, "folder_id": folder_id}


@app.get("/api/files", dependencies=[Depends(verify_auth)])
def list_scanned_files(
    category: str = "all",
    q: str = "",
    page: int = 1,
    limit: int = 150,
):
    q_l = q.strip().lower()
    cat_l = category.strip().lower()
    with scan_lock:
        items = list(scan_state["files"])

    if cat_l and cat_l != "all":
        if cat_l == "video_eligible":
            items = [f for f in items if f.get("category") == "video" and f.get("eligible_video") and f.get("can_delete", True)]
        elif cat_l == "non_video":
            items = [f for f in items if f.get("category") != "video"]
        else:
            items = [f for f in items if f.get("category") == cat_l]

    if q_l:
        items = [
            f for f in items
            if q_l in f.get("name", "").lower() or q_l in f.get("rel_path", "").lower()
        ]

    total = len(items)
    start = max(0, (page - 1) * limit)
    end = start + limit
    return {
        "total": total,
        "page": page,
        "limit": limit,
        "items": items[start:end],
    }


# ─── Rotas do Motor de Compressão Transacional ───────────────────────────────
@app.post("/api/batch/start", dependencies=[Depends(verify_auth)])
def start_batch(req: StartBatchReq):
    if not drive.is_authenticated():
        raise HTTPException(status_code=401, detail="Conecte sua conta Google Drive primeiro.")

    with scan_lock:
        if scan_state["scanning"]:
            raise HTTPException(status_code=409, detail="Aguarde a conclusão da listagem da pasta.")
        if scan_state["error"]:
            raise HTTPException(status_code=400, detail=f"Listagem inválida ({scan_state['error']}). Liste novamente.")
        if scan_state.get("partial") and not req.confirm_partial:
            raise HTTPException(
                status_code=409,
                detail="A listagem teve subpastas sem acesso ignoradas. Marque a confirmação de listagem parcial para prosseguir.",
            )
        all_files = list(scan_state["files"])
        folder_id = scan_state["folder_id"]
        folder_name = scan_state["folder_name"] or "Pasta do Drive"

    if not all_files:
        raise HTTPException(status_code=400, detail="Nenhum arquivo listado. Liste uma pasta primeiro.")

    non_video_count = sum(1 for f in all_files if f.get("category") != "video")

    def _is_candidate_video(f: Dict[str, Any]) -> bool:
        if f.get("category") != "video" or f.get("is_shortcut") or not f.get("can_download", True):
            return False
        if int(f.get("size", 0) or 0) <= 0:
            return False
        if f.get("already_compressed") and not req.include_already_compressed:
            return False
        return True

    if req.mode == "selected":
        wanted = set(req.file_ids)
        chosen_videos = [f for f in all_files if f["id"] in wanted and _is_candidate_video(f)]
    else:
        chosen_videos = [f for f in all_files if _is_candidate_video(f)]

    if not chosen_videos:
        raise HTTPException(
            status_code=400,
            detail="Nenhum vídeo elegível encontrado para compressão (PDFs e outros arquivos são mantidos intactos).",
        )

    try:
        queued_count = engine.create_and_start_batch(
            video_files=chosen_videos,
            root_folder_id=folder_id,
            root_folder_name=folder_name,
            non_video_kept_count=non_video_count,
            target_reduction_pct=req.target_reduction_pct,
            min_acceptable_reduction_pct=req.min_acceptable_reduction_pct,
        )
        return {"ok": True, "queued_videos": queued_count, "non_video_kept": non_video_count}
    except PermissionError as e:
        raise HTTPException(status_code=403, detail=str(e))
    except RuntimeError as e:
        raise HTTPException(status_code=409, detail=str(e))


@app.post("/api/batch/pause", dependencies=[Depends(verify_auth)])
def pause_batch():
    engine.pause()
    return {"ok": True}


@app.post("/api/batch/resume", dependencies=[Depends(verify_auth)])
def resume_batch():
    engine.resume()
    return {"ok": True}


@app.post("/api/batch/cancel", dependencies=[Depends(verify_auth)])
def cancel_batch():
    engine.cancel_all()
    return {"ok": True}


@app.post("/api/batch/retry", dependencies=[Depends(verify_auth)])
def retry_batch():
    try:
        requeued = engine.retry_failed()
        return {"ok": True, "requeued": requeued}
    except RuntimeError as e:
        raise HTTPException(status_code=409, detail=str(e))


@app.post("/api/batch/reset", dependencies=[Depends(verify_auth)])
def reset_batch():
    try:
        engine.reset_batch()
        return {"ok": True}
    except RuntimeError as e:
        raise HTTPException(status_code=409, detail=str(e))


# ─── Rotas de Monitoramento & Limitadores da VPS ─────────────────────────────
@app.get("/api/limits", dependencies=[Depends(verify_auth)])
def get_limits():
    return engine.resource_guard.get_snapshot()


@app.post("/api/limits", dependencies=[Depends(verify_auth)])
def update_limits(req: LimitsReq):
    payload = {k: v for k, v in req.model_dump().items() if v is not None}
    updated = engine.resource_guard.update_limits(payload, persist=True)
    engine._log(
        f"🎛 Limites VPS atualizados: Estações={updated['max_concurrent_stations']}, "
        f"CPU≤{updated['max_cpu_percent']:g}%, RAM≤{updated['max_ram_percent']:g}%, "
        f"Disco≤{updated['max_disk_usage_percent']:g}%"
    )
    return {"ok": True, "limits": updated}


@app.post("/api/limits/preset", dependencies=[Depends(verify_auth)])
def apply_preset(req: PresetReq):
    try:
        updated = engine.resource_guard.apply_preset(req.preset)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    engine._log(f"🎛 Preset '{req.preset}' aplicado ao controle de recursos da VPS.")
    return {"ok": True, "limits": updated}


@app.post("/api/monitor/reset", dependencies=[Depends(verify_auth)])
def reset_monitor():
    engine.resource_guard.reset_session_stats()
    return {"ok": True}


if __name__ == "__main__":
    uvicorn.run("server:app", host=config.HOST, port=config.PORT, log_level="info")
