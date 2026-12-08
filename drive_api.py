"""
drive_api.py - Cliente Google Drive API v3 para listagem completa da árvore,
download verificado por MD5, upload resumível na mesma pasta/subpasta,
auditoria remota pós-upload e exclusão definitiva (files().delete) ao final do lote.
"""

import hashlib
import io
import json
import os
import re
import threading
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from typing import Any, Callable, Dict, List, Optional, Tuple
from urllib.parse import parse_qs, urlparse

import requests
from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials
from google_auth_oauthlib.flow import Flow
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError
from googleapiclient.http import MediaFileUpload, MediaIoBaseDownload
from requests.adapters import HTTPAdapter

import config
from rate_limiter import SharedRateLimiter, is_rate_limit_error


class DriveAPI:
    """Comunicação thread-safe com Google Drive API v3 para compressão e substituição segura."""

    def __init__(self):
        self.service = None
        self.credentials: Optional[Credentials] = None
        self.user_email: Optional[str] = None
        self.last_auth_error: str = ""
        self._thread_local = threading.local()
        self._cred_lock = threading.Lock()
        self._pending_oauth_flow: Optional[Flow] = None
        self.rate_limiter = SharedRateLimiter(max_retries=5, base_delay=1.0, max_delay=60.0)
        self.last_scan_skipped_subfolders: List[str] = []

    @staticmethod
    def _http_error_retry_after(exc: Exception) -> Optional[str]:
        if not isinstance(exc, HttpError):
            return None
        resp = getattr(exc, "resp", None)
        status = int(getattr(resp, "status", 0) or 0)
        if not is_rate_limit_error(status, getattr(exc, "content", None)):
            return None
        if isinstance(resp, dict):
            return resp.get("retry-after") or resp.get("Retry-After") or ""
        if hasattr(resp, "get"):
            return resp.get("retry-after") or resp.get("Retry-After") or ""
        return ""

    # ─── Autenticação OAuth2 (exige escopo completo 'drive') ─────────────────

    @staticmethod
    def _token_has_full_drive_scope(token_path: str) -> bool:
        try:
            with open(token_path, "r", encoding="utf-8") as f:
                raw = json.load(f)
            scopes = raw.get("scopes") or raw.get("scope")
            if isinstance(scopes, str):
                scopes = scopes.split()
            if isinstance(scopes, list) and scopes:
                return "https://www.googleapis.com/auth/drive" in scopes
            # Se o JSON não explicitar escopos, deixamos a API validar
            return True
        except Exception:
            return False

    def load_saved_token(self) -> bool:
        """Autentica silenciosamente usando token.json e garante escopo completo do Drive."""
        self.last_auth_error = ""
        if not os.path.exists(config.TOKEN_FILE):
            return False

        if not self._token_has_full_drive_scope(config.TOKEN_FILE):
            self.last_auth_error = (
                "O token.json enviado não possui o escopo completo 'https://www.googleapis.com/auth/drive' "
                "(necessário para excluir os originais no final). Gere um novo login pelo botão 'Gerar Link Google'."
            )
            self.service = None
            self.credentials = None
            self.user_email = None
            return False

        try:
            creds = Credentials.from_authorized_user_file(config.TOKEN_FILE, config.SCOPES)
            if not creds.valid:
                if creds.expired and creds.refresh_token:
                    creds.refresh(Request())
                    with open(config.TOKEN_FILE, "w", encoding="utf-8") as f:
                        f.write(creds.to_json())
                else:
                    self.last_auth_error = "Token expirado e sem refresh_token válido."
                    return False

            self.credentials = creds
            self._thread_local = threading.local()
            self.service = build("drive", "v3", credentials=creds)
            about = self.service.about().get(fields="user").execute()
            self.user_email = about.get("user", {}).get("emailAddress", "Conectado")
            return True
        except Exception as e:
            self.last_auth_error = str(e)
            self.service = None
            self.credentials = None
            self.user_email = None
            return False

    def create_headless_oauth_url(self) -> str:
        if not os.path.exists(config.CREDENTIALS_FILE):
            raise FileNotFoundError("credentials.json não encontrado. Envie o arquivo primeiro pela interface Web.")

        flow = Flow.from_client_secrets_file(
            config.CREDENTIALS_FILE,
            scopes=config.SCOPES,
            redirect_uri="http://localhost",
        )
        # include_granted_scopes omitido propositalmente para garantir token limpo com escopo 'drive'
        auth_url, _ = flow.authorization_url(
            access_type="offline",
            prompt="consent",
        )
        self._pending_oauth_flow = flow
        return auth_url

    def finish_headless_oauth(self, code_or_url: str) -> str:
        if not self._pending_oauth_flow:
            raise Exception("Nenhum login OAuth em andamento. Clique primeiro em 'Gerar Link Google'.")

        raw = code_or_url.strip()
        if raw.startswith("http"):
            parsed = urlparse(raw)
            qs = parse_qs(parsed.query)
            code = (qs.get("code") or [""])[0]
            if not code:
                raise Exception("Parâmetro '?code=' não encontrado na URL colada.")
        else:
            code = raw

        self._pending_oauth_flow.fetch_token(code=code)
        creds = self._pending_oauth_flow.credentials
        with open(config.TOKEN_FILE, "w", encoding="utf-8") as f:
            f.write(creds.to_json())

        self.credentials = creds
        self._thread_local = threading.local()
        self.service = build("drive", "v3", credentials=creds)
        about = self.service.about().get(fields="user").execute()
        self.user_email = about.get("user", {}).get("emailAddress", "Conectado")
        self._pending_oauth_flow = None
        self.last_auth_error = ""
        return self.user_email

    def is_authenticated(self) -> bool:
        return self.service is not None and self.credentials is not None

    def logout(self):
        if os.path.exists(config.TOKEN_FILE):
            try:
                os.remove(config.TOKEN_FILE)
            except OSError:
                pass
        self.service = None
        self.credentials = None
        self.user_email = None
        self._thread_local = threading.local()

    # ─── Helpers Thread-Safe ─────────────────────────────────────────────────

    def _get_thread_service(self):
        if not getattr(self._thread_local, "service", None):
            self._thread_local.service = build("drive", "v3", credentials=self.credentials)
        return self._thread_local.service

    def _get_thread_http_session(self) -> requests.Session:
        sess = getattr(self._thread_local, "http_session", None)
        if sess is None:
            sess = requests.Session()
            adapter = HTTPAdapter(pool_connections=20, pool_maxsize=20)
            sess.mount("https://", adapter)
            sess.mount("http://", adapter)
            self._thread_local.http_session = sess
        return sess

    def _get_valid_token(self) -> str:
        with self._cred_lock:
            if self.credentials.expired and self.credentials.refresh_token:
                self.credentials.refresh(Request())
                with open(config.TOKEN_FILE, "w", encoding="utf-8") as f:
                    f.write(self.credentials.to_json())
            return self.credentials.token

    # ─── Extração de ID e Metadados de Pasta ─────────────────────────────────

    @staticmethod
    def extract_folder_id(url_or_id: str) -> Optional[str]:
        text = (url_or_id or "").strip()
        if not text:
            return None
        match = re.search(r"/folders/([a-zA-Z0-9_-]+)", text)
        if match:
            return match.group(1)
        match = re.search(r"[?&]id=([a-zA-Z0-9_-]+)", text)
        if match:
            return match.group(1)
        if re.match(r"^[a-zA-Z0-9_-]{10,}$", text):
            return text
        return None

    def get_folder_info(self, folder_id: str) -> Dict[str, Any]:
        if not self.is_authenticated():
            raise Exception("Não autenticado no Google Drive.")
        try:
            folder = self.rate_limiter.execute_with_retry(
                lambda: self._get_thread_service().files().get(
                    fileId=folder_id,
                    fields="id, name, mimeType, driveId, capabilities(canAddChildren,canDeleteChildren)",
                    supportsAllDrives=True,
                ).execute(),
                is_retryable_exc=self._http_error_retry_after,
            )
            if folder.get("mimeType") != "application/vnd.google-apps.folder":
                raise Exception("O ID informado não corresponde a uma pasta do Google Drive.")
            return folder
        except HttpError as e:
            if e.resp.status == 404:
                raise Exception("Pasta não encontrada. Verifique o link e as permissões da conta.")
            if e.resp.status == 403:
                raise Exception("Sem permissão para acessar esta pasta no Google Drive.")
            raise Exception(f"Erro ao acessar pasta: {e}")

    # ─── Listagem Completa (Vídeos, PDFs, Imagens, Documentos, Outros) ───────

    def list_all_files_in_folder(
        self,
        folder_id: str,
        recursive: bool = True,
        on_progress: Optional[Callable[[str], None]] = None,
    ) -> List[Dict[str, Any]]:
        """
        Lista TODOS os arquivos da pasta e subpastas em paralelo (16 threads),
        classificando cada item por categoria (video, pdf, image, document, other)
        e identificando permissões de download/exclusão e status de compressão prévia.
        """
        if not self.is_authenticated():
            raise Exception("Não autenticado.")

        results: List[Dict[str, Any]] = []
        results_lock = threading.Lock()
        scan_failures: List[tuple] = []
        skipped_subfolders: List[str] = []
        failures_lock = threading.Lock()
        visited = {folder_id}
        visited_lock = threading.Lock()
        self.last_scan_skipped_subfolders = []

        fields_str = (
            "nextPageToken,files("
            "id,name,mimeType,size,md5Checksum,"
            "capabilities(canDownload,canCopy,canDelete,canTrash),"
            "webViewLink,modifiedTime,driveId,shared,appProperties,"
            "shortcutDetails(targetId,targetMimeType)"
            ")"
        )

        def scan_folder(fid: str, rel_path: str):
            subfolders = []
            local_files = []
            try:
                sess = self._get_thread_http_session()
                query = f"'{fid}' in parents and trashed = false"
                page_token = None
                rate_attempt = 0

                while True:
                    self.rate_limiter.wait_if_needed()
                    token = self._get_valid_token()
                    params = {
                        "q": query,
                        "spaces": "drive",
                        "fields": fields_str,
                        "pageSize": 1000,
                        "supportsAllDrives": "true",
                        "includeItemsFromAllDrives": "true",
                    }
                    if page_token:
                        params["pageToken"] = page_token

                    resp = sess.get(
                        "https://www.googleapis.com/drive/v3/files",
                        headers={"Authorization": f"Bearer {token}"},
                        params=params,
                        timeout=25,
                    )

                    if resp.status_code == 401:
                        with self._cred_lock:
                            self.credentials.refresh(Request())
                        continue
                    if resp.status_code in (429, 403):
                        if is_rate_limit_error(resp.status_code, resp.content):
                            if rate_attempt < self.rate_limiter.max_retries:
                                delay = self.rate_limiter.compute_delay(
                                    rate_attempt,
                                    resp.headers.get("Retry-After") or resp.headers.get("retry-after"),
                                )
                                self.rate_limiter.record_rate_limit(delay)
                                rate_attempt += 1
                                if on_progress:
                                    on_progress(
                                        f"⏳ Limite da API ({resp.status_code}) em '{rel_path or fid}'. "
                                        f"Aguardando {delay:.1f}s..."
                                    )
                                continue
                            with failures_lock:
                                scan_failures.append((rel_path or fid, f"HTTP {resp.status_code} após retentativas"))
                            return []
                        if fid == folder_id:
                            with failures_lock:
                                scan_failures.append((rel_path or fid, "Sem acesso à pasta raiz (HTTP 403)"))
                            return []
                        with failures_lock:
                            skipped_subfolders.append(rel_path or fid)
                        if on_progress:
                            on_progress(f"⚠ Sem acesso à subpasta '{rel_path or fid}' (pulando)...")
                        return []
                    if resp.status_code == 404:
                        if fid == folder_id:
                            with failures_lock:
                                scan_failures.append((rel_path or fid, "Pasta raiz não encontrada (HTTP 404)"))
                            return []
                        with failures_lock:
                            skipped_subfolders.append(rel_path or fid)
                        return []
                    if resp.status_code >= 400:
                        with failures_lock:
                            scan_failures.append((rel_path or fid, f"HTTP {resp.status_code}"))
                        return []

                    rate_attempt = 0
                    data = resp.json()
                    for f in data.get("files", []):
                        mime = f.get("mimeType", "")
                        if mime == "application/vnd.google-apps.folder":
                            sub_name = f["name"]
                            next_rel = f"{rel_path}/{sub_name}" if rel_path else sub_name
                            subfolders.append((f["id"], next_rel))
                        elif mime == "application/vnd.google-apps.shortcut":
                            sc = f.get("shortcutDetails") or {}
                            t_id = sc.get("targetId")
                            t_mime = sc.get("targetMimeType", "")
                            if not t_id:
                                continue
                            if t_mime == "application/vnd.google-apps.folder":
                                sub_name = f["name"]
                                next_rel = f"{rel_path}/{sub_name}" if rel_path else sub_name
                                subfolders.append((t_id, next_rel))
                            else:
                                local_files.append(
                                    self._build_file_info(f, fid, rel_path=rel_path, is_shortcut=True, target_mime=t_mime)
                                )
                        else:
                            local_files.append(self._build_file_info(f, fid, rel_path=rel_path))

                    page_token = data.get("nextPageToken")
                    if not page_token:
                        break

                with results_lock:
                    results.extend(local_files)
                    total_now = len(results)
                if on_progress:
                    on_progress(f"Listando... {total_now} arquivo(s) encontrado(s) ({rel_path or 'raiz'})")
                return subfolders
            except Exception as e:
                with failures_lock:
                    scan_failures.append((rel_path or fid, str(e)))
                return []

        with ThreadPoolExecutor(max_workers=16) as executor:
            active = {executor.submit(scan_folder, folder_id, "")}
            while active:
                done, active = wait(active, return_when=FIRST_COMPLETED)
                for fut in done:
                    try:
                        subs = fut.result()
                    except Exception as e:
                        with failures_lock:
                            scan_failures.append(("worker", str(e)))
                        subs = []
                    if recursive and subs:
                        for sub_id, sub_rel in subs:
                            with visited_lock:
                                if sub_id in visited:
                                    continue
                                visited.add(sub_id)
                            active.add(executor.submit(scan_folder, sub_id, sub_rel))

        self.last_scan_skipped_subfolders = skipped_subfolders
        if scan_failures:
            first_folder, first_err = scan_failures[0]
            raise RuntimeError(
                f"Varredura incompleta: falha em {len(scan_failures)} pasta(s) ({first_folder}: {first_err})."
            )

        results.sort(key=lambda x: (x.get("rel_path", "").lower(), x.get("name", "").lower()))
        return results

    @staticmethod
    def _build_file_info(
        f: dict,
        folder_id: str,
        rel_path: str = "",
        is_shortcut: bool = False,
        target_mime: str = "",
    ) -> dict:
        caps = f.get("capabilities") or {}
        can_download = bool(caps.get("canDownload", True))
        can_copy = bool(caps.get("canCopy", True))
        can_delete = bool(caps.get("canDelete", True))
        can_trash = bool(caps.get("canTrash", True))
        effective_mime = target_mime if is_shortcut and target_mime else f.get("mimeType", "application/octet-stream")
        category = config.classify_file(f.get("name", ""), effective_mime)
        app_props = f.get("appProperties") or {}
        already_compressed = app_props.get(config.APP_PROPERTY_KEY) == config.APP_PROPERTY_VALUE

        # Elegível para compressão: deve ser vídeo real (não atalho), baixável, com tamanho > 0 e permissão de exclusão
        size_bytes = int(f.get("size", 0) or 0)
        eligible_video = (
            category == "video"
            and not is_shortcut
            and can_download
            and size_bytes > 0
            and not already_compressed
        )

        return {
            "id": f["id"],
            "name": f["name"],
            "mime_type": effective_mime,
            "category": category,  # 'video', 'pdf', 'image', 'document', 'other'
            "size": size_bytes,
            "md5_checksum": f.get("md5Checksum", ""),
            "can_download": can_download,
            "can_copy": can_copy,
            "can_delete": can_delete,
            "can_trash": can_trash,
            "view_only": (not can_download) or (not can_copy),
            "is_shortcut": is_shortcut,
            "already_compressed": already_compressed,
            "eligible_video": eligible_video,
            "web_view_link": f.get("webViewLink", ""),
            "folder_id": folder_id,
            "rel_path": rel_path,
            "modified_time": f.get("modifiedTime", ""),
        }

    # ─── Download Resumível com Verificação de Tamanho e MD5 ─────────────────

    @staticmethod
    def sanitize_filename(name: str) -> str:
        for ch in r'\/:*?"<>|':
            name = name.replace(ch, "_")
        return name.strip() or "arquivo"

    def download_file_verified(
        self,
        file_id: str,
        local_path: str,
        expected_size: int = 0,
        expected_md5: str = "",
        resource_guard: Any = None,
        on_progress: Optional[Callable[[int, int], None]] = None,
        cancel_check: Optional[Callable[[], bool]] = None,
    ) -> str:
        """
        Baixa um arquivo do Google Drive em chunks para `local_path.part`,
        confere tamanho em bytes e MD5 contra os metadados oficiais do Drive
        e só então promove para `local_path`.
        """
        if not self.is_authenticated():
            raise Exception("Não autenticado.")

        os.makedirs(os.path.dirname(local_path), exist_ok=True)
        part_path = local_path + ".part"
        if os.path.exists(part_path):
            try:
                os.remove(part_path)
            except OSError:
                pass

        service = self._get_thread_service()
        request = service.files().get_media(fileId=file_id, supportsAllDrives=True)

        md5_hasher = hashlib.md5()
        bytes_written = 0

        try:
            with io.FileIO(part_path, "wb") as fh:
                downloader = MediaIoBaseDownload(fh, request, chunksize=config.CHUNK_SIZE)
                done = False
                prev_pos = 0
                while not done:
                    if cancel_check and cancel_check():
                        raise InterruptedError("Download cancelado.")
                    status, done = self.rate_limiter.execute_with_retry(
                        downloader.next_chunk,
                        is_retryable_exc=self._http_error_retry_after,
                        cancel_check=cancel_check,
                    )
                    cur_pos = os.path.getsize(part_path)
                    delta = max(0, cur_pos - prev_pos)
                    prev_pos = cur_pos
                    if delta > 0 and resource_guard is not None:
                        resource_guard.consume_download(delta, cancel_check=cancel_check)
                    if status and on_progress:
                        total = int(status.total_size or expected_size or 0)
                        on_progress(int(status.resumable_progress), total)

            bytes_written = os.path.getsize(part_path)
            if bytes_written <= 0:
                raise RuntimeError("Download retornou arquivo vazio (0 bytes).")
            if expected_size > 0 and bytes_written != expected_size:
                raise RuntimeError(
                    f"Download truncado: recebido {bytes_written} B, esperado {expected_size} B."
                )

            if expected_md5:
                with open(part_path, "rb") as rf:
                    while True:
                        chunk = rf.read(1024 * 1024)
                        if not chunk:
                            break
                        md5_hasher.update(chunk)
                got_md5 = md5_hasher.hexdigest().lower()
                if got_md5 != expected_md5.strip().lower():
                    raise RuntimeError(
                        f"MD5 do download diverge do Google Drive (local={got_md5}, drive={expected_md5})."
                    )

            os.replace(part_path, local_path)
            return local_path
        except Exception:
            if os.path.exists(part_path):
                try:
                    os.remove(part_path)
                except OSError:
                    pass
            raise

    # ─── Upload Resumível na Mesma Pasta/Subpasta + Verificação MD5 Remota ───

    def upload_file_to_same_folder(
        self,
        local_file_path: str,
        target_folder_id: str,
        upload_name: str,
        app_properties: Optional[Dict[str, str]] = None,
        resource_guard: Any = None,
        on_progress: Optional[Callable[[int, int], None]] = None,
        cancel_check: Optional[Callable[[], bool]] = None,
    ) -> Dict[str, Any]:
        """
        Faz upload resumível do vídeo comprimido para a MESMA pasta/subpasta (`target_folder_id`)
        no Google Drive, retornando metadados completos (id, name, size, md5Checksum, parents).
        """
        if not self.is_authenticated():
            raise Exception("Não autenticado.")
        if not os.path.exists(local_file_path):
            raise FileNotFoundError(f"Arquivo comprimido não encontrado: {local_file_path}")

        total_size = os.path.getsize(local_file_path)
        body: Dict[str, Any] = {
            "name": upload_name,
            "parents": [target_folder_id],
        }
        if app_properties:
            body["appProperties"] = app_properties

        media = MediaFileUpload(
            local_file_path,
            mimetype="video/mp4",
            resumable=True,
            chunksize=config.CHUNK_SIZE,
        )
        service = self._get_thread_service()
        request = service.files().create(
            body=body,
            media_body=media,
            fields="id, name, size, md5Checksum, parents, trashed",
            supportsAllDrives=True,
        )

        response = None
        prev_uploaded = 0
        while response is None:
            if cancel_check and cancel_check():
                raise InterruptedError("Upload cancelado.")
            status, response = self.rate_limiter.execute_with_retry(
                request.next_chunk,
                is_retryable_exc=self._http_error_retry_after,
                cancel_check=cancel_check,
            )
            if status:
                cur_up = int(status.resumable_progress)
                delta = max(0, cur_up - prev_uploaded)
                prev_uploaded = cur_up
                if delta > 0 and resource_guard is not None:
                    resource_guard.consume_upload(delta, cancel_check=cancel_check)
                if on_progress:
                    on_progress(cur_up, total_size)

        if total_size > prev_uploaded and resource_guard is not None:
            resource_guard.consume_upload(total_size - prev_uploaded, cancel_check=cancel_check)
        if on_progress:
            on_progress(total_size, total_size)

        return response

    def verify_remote_uploaded_file(
        self,
        file_id: str,
        expected_size: int,
        expected_md5: str,
        expected_parent_id: Optional[str] = None,
    ) -> Tuple[bool, str]:
        """
        Consulta diretamente a Google Drive API para confirmar que o arquivo reupado
        existe, não está na lixeira, tem exatamente o mesmo tamanho em bytes e o mesmo MD5.
        """
        if not self.is_authenticated():
            return False, "Sessão Google Drive não autenticada."
        if not file_id:
            return False, "ID do novo arquivo ausente."

        try:
            service = self._get_thread_service()
            meta = self.rate_limiter.execute_with_retry(
                lambda: service.files().get(
                    fileId=file_id,
                    fields="id, name, size, md5Checksum, trashed, parents",
                    supportsAllDrives=True,
                ).execute(),
                is_retryable_exc=self._http_error_retry_after,
            )
        except Exception as e:
            return False, f"Falha ao consultar arquivo reupado ({file_id}) no Drive: {e}"

        if meta.get("trashed"):
            return False, f"Arquivo reupado ({file_id}) encontra-se na lixeira do Drive."

        remote_size = int(meta.get("size") or 0)
        if remote_size <= 0 or remote_size != int(expected_size):
            return False, f"Tamanho no Drive ({remote_size} B) difere do comprimido local ({expected_size} B)."

        remote_md5 = (meta.get("md5Checksum") or "").strip().lower()
        if not remote_md5 or remote_md5 != expected_md5.strip().lower():
            return False, f"MD5 no Drive ({remote_md5}) difere do arquivo comprimido ({expected_md5})."

        parents = meta.get("parents") or []
        if expected_parent_id and parents and expected_parent_id not in parents:
            return False, f"Arquivo reupado não está na pasta esperada ({expected_parent_id})."

        return True, "OK"

    # ─── Exclusão Definitiva (somente na Fase Final após 100% do lote) ───────

    def delete_file_permanently(self, file_id: str) -> None:
        """
        Exclui definitivamente o arquivo original do Google Drive (`files().delete`).
        Trata HTTP 404 como já excluído (idempotente em retomadas).
        """
        if not self.is_authenticated():
            raise Exception("Não autenticado.")
        service = self._get_thread_service()
        try:
            self.rate_limiter.execute_with_retry(
                lambda: service.files().delete(
                    fileId=file_id,
                    supportsAllDrives=True,
                ).execute(),
                is_retryable_exc=self._http_error_retry_after,
            )
        except HttpError as e:
            if int(getattr(e.resp, "status", 0) or 0) == 404:
                return
            raise
