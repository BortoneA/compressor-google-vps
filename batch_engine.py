"""
batch_engine.py - Motor transacional 24/7 em duas fases (Two-Phase Commit):
  FASE 1 (Processamento):
    Para cada vídeo da fila:
      1. Reserva espaço em disco na VPS (ResourceGuard)
      2. Baixa o original para TEMP_DIR e valida tamanho + MD5 do Drive
      3. Comprime para ~90% menor (H.265) e audita integridade (ffprobe + decode EOF)
      4. Reupa o MP4 comprimido na MESMA pasta/subpasta no Google Drive
      5. Audita o arquivo remoto no Drive (existência, tamanho exato e MD5)
      6. Apaga imediatamente os temporários locais da VPS (mantém disco limpo)
      * NENHUM arquivo original no Drive é apagado durante a Fase 1.

  FASE 2 (Commit / Exclusão Definitiva):
    Executada SOMENTE quando 100% das tarefas do lote terminam a Fase 1 sem erros
    (0 pendentes, 0 rodando, 0 falhas, não cancelado):
      1. Revalida no Drive que o novo arquivo comprimido segue intacto (MD5 + tamanho)
      2. Exclui definitivamente (files().delete) cada arquivo original substituído
      3. Persiste confirmação no manifesto (data/batch_manifest.json).
"""

import json
import os
import shutil
import threading
import time
import uuid
from dataclasses import asdict, dataclass
from typing import Any, Dict, List, Optional

import config
from drive_api import DriveAPI
from resource_guard import DiskLimitReached, ResourceGuard
from video_compressor import compress_video_to_target, compute_file_md5, probe_video


@dataclass
class CompressionTask:
    task_id: str
    original_file_id: str
    file_name: str
    parent_folder_id: str
    rel_path: str
    orig_size: int
    orig_md5: str
    can_delete: bool = True
    target_reduction_pct: float = 90.0
    min_acceptable_reduction_pct: float = 80.0

    # Estado de execução
    status: str = "queued"
    # Status possíveis:
    #   queued -> downloading -> compressing -> uploading -> verifying
    #   -> verified_uploaded (aguardando fim do lote para apagar original)
    #   -> deleting_original -> completed
    #   -> error | cancelled
    stage_label: str = "Na fila"
    progress: float = 0.0
    error: str = ""

    # Resultados auditados
    upload_name: str = ""
    new_file_id: str = ""
    new_size: int = 0
    reduction_pct: float = 0.0
    compressed_md5: str = ""
    orig_duration: float = 0.0
    out_duration: float = 0.0
    verified_complete: bool = False
    original_deleted: bool = False


class BatchCompressionEngine:
    """Orquestrador persistente 24/7 com garantia atômica de exclusão apenas ao final."""

    def __init__(
        self,
        drive: DriveAPI,
        manifest_file: str = config.BATCH_MANIFEST_FILE,
        temp_dir: str = config.TEMP_DIR,
    ):
        self.drive = drive
        self.manifest_file = manifest_file
        self.temp_dir = temp_dir
        state_dir = os.path.dirname(os.path.abspath(manifest_file))
        self.resource_guard = ResourceGuard(
            limits_file=os.path.join(state_dir, "limits_config.json"),
            stats_file=os.path.join(state_dir, "traffic_stats.json"),
        )
        self.resource_guard.set_auto_pause_callback(self._on_guard_auto_pause)

        self._lock = threading.RLock()
        self._cancel_event = threading.Event()
        self._pause_event = threading.Event()  # set = pausado

        self.batch_id: str = ""
        self.root_folder_id: str = ""
        self.root_folder_name: str = ""
        self.non_video_kept_count: int = 0
        self.batch_phase: str = "idle"
        # Fases do lote:
        # idle | processing | paused | awaiting_retry | deleting_originals | completed | cancelled
        self.tasks: List[CompressionTask] = []
        self.logs: List[str] = []

        self._coordinator_thread: Optional[threading.Thread] = None
        self._janitor_started = False

        self._load_manifest()

    # ─── Logs & Persistência ─────────────────────────────────────────────────

    def _log(self, message: str):
        stamp = time.strftime("%H:%M:%S")
        entry = f"[{stamp}] {message}"
        with self._lock:
            self.logs.append(entry)
            if len(self.logs) > 400:
                self.logs = self.logs[-400:]

    def _on_guard_auto_pause(self, reason: str):
        self._pause_event.set()
        with self._lock:
            if self.batch_phase == "processing":
                self.batch_phase = "paused"
        self._log(f"⏸ Pausa automática de proteção da VPS: {reason}")

    def _save_manifest(self):
        with self._lock:
            payload = {
                "batch_id": self.batch_id,
                "root_folder_id": self.root_folder_id,
                "root_folder_name": self.root_folder_name,
                "non_video_kept_count": self.non_video_kept_count,
                "batch_phase": self.batch_phase,
                "updated_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
                "tasks": [asdict(t) for t in self.tasks],
            }
            try:
                os.makedirs(os.path.dirname(self.manifest_file), exist_ok=True)
                tmp = self.manifest_file + ".tmp"
                with open(tmp, "w", encoding="utf-8") as f:
                    json.dump(payload, f, ensure_ascii=False, indent=2)
                os.replace(tmp, self.manifest_file)
            except Exception as e:
                self.logs.append(f"[{time.strftime('%H:%M:%S')}] ⚠ Erro ao salvar manifesto: {e}")

    def _load_manifest(self):
        if not os.path.exists(self.manifest_file):
            return
        try:
            with open(self.manifest_file, "r", encoding="utf-8") as f:
                data = json.load(f)
            self.batch_id = data.get("batch_id", "")
            self.root_folder_id = data.get("root_folder_id", "")
            self.root_folder_name = data.get("root_folder_name", "")
            self.non_video_kept_count = int(data.get("non_video_kept_count", 0) or 0)
            saved_phase = data.get("batch_phase", "idle")
            loaded_tasks: List[CompressionTask] = []
            for raw in data.get("tasks", []):
                t = CompressionTask(**raw)
                # Tarefas interrompidas no meio de um restart voltam para a fila com segurança
                if t.status in ("downloading", "compressing", "uploading", "verifying"):
                    t.status = "queued"
                    t.stage_label = "Na fila (retomada após reinício)"
                    t.progress = 0.0
                elif t.status == "deleting_original" and not t.original_deleted:
                    t.status = "verified_uploaded"
                    t.stage_label = "Upload confirmado (aguardando exclusão final)"
                    t.progress = 100.0
                loaded_tasks.append(t)
            self.tasks = loaded_tasks
            if saved_phase in ("processing", "deleting_originals"):
                self.batch_phase = "paused"
                self._pause_event.set()
            else:
                self.batch_phase = saved_phase
        except Exception:
            pass

    def start_temp_janitor(self):
        if self._janitor_started:
            return
        self._janitor_started = True

        def _loop():
            while True:
                time.sleep(max(60, config.TEMP_SWEEP_INTERVAL_S))
                try:
                    with self._lock:
                        busy = self.batch_phase in ("processing", "deleting_originals")
                    if busy:
                        continue
                    now = time.time()
                    if not os.path.exists(self.temp_dir):
                        continue
                    for entry in os.scandir(self.temp_dir):
                        try:
                            age = now - entry.stat().st_mtime
                            if age >= config.TEMP_MAX_AGE_S:
                                if entry.is_dir(follow_symlinks=False):
                                    shutil.rmtree(entry.path, ignore_errors=True)
                                else:
                                    os.remove(entry.path)
                        except Exception:
                            pass
                except Exception:
                    pass

        threading.Thread(target=_loop, daemon=True, name="TempJanitor").start()

    # ─── Criação e Controle de Lote ──────────────────────────────────────────

    def create_and_start_batch(
        self,
        video_files: List[Dict[str, Any]],
        root_folder_id: str,
        root_folder_name: str,
        non_video_kept_count: int = 0,
        target_reduction_pct: float = 90.0,
        min_acceptable_reduction_pct: float = 80.0,
    ) -> int:
        with self._lock:
            if self.batch_phase in ("processing", "deleting_originals"):
                raise RuntimeError("Já existe um lote em execução. Aguarde ou cancele antes de iniciar outro.")

            # Segurança: não iniciar novo lote se houver uploads pendentes de exclusão sem limpar explicitamente
            unfinalized = [t for t in self.tasks if t.verified_complete and not t.original_deleted]
            if unfinalized and self.batch_phase == "awaiting_retry":
                raise RuntimeError(
                    "O lote anterior possui vídeos já reupados aguardando correção das falhas ou limpeza explícita."
                )

            non_deletable = [f["name"] for f in video_files if not f.get("can_delete", True)]
            if non_deletable:
                sample = ", ".join(non_deletable[:5])
                raise PermissionError(
                    f"Sua conta não tem permissão para excluir definitivamente {len(non_deletable)} vídeo(s) "
                    f"nesta pasta ({sample}). Operação bloqueada antes de iniciar."
                )

            self._cancel_event.clear()
            self._pause_event.clear()
            self.batch_id = uuid.uuid4().hex[:12]
            self.root_folder_id = root_folder_id
            self.root_folder_name = root_folder_name
            self.non_video_kept_count = non_video_kept_count

            target_pct = max(50.0, min(96.0, float(target_reduction_pct)))
            min_pct = max(30.0, min(target_pct, float(min_acceptable_reduction_pct)))

            new_tasks: List[CompressionTask] = []
            for idx, f in enumerate(video_files, start=1):
                base_name, _ = os.path.splitext(f["name"])
                upload_name = f"{base_name}.mp4"
                new_tasks.append(
                    CompressionTask(
                        task_id=f"{self.batch_id}-{idx:04d}",
                        original_file_id=f["id"],
                        file_name=f["name"],
                        parent_folder_id=f["folder_id"],
                        rel_path=f.get("rel_path", ""),
                        orig_size=int(f.get("size", 0) or 0),
                        orig_md5=f.get("md5_checksum", ""),
                        can_delete=bool(f.get("can_delete", True)),
                        target_reduction_pct=target_pct,
                        min_acceptable_reduction_pct=min_pct,
                        upload_name=upload_name,
                    )
                )

            self.tasks = new_tasks
            self.batch_phase = "processing"
            self._save_manifest()

        self._log(
            f"🚀 Lote #{self.batch_id} iniciado para '{root_folder_name}': "
            f"{len(new_tasks)} vídeo(s) para comprimir (-{target_pct:g}%), "
            f"{non_video_kept_count} arquivo(s) não-vídeo mantidos intactos. "
            "Originais só serão excluídos ao final de 100% do lote."
        )
        self._launch_coordinator()
        return len(new_tasks)

    def pause(self):
        self._pause_event.set()
        with self._lock:
            if self.batch_phase == "processing":
                self.batch_phase = "paused"
                self._save_manifest()
        self._log("⏸ Lote pausado pelo usuário.")

    def resume(self):
        with self._lock:
            if not self.tasks:
                return
            self._pause_event.clear()
            self._cancel_event.clear()
            self.resource_guard.auto_paused_reason = ""
            if self.batch_phase in ("paused", "idle"):
                self.batch_phase = "processing"
                self._save_manifest()
        self._log("▶ Lote retomado.")
        self._launch_coordinator()

    def cancel_all(self):
        self._cancel_event.set()
        self._pause_event.clear()
        with self._lock:
            for t in self.tasks:
                if t.status in ("queued", "downloading", "compressing", "uploading", "verifying"):
                    t.status = "cancelled"
                    t.stage_label = "Cancelado (original preservado)"
            if self.batch_phase != "completed":
                self.batch_phase = "cancelled"
            self._save_manifest()
        self._log("🛑 Lote cancelado. Nenhum arquivo original foi excluído do Google Drive.")

    def retry_failed(self) -> int:
        requeued = 0
        with self._lock:
            if self.batch_phase in ("processing", "deleting_originals"):
                raise RuntimeError("Aguarde os workers atuais pararem antes de reprocessar falhas.")
            for t in self.tasks:
                if t.status in ("error", "cancelled") and not t.verified_complete:
                    t.status = "queued"
                    t.stage_label = "Na fila (retentativa)"
                    t.progress = 0.0
                    t.error = ""
                    requeued += 1
            if requeued == 0 and not any(t.verified_complete and not t.original_deleted for t in self.tasks):
                return 0
            self._cancel_event.clear()
            self._pause_event.clear()
            self.batch_phase = "processing"
            self._save_manifest()

        self._log(f"🔁 Reprocessando {requeued} vídeo(s) pendente(s) para concluir o lote e liberar a exclusão final.")
        self._launch_coordinator()
        return requeued

    def reset_batch(self):
        with self._lock:
            if self.batch_phase in ("processing", "deleting_originals"):
                raise RuntimeError("Cancele o lote em andamento antes de limpar o histórico.")
            self.batch_id = ""
            self.root_folder_id = ""
            self.root_folder_name = ""
            self.non_video_kept_count = 0
            self.batch_phase = "idle"
            self.tasks = []
            self._cancel_event.clear()
            self._pause_event.clear()
            self._save_manifest()
        self._log("🧹 Fila e manifesto do lote limpos.")

    # ─── Execução de Workers (Fase 1) & Exclusão Final Atômica (Fase 2) ──────

    def _launch_coordinator(self):
        with self._lock:
            if self._coordinator_thread and self._coordinator_thread.is_alive():
                return
            th = threading.Thread(target=self._coordinator_loop, daemon=True, name="BatchCoordinator")
            self._coordinator_thread = th
            th.start()

    def _should_abort_worker(self) -> bool:
        return self._cancel_event.is_set() or self._pause_event.is_set()

    def _pick_next_queued_task(self) -> Optional[CompressionTask]:
        with self._lock:
            if self._cancel_event.is_set() or self._pause_event.is_set():
                return None
            for t in self.tasks:
                if t.status == "queued":
                    t.status = "downloading"
                    t.stage_label = "Preparando espaço na VPS..."
                    t.progress = 1.0
                    t.error = ""
                    return t
        return None

    def _coordinator_loop(self):
        active_workers: List[threading.Thread] = []
        try:
            while True:
                active_workers = [w for w in active_workers if w.is_alive()]

                if self._cancel_event.is_set():
                    for w in active_workers:
                        w.join(timeout=5.0)
                    with self._lock:
                        if self.batch_phase != "completed":
                            self.batch_phase = "cancelled"
                        self._save_manifest()
                    return

                if self._pause_event.is_set():
                    for w in active_workers:
                        w.join(timeout=5.0)
                    with self._lock:
                        if self.batch_phase == "processing":
                            self.batch_phase = "paused"
                        self._save_manifest()
                    return

                allowed = max(1, self.resource_guard.get_allowed_stations())
                while len(active_workers) < allowed:
                    next_task = self._pick_next_queued_task()
                    if next_task is None:
                        break
                    w = threading.Thread(
                        target=self._process_single_video_phase1,
                        args=(next_task,),
                        daemon=True,
                        name=f"CompressStation-{next_task.task_id}",
                    )
                    active_workers.append(w)
                    w.start()

                if not active_workers:
                    with self._lock:
                        still_queued = any(t.status == "queued" for t in self.tasks)
                    if not still_queued:
                        break

                time.sleep(0.35)

            # Todas as tarefas da Fase 1 pararam: avaliar se podemos avançar para a Fase 2 (Exclusão Final)
            self._evaluate_and_run_phase2_deletion()
        except Exception as e:
            self._log(f"❌ Erro inesperado no coordenador de lote: {e}")
            with self._lock:
                self.batch_phase = "awaiting_retry"
                self._save_manifest()

    def _process_single_video_phase1(self, task: CompressionTask):
        """
        Executa Fase 1 para um único vídeo:
        Download verificado -> Compressão H.265 (-90%) -> Auditoria local completa ->
        Upload na mesma pasta/subpasta -> Verificação MD5 remota -> Limpeza imediata da VPS.
        """
        work_dir = os.path.join(self.temp_dir, f"job_{task.task_id}")
        safe_orig_name = DriveAPI.sanitize_filename(task.file_name)
        local_orig_path = os.path.join(work_dir, f"orig_{safe_orig_name}")
        local_out_path = os.path.join(work_dir, f"comp_{DriveAPI.sanitize_filename(task.upload_name)}")

        # Reserva espaço para o original + saída comprimida simultâneos durante o FFmpeg
        reserve_bytes = int(max(task.orig_size, 32 * 1024 * 1024) * 1.25)

        try:
            self.resource_guard.wait_if_overloaded(cancel_check=self._should_abort_worker)
            if self._should_abort_worker():
                self._restore_task_on_interrupt(task)
                return

            with self.resource_guard.reserve_disk_space(reserve_bytes, cancel_check=self._should_abort_worker):
                os.makedirs(work_dir, exist_ok=True)

                # 1. Download do original + validação de tamanho e MD5
                self._update_task(task, status="downloading", stage_label="Baixando original do Drive...", progress=2.0)

                def on_dl_prog(done_b: int, total_b: int):
                    pct = (done_b / total_b * 28.0) if total_b > 0 else 15.0
                    self._update_task(task, progress=round(2.0 + min(28.0, pct), 1))

                self.drive.download_file_verified(
                    file_id=task.original_file_id,
                    local_path=local_orig_path,
                    expected_size=task.orig_size,
                    expected_md5=task.orig_md5,
                    resource_guard=self.resource_guard,
                    on_progress=on_dl_prog,
                    cancel_check=self._should_abort_worker,
                )

                actual_orig_size = os.path.getsize(local_orig_path)
                if task.orig_size <= 0:
                    task.orig_size = actual_orig_size

                # 2. Inspeção inicial via ffprobe
                orig_probe = probe_video(local_orig_path)
                if not orig_probe or not orig_probe.get("has_video"):
                    raise RuntimeError("Arquivo original não pôde ser lido como vídeo válido pelo ffprobe.")
                orig_dur = float(orig_probe.get("duration") or 0.0)
                if orig_dur <= 0:
                    raise RuntimeError("Duração do vídeo original inválida (0s) — compressão abortada por segurança.")

                # 3. Compressão H.265 mirando ~90% menor + auditoria integral até EOF
                self.resource_guard.wait_if_overloaded(cancel_check=self._should_abort_worker)
                self._update_task(
                    task,
                    status="compressing",
                    stage_label=f"Comprimindo H.265 (-{task.target_reduction_pct:g}%)...",
                    progress=30.0,
                )

                def on_comp_prog(pct: float):
                    # Compressão ocupa 30% -> 80% da barra da tarefa
                    self._update_task(task, progress=round(30.0 + (pct * 0.50), 1))

                def on_comp_status(msg: str):
                    self._update_task(task, stage_label=msg)

                comp_ok, comp_msg, out_probe = compress_video_to_target(
                    input_path=local_orig_path,
                    output_path=local_out_path,
                    orig_probe=orig_probe,
                    orig_size=actual_orig_size,
                    target_reduction_pct=task.target_reduction_pct,
                    min_acceptable_reduction_pct=task.min_acceptable_reduction_pct,
                    on_progress=on_comp_prog,
                    on_status=on_comp_status,
                    cancel_check=self._should_abort_worker,
                )
                if not comp_ok:
                    if self._should_abort_worker():
                        self._restore_task_on_interrupt(task)
                        return
                    raise RuntimeError(comp_msg)

                # Original local já não é mais necessário após auditoria local aprovada → libera disco antes do upload
                if os.path.exists(local_orig_path):
                    try:
                        os.remove(local_orig_path)
                    except OSError:
                        pass

                compressed_size = os.path.getsize(local_out_path)
                compressed_md5 = compute_file_md5(local_out_path)
                reduction_pct = float(out_probe.get("reduction_pct") or 0.0)
                out_dur = float(out_probe.get("duration") or 0.0)

                # 4. Upload resumível para a MESMA pasta/subpasta no Google Drive
                self._update_task(
                    task,
                    status="uploading",
                    stage_label="Reupando comprimido na mesma pasta do Drive...",
                    progress=81.0,
                )

                def on_ul_prog(up_b: int, total_b: int):
                    pct = (up_b / total_b * 16.0) if total_b > 0 else 8.0
                    self._update_task(task, progress=round(81.0 + min(16.0, pct), 1))

                uploaded_meta = self.drive.upload_file_to_same_folder(
                    local_file_path=local_out_path,
                    target_folder_id=task.parent_folder_id,
                    upload_name=task.upload_name,
                    app_properties={
                        config.APP_PROPERTY_KEY: config.APP_PROPERTY_VALUE,
                        "replaces_file_id": task.original_file_id,
                        "reduction_pct": f"{reduction_pct:.1f}",
                    },
                    resource_guard=self.resource_guard,
                    on_progress=on_ul_prog,
                    cancel_check=self._should_abort_worker,
                )

                new_file_id = uploaded_meta.get("id", "")
                if not new_file_id or new_file_id == task.original_file_id:
                    raise RuntimeError("Google Drive não retornou um novo file_id distinto do original.")

                # 5. Verificação remota bit-a-bit (MD5 + tamanho + pasta + não-lixeira) no Google Drive
                self._update_task(
                    task,
                    status="verifying",
                    stage_label="Confirmando integridade MD5 no Google Drive...",
                    progress=98.0,
                )
                remote_ok, remote_msg = self.drive.verify_remote_uploaded_file(
                    file_id=new_file_id,
                    expected_size=compressed_size,
                    expected_md5=compressed_md5,
                    expected_parent_id=task.parent_folder_id,
                )
                if not remote_ok:
                    # Upload remoto inválido -> apaga apenas o upload defeituoso recém-criado e preserva o original!
                    try:
                        self.drive.delete_file_permanently(new_file_id)
                    except Exception:
                        pass
                    raise RuntimeError(f"Auditoria remota no Drive reprovada: {remote_msg}")

                with self._lock:
                    task.new_file_id = new_file_id
                    task.new_size = compressed_size
                    task.reduction_pct = reduction_pct
                    task.compressed_md5 = compressed_md5
                    task.orig_duration = orig_dur
                    task.out_duration = out_dur
                    task.verified_complete = True
                    task.status = "verified_uploaded"
                    task.progress = 100.0
                    task.stage_label = (
                        f"Reupado e auditado (-{reduction_pct:.1f}%) · aguardando fim do lote p/ excluir original"
                    )
                    self._save_manifest()

                self._log(
                    f"✅ [{task.file_name}] Comprimido (-{reduction_pct:.1f}%: "
                    f"{self._fmt_bytes(actual_orig_size)} → {self._fmt_bytes(compressed_size)}) "
                    f"e confirmado por MD5 no Drive. Original preservado até o fim do lote."
                )

        except DiskLimitReached as e:
            self._restore_task_on_interrupt(task)
            self._log(f"⚠ Disco da VPS protegido em '{task.file_name}': {e}")
        except InterruptedError:
            self._restore_task_on_interrupt(task)
        except Exception as e:
            if self._should_abort_worker():
                self._restore_task_on_interrupt(task)
            else:
                with self._lock:
                    task.status = "error"
                    task.error = str(e)
                    task.stage_label = f"Erro: {e}"
                    self._save_manifest()
                self._log(f"❌ Falha em '{task.file_name}': {e} (original intacto no Drive)")
        finally:
            # Limpa SEMPRE os arquivos temporários na VPS imediatamente
            if os.path.exists(work_dir):
                shutil.rmtree(work_dir, ignore_errors=True)

    def _restore_task_on_interrupt(self, task: CompressionTask):
        with self._lock:
            if task.verified_complete:
                return
            if self._cancel_event.is_set():
                task.status = "cancelled"
                task.stage_label = "Cancelado (original preservado)"
            else:
                task.status = "queued"
                task.stage_label = "Pausado (na fila)"
                task.progress = 0.0
            self._save_manifest()

    def _evaluate_and_run_phase2_deletion(self):
        """
        Verifica de forma estrita se TODOS os vídeos do lote concluíram a Fase 1
        com 100% de integridade confirmada. Só então executa a exclusão definitiva
        dos arquivos originais no Google Drive.
        """
        with self._lock:
            if not self.tasks:
                self.batch_phase = "idle"
                self._save_manifest()
                return

            if self._cancel_event.is_set():
                self.batch_phase = "cancelled"
                self._save_manifest()
                return

            if self._pause_event.is_set():
                self.batch_phase = "paused"
                self._save_manifest()
                return

            failed_tasks = [t for t in self.tasks if t.status == "error"]
            incomplete_tasks = [
                t for t in self.tasks
                if not t.verified_complete or not t.new_file_id or not t.compressed_md5
            ]

            if failed_tasks or incomplete_tasks:
                self.batch_phase = "awaiting_retry"
                self._save_manifest()
                self._log(
                    f"🛡 TRAVA DE SEGURANÇA ATIVA: {len(failed_tasks)} falha(s) / {len(incomplete_tasks)} pendente(s). "
                    "NENHUM arquivo original foi excluído do Google Drive. Reprocesse as falhas para concluir o lote."
                )
                return

            self.batch_phase = "deleting_originals"
            to_delete = [t for t in self.tasks if t.verified_complete and not t.original_deleted]
            self._save_manifest()

        self._log(
            f"🔥 100% dos {len(self.tasks)} vídeos comprimidos, reupados e confirmados por MD5! "
            f"Iniciando Fase Final: exclusão definitiva de {len(to_delete)} original(is)..."
        )

        delete_errors = 0
        for idx, task in enumerate(to_delete, start=1):
            if self._cancel_event.is_set():
                with self._lock:
                    self.batch_phase = "cancelled"
                    self._save_manifest()
                self._log("🛑 Exclusão final interrompida por cancelamento.")
                return

            self._update_task(
                task,
                status="deleting_original",
                stage_label=f"Validando cópia comprimida e excluindo original ({idx}/{len(to_delete)})...",
            )

            try:
                if task.new_file_id == task.original_file_id:
                    raise RuntimeError("Trava crítica: new_file_id igual ao original_file_id.")

                # Checagem final no Google Drive imediatamente antes do DELETE definitivo
                still_ok, msg = self.drive.verify_remote_uploaded_file(
                    file_id=task.new_file_id,
                    expected_size=task.new_size,
                    expected_md5=task.compressed_md5,
                    expected_parent_id=task.parent_folder_id,
                )
                if not still_ok:
                    raise RuntimeError(f"Cópia comprimida não passou na checagem pré-exclusão: {msg}")

                self.drive.delete_file_permanently(task.original_file_id)

                with self._lock:
                    task.original_deleted = True
                    task.status = "completed"
                    task.progress = 100.0
                    task.stage_label = f"Concluído (-{task.reduction_pct:.1f}%) · original excluído definitivamente"
                    self._save_manifest()

                self._log(f"🗑 Original excluído definitivamente: {task.file_name} ({idx}/{len(to_delete)})")
            except Exception as e:
                delete_errors += 1
                with self._lock:
                    task.status = "error"
                    task.error = f"Falha ao excluir original: {e}"
                    task.stage_label = task.error
                    self._save_manifest()
                self._log(f"❌ Erro ao excluir original '{task.file_name}': {e}")

        with self._lock:
            if delete_errors == 0 and all(t.original_deleted for t in self.tasks):
                self.batch_phase = "completed"
                total_orig = sum(t.orig_size for t in self.tasks)
                total_new = sum(t.new_size for t in self.tasks)
                saved = max(0, total_orig - total_new)
                pct_total = (saved / total_orig * 100.0) if total_orig > 0 else 0.0
                self._save_manifest()
                self._log(
                    f"🎉 LOTE FINALIZADO COM SUCESSO! {len(self.tasks)} vídeo(s) substituído(s), "
                    f"economia total de {self._fmt_bytes(saved)} (-{pct_total:.1f}%), "
                    f"{self.non_video_kept_count} PDF(s)/outro(s) mantido(s) intacto(s)."
                )
            else:
                self.batch_phase = "awaiting_retry"
                self._save_manifest()

    def _update_task(
        self,
        task: CompressionTask,
        status: Optional[str] = None,
        stage_label: Optional[str] = None,
        progress: Optional[float] = None,
    ):
        with self._lock:
            if status is not None:
                task.status = status
            if stage_label is not None:
                task.stage_label = stage_label
            if progress is not None:
                task.progress = progress

    @staticmethod
    def _fmt_bytes(num_bytes: int) -> str:
        val = float(max(0, num_bytes))
        for unit in ("B", "KB", "MB", "GB", "TB"):
            if val < 1024.0:
                return f"{val:.1f} {unit}"
            val /= 1024.0
        return f"{val:.1f} PB"

    # ─── Snapshot para a Interface Web ───────────────────────────────────────

    def get_snapshot(self) -> Dict[str, Any]:
        with self._lock:
            total = len(self.tasks)
            queued = sum(1 for t in self.tasks if t.status == "queued")
            active = sum(
                1 for t in self.tasks
                if t.status in ("downloading", "compressing", "uploading", "verifying", "deleting_original")
            )
            verified_waiting = sum(1 for t in self.tasks if t.verified_complete and not t.original_deleted)
            completed = sum(1 for t in self.tasks if t.original_deleted and t.status == "completed")
            failed = sum(1 for t in self.tasks if t.status == "error")
            cancelled = sum(1 for t in self.tasks if t.status == "cancelled")

            overall_progress = (sum(t.progress for t in self.tasks) / total) if total > 0 else 0.0
            orig_bytes_done = sum(t.orig_size for t in self.tasks if t.verified_complete)
            new_bytes_done = sum(t.new_size for t in self.tasks if t.verified_complete)
            saved_bytes = max(0, orig_bytes_done - new_bytes_done)
            saved_pct = (saved_bytes / orig_bytes_done * 100.0) if orig_bytes_done > 0 else 0.0

            return {
                "batch_id": self.batch_id,
                "root_folder_id": self.root_folder_id,
                "root_folder_name": self.root_folder_name,
                "non_video_kept_count": self.non_video_kept_count,
                "phase": self.batch_phase,
                "counts": {
                    "total": total,
                    "queued": queued,
                    "active": active,
                    "verified_waiting_delete": verified_waiting,
                    "completed": completed,
                    "failed": failed,
                    "cancelled": cancelled,
                },
                "overall_progress": round(overall_progress, 1),
                "savings": {
                    "orig_bytes": orig_bytes_done,
                    "new_bytes": new_bytes_done,
                    "saved_bytes": saved_bytes,
                    "saved_pct": round(saved_pct, 1),
                },
                "tasks": [asdict(t) for t in self.tasks],
                "logs": list(self.logs[-150:]),
            }
