import hashlib
import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import config
from batch_engine import BatchCompressionEngine
from drive_api import DriveAPI
import server
from video_compressor import (
    compress_video_to_target,
    compute_compression_plan,
    probe_video,
    verify_compressed_video_integrity,
)


class FakeDriveForBatch:
    """Simula Google Drive API v3 rastreando a ordem exata de uploads, verificações e deletes."""

    def __init__(self, fail_on_ids=None, corrupt_remote_before_delete_ids=None):
        self.fail_on_ids = set(fail_on_ids or [])
        self.corrupt_remote_before_delete_ids = set(corrupt_remote_before_delete_ids or set())
        self.events = []
        self.uploaded = {}
        self.deleted_originals = []
        self._authenticated = True

    def is_authenticated(self):
        return self._authenticated

    def download_file_verified(
        self,
        file_id,
        local_path,
        expected_size=0,
        expected_md5="",
        resource_guard=None,
        on_progress=None,
        cancel_check=None,
    ):
        self.events.append(("download", file_id))
        if file_id in self.fail_on_ids:
            raise RuntimeError(f"Falha simulada de download em {file_id}")
        os.makedirs(os.path.dirname(local_path), exist_ok=True)
        payload = b"X" * max(1024, expected_size or 100_000)
        with open(local_path, "wb") as f:
            f.write(payload)
        if on_progress:
            on_progress(len(payload), len(payload))
        return local_path

    def upload_file_to_same_folder(
        self,
        local_file_path,
        target_folder_id,
        upload_name,
        app_properties=None,
        resource_guard=None,
        on_progress=None,
        cancel_check=None,
    ):
        with open(local_file_path, "rb") as f:
            raw = f.read()
        md5 = hashlib.md5(raw).hexdigest().lower()
        new_id = f"new_{len(self.uploaded) + 1}_{upload_name}"
        meta = {
            "id": new_id,
            "name": upload_name,
            "size": len(raw),
            "md5Checksum": md5,
            "parents": [target_folder_id],
            "trashed": False,
            "appProperties": app_properties or {},
        }
        self.uploaded[new_id] = meta
        self.events.append(("upload", new_id, target_folder_id))
        if on_progress:
            on_progress(len(raw), len(raw))
        return meta

    def verify_remote_uploaded_file(self, file_id, expected_size, expected_md5, expected_parent_id=None):
        self.events.append(("verify", file_id))
        meta = self.uploaded.get(file_id)
        if not meta:
            return False, "Não encontrado"
        if file_id in self.corrupt_remote_before_delete_ids:
            return False, "MD5 divergente simulado"
        if meta["size"] != expected_size or meta["md5Checksum"] != expected_md5.lower():
            return False, "Divergência de tamanho/MD5"
        if expected_parent_id and expected_parent_id not in meta["parents"]:
            return False, "Pasta pai incorreta"
        return True, "OK"

    def delete_file_permanently(self, file_id):
        self.events.append(("delete", file_id))
        self.deleted_originals.append(file_id)


def _wait_engine_idle(engine: BatchCompressionEngine, timeout: float = 10.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        snap = engine.get_snapshot()
        if snap["phase"] not in ("processing", "deleting_originals"):
            return snap
        time.sleep(0.05)
    return engine.get_snapshot()


class TestDriveCompressorSuite(unittest.TestCase):
    def test_file_classification_and_eligibility(self):
        self.assertEqual(config.classify_file("Aula 01.mkv", "video/x-matroska"), "video")
        self.assertEqual(config.classify_file("Apostila.pdf", "application/pdf"), "pdf")
        self.assertEqual(config.classify_file("Slide.png", "image/png"), "image")
        self.assertEqual(config.classify_file("Resumo.docx", "application/octet-stream"), "document")
        self.assertEqual(config.classify_file("Pacote.zip", "application/zip"), "other")

        v_info = DriveAPI._build_file_info(
            {
                "id": "v1",
                "name": "Aula.mp4",
                "mimeType": "video/mp4",
                "size": "50000000",
                "capabilities": {"canDownload": True, "canCopy": True, "canDelete": True},
            },
            folder_id="fld_sub1",
            rel_path="Modulo 1",
        )
        self.assertTrue(v_info["eligible_video"])
        self.assertEqual(v_info["folder_id"], "fld_sub1")

        already_info = DriveAPI._build_file_info(
            {
                "id": "v2",
                "name": "Aula_pronta.mp4",
                "mimeType": "video/mp4",
                "size": "5000000",
                "appProperties": {config.APP_PROPERTY_KEY: config.APP_PROPERTY_VALUE},
            },
            folder_id="fld_sub1",
        )
        self.assertTrue(already_info["already_compressed"])
        self.assertFalse(already_info["eligible_video"])

    def test_compression_plan_targets_90_percent_reduction(self):
        orig_size = 500 * 1024 * 1024  # 500 MB
        probe = {"duration": 1800.0, "height": 1080, "fps": 30.0, "has_audio": True, "has_video": True}
        plan = compute_compression_plan(orig_size, probe, target_reduction_pct=90.0, pass_attempt=1)
        # Alvo ~50 MB em 1800s (~233 kbps totais)
        self.assertAlmostEqual(plan["target_bytes"], 50 * 1024 * 1024, delta=1024 * 1024)
        self.assertLessEqual(plan["video_bps"] + plan["audio_bps"], int((plan["target_bytes"] * 8) / 1800.0))
        self.assertIn(plan["scale_height"], (480, 720))

    def test_verify_integrity_rejects_truncated_or_missing_audio(self):
        with tempfile.TemporaryDirectory() as tmp:
            out_file = os.path.join(tmp, "out.mp4")
            with open(out_file, "wb") as f:
                f.write(b"0" * 10_000)

            orig_probe = {"duration": 120.0, "has_video": True, "has_audio": True, "width": 1280, "height": 720}

            # Simula vídeo truncado (60s em vez de 120s)
            with patch("video_compressor.probe_video", return_value={
                "duration": 60.0, "has_video": True, "has_audio": True, "width": 854, "height": 480
            }):
                ok, msg, _ = verify_compressed_video_integrity(orig_probe, out_file, orig_size=100_000, min_acceptable_reduction_pct=80.0)
                self.assertFalse(ok)
                self.assertIn("truncado", msg.lower())

            # Simula perda de áudio
            with patch("video_compressor.probe_video", return_value={
                "duration": 120.0, "has_video": True, "has_audio": False, "width": 854, "height": 480
            }):
                ok, msg, _ = verify_compressed_video_integrity(orig_probe, out_file, orig_size=100_000, min_acceptable_reduction_pct=80.0)
                self.assertFalse(ok)
                self.assertIn("áudio", msg.lower())

    def test_two_phase_commit_deletes_originals_only_after_all_videos_succeed(self):
        with tempfile.TemporaryDirectory() as tmp:
            fake_drive = FakeDriveForBatch()
            manifest_path = os.path.join(tmp, "batch_manifest.json")
            temp_dir = os.path.join(tmp, "temp")
            os.makedirs(temp_dir, exist_ok=True)

            engine = BatchCompressionEngine(fake_drive, manifest_file=manifest_path, temp_dir=temp_dir)

            def fake_probe(path):
                return {"duration": 100.0, "has_video": True, "has_audio": True, "width": 1280, "height": 720}

            def fake_compress(input_path, output_path, orig_probe, orig_size, **kwargs):
                # Verifica que NENHUM original foi deletado enquanto qualquer compressão ainda está rodando
                self.assertEqual(fake_drive.deleted_originals, [])
                compressed_bytes = b"C" * int(orig_size * 0.10)  # Exatamente 90% menor
                with open(output_path, "wb") as wf:
                    wf.write(compressed_bytes)
                return True, "-90.0%", {
                    "duration": 100.0,
                    "has_video": True,
                    "has_audio": True,
                    "new_size": len(compressed_bytes),
                    "reduction_pct": 90.0,
                }

            videos = [
                {"id": "orig_1", "name": "Aula 1.mkv", "folder_id": "sub_A", "rel_path": "Mod A", "size": 200_000, "md5_checksum": "", "can_delete": True},
                {"id": "orig_2", "name": "Aula 2.mp4", "folder_id": "sub_B", "rel_path": "Mod B", "size": 300_000, "md5_checksum": "", "can_delete": True},
                {"id": "orig_3", "name": "Aula 3.mov", "folder_id": "root_F", "rel_path": "", "size": 400_000, "md5_checksum": "", "can_delete": True},
            ]

            with patch("batch_engine.probe_video", side_effect=fake_probe), \
                 patch("batch_engine.compress_video_to_target", side_effect=fake_compress):
                engine.create_and_start_batch(
                    video_files=videos,
                    root_folder_id="root_F",
                    root_folder_name="Curso Completo",
                    non_video_kept_count=12,
                    target_reduction_pct=90.0,
                    min_acceptable_reduction_pct=80.0,
                )
                snap = _wait_engine_idle(engine)

            self.assertEqual(snap["phase"], "completed")
            self.assertEqual(set(fake_drive.deleted_originals), {"orig_1", "orig_2", "orig_3"})

            # Confirma ordem cronológica estrita: TODOS os 3 uploads ocorreram ANTES do 1º delete!
            first_delete_idx = next(i for i, ev in enumerate(fake_drive.events) if ev[0] == "delete")
            upload_indices = [i for i, ev in enumerate(fake_drive.events) if ev[0] == "upload"]
            self.assertEqual(len(upload_indices), 3)
            for u_idx in upload_indices:
                self.assertLess(u_idx, first_delete_idx)

            # Confirma que cada vídeo foi reupado na SUA mesma pasta/subpasta e temporários locais foram apagados
            uploaded_folders = {ev[2] for ev in fake_drive.events if ev[0] == "upload"}
            self.assertEqual(uploaded_folders, {"sub_A", "sub_B", "root_F"})
            self.assertEqual(os.listdir(temp_dir), [])

    def test_any_failure_blocks_all_deletions_until_retry_succeeds(self):
        with tempfile.TemporaryDirectory() as tmp:
            fake_drive = FakeDriveForBatch(fail_on_ids={"orig_2"})
            manifest_path = os.path.join(tmp, "batch_manifest.json")
            temp_dir = os.path.join(tmp, "temp")
            os.makedirs(temp_dir, exist_ok=True)

            engine = BatchCompressionEngine(fake_drive, manifest_file=manifest_path, temp_dir=temp_dir)

            def fake_probe(path):
                return {"duration": 60.0, "has_video": True, "has_audio": True, "width": 1280, "height": 720}

            def fake_compress(input_path, output_path, orig_probe, orig_size, **kwargs):
                data = b"Z" * int(orig_size * 0.10)
                with open(output_path, "wb") as wf:
                    wf.write(data)
                return True, "-90.0%", {"duration": 60.0, "new_size": len(data), "reduction_pct": 90.0}

            videos = [
                {"id": "orig_1", "name": "V1.mp4", "folder_id": "f1", "rel_path": "", "size": 100_000, "md5_checksum": "", "can_delete": True},
                {"id": "orig_2", "name": "V2.mp4", "folder_id": "f1", "rel_path": "", "size": 100_000, "md5_checksum": "", "can_delete": True},
            ]

            with patch("batch_engine.probe_video", side_effect=fake_probe), \
                 patch("batch_engine.compress_video_to_target", side_effect=fake_compress):
                engine.create_and_start_batch(videos, "f1", "Teste Falha", non_video_kept_count=5)
                snap1 = _wait_engine_idle(engine)

                # Trava de segurança: orig_1 subiu OK, mas orig_2 falhou -> NENHUM original pode ter sido deletado!
                self.assertEqual(snap1["phase"], "awaiting_retry")
                self.assertEqual(fake_drive.deleted_originals, [])

                # Corrige falha simulada e chama retry_failed()
                fake_drive.fail_on_ids.clear()
                engine.retry_failed()
                snap2 = _wait_engine_idle(engine)

            self.assertEqual(snap2["phase"], "completed")
            self.assertEqual(set(fake_drive.deleted_originals), {"orig_1", "orig_2"})

    def test_real_ffmpeg_end_to_end_if_available(self):
        if not shutil.which("ffmpeg") or not shutil.which("ffprobe"):
            self.skipTest("FFmpeg/FFprobe não instalados no PATH local.")

        with tempfile.TemporaryDirectory() as tmp:
            src = os.path.join(tmp, "high_bitrate_input.mp4")
            dst = os.path.join(tmp, "compressed_output.mp4")
            # Gera vídeo sintético de 4s com alto bitrate (~2.5 MB) + áudio
            cmd = [
                "ffmpeg", "-y",
                "-f", "lavfi", "-i", "testsrc=duration=4:size=1280x720:rate=30",
                "-f", "lavfi", "-i", "sine=frequency=440:duration=4",
                "-c:v", "libx264", "-preset", "ultrafast", "-b:v", "4500k",
                "-c:a", "aac", "-b:a", "192k",
                src,
            ]
            res = subprocess.run(cmd, capture_output=True, timeout=30)
            if res.returncode != 0 or not os.path.exists(src):
                self.skipTest("Não foi possível gerar vídeo sintético com lavfi.")

            orig_size = os.path.getsize(src)
            orig_probe = probe_video(src)
            self.assertTrue(orig_probe.get("has_video"))

            ok, msg, out_probe = compress_video_to_target(
                input_path=src,
                output_path=dst,
                orig_probe=orig_probe,
                orig_size=orig_size,
                target_reduction_pct=90.0,
                min_acceptable_reduction_pct=80.0,
            )
            self.assertTrue(ok, f"Compressão FFmpeg real falhou: {msg}")
            self.assertGreaterEqual(out_probe["reduction_pct"], 80.0)

    def test_api_lists_pdfs_and_others_but_queues_only_videos(self):
        from fastapi.testclient import TestClient

        client = TestClient(server.app)
        with server.scan_lock:
            server.scan_state["scanning"] = False
            server.scan_state["error"] = ""
            server.scan_state["partial"] = False
            server.scan_state["complete"] = True
            server.scan_state["folder_id"] = "folder_xyz"
            server.scan_state["folder_name"] = "Pasta Mista"
            server.scan_state["files"] = [
                {
                    "id": "vid_1", "name": "Video 1.mp4", "category": "video", "size": 100_000_000,
                    "eligible_video": True, "can_download": True, "can_delete": True, "already_compressed": False,
                    "is_shortcut": False, "folder_id": "folder_xyz", "rel_path": "",
                },
                {
                    "id": "pdf_1", "name": "Apostila 1.pdf", "category": "pdf", "size": 5_000_000,
                    "eligible_video": False, "can_download": True, "can_delete": True, "already_compressed": False,
                    "is_shortcut": False, "folder_id": "folder_xyz", "rel_path": "",
                },
                {
                    "id": "doc_1", "name": "Planilha.xlsx", "category": "document", "size": 500_000,
                    "eligible_video": False, "can_download": True, "can_delete": True, "already_compressed": False,
                    "is_shortcut": False, "folder_id": "folder_xyz", "rel_path": "",
                },
            ]

        r_all = client.get("/api/files?category=all")
        self.assertEqual(r_all.status_code, 200)
        self.assertEqual(r_all.json()["total"], 3)

        r_pdf = client.get("/api/files?category=pdf")
        self.assertEqual(r_pdf.json()["total"], 1)
        self.assertEqual(r_pdf.json()["items"][0]["id"], "pdf_1")


if __name__ == "__main__":
    unittest.main()
