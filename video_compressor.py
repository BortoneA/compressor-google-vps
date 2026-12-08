"""
video_compressor.py - Motor de compressão H.265 (FFmpeg/FFprobe) calibrado para ~90% de redução
(alvo de 10% do tamanho original) e auditoria rigorosa de integridade ponta a ponta
antes de autorizar qualquer upload ou exclusão futura do original.
"""

import hashlib
import json
import os
import shutil
import subprocess
from typing import Any, Callable, Dict, List, Optional, Tuple

import config


def _resolve_bin(name: str) -> str:
    if config.FFMPEG_PATH:
        if os.path.isdir(config.FFMPEG_PATH):
            for ext in ("", ".exe"):
                cand = os.path.join(config.FFMPEG_PATH, name + ext)
                if os.path.exists(cand):
                    return cand
        elif name == "ffmpeg" and os.path.exists(config.FFMPEG_PATH):
            return config.FFMPEG_PATH
        elif name == "ffprobe":
            base_dir = os.path.dirname(config.FFMPEG_PATH)
            for ext in ("", ".exe"):
                cand = os.path.join(base_dir, "ffprobe" + ext)
                if os.path.exists(cand):
                    return cand
    return shutil.which(name) or name


def compute_file_md5(file_path: str) -> str:
    h = hashlib.md5()
    with open(file_path, "rb") as f:
        while True:
            chunk = f.read(1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest().lower()


def _parse_fps(rate_str: str) -> float:
    if not rate_str or rate_str == "0/0":
        return 0.0
    if "/" in rate_str:
        num, den = rate_str.split("/", 1)
        try:
            d = float(den)
            return float(num) / d if d > 0 else 0.0
        except Exception:
            return 0.0
    try:
        return float(rate_str)
    except Exception:
        return 0.0


def probe_video(file_path: str) -> Dict[str, Any]:
    """Extrai metadados completos de vídeo e áudio via ffprobe."""
    ffprobe_bin = _resolve_bin("ffprobe")
    cmd = [
        ffprobe_bin,
        "-v", "quiet",
        "-print_format", "json",
        "-show_format",
        "-show_streams",
        file_path,
    ]
    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=30, check=False)
        if res.returncode != 0 or not res.stdout:
            return {}
        data = json.loads(res.stdout)
        fmt = data.get("format") or {}
        streams = data.get("streams") or []
        v_stream = next((s for s in streams if s.get("codec_type") == "video"), None)
        a_stream = next((s for s in streams if s.get("codec_type") == "audio"), None)
        if not v_stream:
            return {
                "has_video": False,
                "has_audio": bool(a_stream),
                "duration": float(fmt.get("duration") or 0.0),
            }

        duration = float(fmt.get("duration") or v_stream.get("duration") or 0.0)
        bit_rate = int(fmt.get("bit_rate") or v_stream.get("bit_rate") or 0)
        fps = _parse_fps(v_stream.get("avg_frame_rate") or v_stream.get("r_frame_rate") or "")
        return {
            "codec": (v_stream.get("codec_name") or "").lower(),
            "duration": duration,
            "bit_rate": bit_rate,
            "width": int(v_stream.get("width") or 0),
            "height": int(v_stream.get("height") or 0),
            "fps": round(fps, 2),
            "has_video": True,
            "has_audio": bool(a_stream),
            "audio_codec": (a_stream.get("codec_name") or "").lower() if a_stream else "",
        }
    except Exception:
        return {}


def compute_compression_plan(
    orig_size: int,
    probe_info: Dict[str, Any],
    target_reduction_pct: float = 90.0,
    pass_attempt: int = 1,
) -> Dict[str, Any]:
    """
    Calcula o orçamento exato de bitrate de vídeo, bitrate de áudio, resolução e FPS
    para atingir `target_reduction_pct` (padrão: 90% menor = 10% do tamanho original).
    """
    pct = max(50.0, min(97.0, float(target_reduction_pct)))
    duration = max(1.0, float(probe_info.get("duration") or 1.0))
    orig_height = int(probe_info.get("height") or 0)
    orig_fps = float(probe_info.get("fps") or 0.0)
    has_audio = bool(probe_info.get("has_audio", False))

    target_bytes = max(16_384, int(orig_size * (1.0 - pct / 100.0)))
    raw_total_bps = int((target_bytes * 8.0) / duration)

    # Fator de margem para overhead do container MP4 e variações do encoder
    budget_factor = 0.93 if pass_attempt == 1 else 0.78
    effective_total_bps = max(28_000, int(raw_total_bps * budget_factor))

    # Alocação adaptativa de áudio AAC para não estourar o orçamento total de 10%
    audio_channels = 2
    audio_sample_rate: Optional[int] = None
    if not has_audio:
        audio_bps = 0
    elif pass_attempt == 1:
        if effective_total_bps >= 260_000:
            audio_bps = 64_000
            audio_channels = 2
        elif effective_total_bps >= 130_000:
            audio_bps = 48_000
            audio_channels = 1
        elif effective_total_bps >= 75_000:
            audio_bps = 32_000
            audio_channels = 1
        else:
            audio_bps = 24_000
            audio_channels = 1
            audio_sample_rate = 24000
    else:
        # Na 2ª tentativa (fallback estrito), prioriza caber no tamanho-alvo mantendo voz inteligível
        if effective_total_bps >= 220_000:
            audio_bps = 48_000
            audio_channels = 1
        elif effective_total_bps >= 100_000:
            audio_bps = 32_000
            audio_channels = 1
        else:
            audio_bps = 24_000
            audio_channels = 1
            audio_sample_rate = 24000

    video_bps = max(16_000, effective_total_bps - audio_bps)

    # Escalonamento inteligente de resolução para evitar blocos visuais em bitrates baixos
    max_height = orig_height
    if video_bps < 75_000:
        max_height = 360
    elif video_bps < 165_000:
        max_height = 480
    elif video_bps < 380_000:
        max_height = 720
    else:
        max_height = 1080

    if pass_attempt >= 2 and max_height > 480 and video_bps < 300_000:
        max_height = 480

    scale_height = max_height if (orig_height > max_height > 0) else 0
    cap_fps = 24 if (pass_attempt >= 2 and orig_fps > 25.0 and video_bps < 260_000) else (
        24 if (orig_fps > 30.0 and video_bps < 140_000) else 0
    )

    return {
        "target_bytes": target_bytes,
        "video_bps": video_bps,
        "maxrate_bps": int(video_bps * (1.06 if pass_attempt == 1 else 1.0)),
        "bufsize_bps": max(32_000, int(video_bps * 2.0)),
        "audio_bps": audio_bps,
        "audio_channels": audio_channels,
        "audio_sample_rate": audio_sample_rate,
        "scale_height": scale_height,
        "cap_fps": cap_fps,
        "use_strict_abr": pass_attempt >= 2,
    }


def _run_ffmpeg_encode(
    input_path: str,
    output_path: str,
    plan: Dict[str, Any],
    codec: str,
    crf: int,
    preset: str,
    threads: int,
    duration_s: float,
    on_progress: Optional[Callable[[float], None]] = None,
    cancel_check: Optional[Callable[[], bool]] = None,
) -> bool:
    ffmpeg_bin = _resolve_bin("ffmpeg")
    vf_filters: List[str] = []
    if plan["scale_height"] > 0:
        vf_filters.append(f"scale=-2:{plan['scale_height']}")
    if plan["cap_fps"] > 0:
        vf_filters.append(f"fps={plan['cap_fps']}")

    cmd: List[str] = [
        ffmpeg_bin,
        "-y",
        "-i", input_path,
        "-map", "0:v:0",
    ]
    if plan["audio_bps"] > 0:
        cmd.extend(["-map", "0:a:0?"])
    else:
        cmd.append("-an")

    if vf_filters:
        cmd.extend(["-vf", ",".join(vf_filters)])

    cmd.extend(["-c:v", codec, "-preset", preset, "-pix_fmt", "yuv420p"])

    if plan["use_strict_abr"]:
        cmd.extend([
            "-b:v", str(plan["video_bps"]),
            "-maxrate", str(plan["maxrate_bps"]),
            "-bufsize", str(plan["bufsize_bps"]),
        ])
    else:
        # Constrained CRF: em slides/aulas estáticas fica ainda menor que 10%;
        # em cenas movimentadas o VBV trava o teto no orçamento de 90% de redução.
        cmd.extend([
            "-crf", str(crf),
            "-maxrate", str(plan["maxrate_bps"]),
            "-bufsize", str(plan["bufsize_bps"]),
        ])

    if codec in ("libx265", "hevc"):
        cmd.extend(["-tag:v", "hvc1"])

    if plan["audio_bps"] > 0:
        cmd.extend([
            "-c:a", "aac",
            "-b:a", str(plan["audio_bps"]),
            "-ac", str(plan["audio_channels"]),
        ])
        if plan["audio_sample_rate"]:
            cmd.extend(["-ar", str(plan["audio_sample_rate"])])

    cmd.extend([
        "-movflags", "+faststart",
        "-threads", str(max(1, threads)),
        "-progress", "pipe:1",
        "-nostats",
        output_path,
    ])

    kwargs: Dict[str, Any] = {
        "stdout": subprocess.PIPE,
        "stderr": subprocess.DEVNULL,
        "text": True,
        "bufsize": 1,
    }
    if os.name != "nt" and hasattr(os, "nice"):
        kwargs["preexec_fn"] = lambda: os.nice(15)

    proc = subprocess.Popen(cmd, **kwargs)
    try:
        if proc.stdout is not None:
            for raw_line in proc.stdout:
                if cancel_check and cancel_check():
                    proc.terminate()
                    try:
                        proc.wait(timeout=5)
                    except Exception:
                        proc.kill()
                    if os.path.exists(output_path):
                        try:
                            os.remove(output_path)
                        except OSError:
                            pass
                    return False
                line = raw_line.strip()
                if line.startswith("out_time_ms=") and duration_s > 0 and on_progress:
                    try:
                        out_ms = int(line.split("=", 1)[1])
                        pct = min(99.0, max(0.0, (out_ms / 1_000_000.0) / duration_s * 100.0))
                        on_progress(pct)
                    except Exception:
                        pass
        rc = proc.wait()
        if rc == 0 and os.path.exists(output_path) and os.path.getsize(output_path) > 0:
            if on_progress:
                on_progress(100.0)
            return True
        if os.path.exists(output_path):
            try:
                os.remove(output_path)
            except OSError:
                pass
        return False
    except Exception:
        try:
            proc.kill()
        except Exception:
            pass
        if os.path.exists(output_path):
            try:
                os.remove(output_path)
            except OSError:
                pass
        raise
    finally:
        if proc.stdout is not None:
            try:
                proc.stdout.close()
            except Exception:
                pass


def verify_tail_decode(file_path: str, duration_s: float) -> Tuple[bool, str]:
    """
    Decodifica os segundos finais do arquivo comprimido até o EOF para garantir
    que o container MP4 não está truncado nem corrompido no final.
    """
    ffmpeg_bin = _resolve_bin("ffmpeg")
    cmd = [ffmpeg_bin, "-v", "error"]
    if duration_s > 6.0:
        cmd.extend(["-sseof", "-5"])
    cmd.extend(["-i", file_path, "-f", "null", "-"])
    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=45, check=False)
        if res.returncode != 0:
            err_msg = (res.stderr or "").strip()[:240]
            return False, f"Falha ao decodificar final do vídeo: {err_msg or 'erro FFmpeg'}"
        return True, "OK"
    except Exception as e:
        return False, f"Erro na auditoria de decodificação final: {e}"


def verify_compressed_video_integrity(
    orig_probe: Dict[str, Any],
    output_path: str,
    orig_size: int,
    min_acceptable_reduction_pct: float,
) -> Tuple[bool, str, Dict[str, Any]]:
    """
    Confirma que o vídeo foi INTEGRALMENTE comprimido:
    1. Existe, não é vazio e é menor que o original;
    2. Atingiu a redução mínima exigida;
    3. Possui stream de vídeo válido (e stream de áudio se o original possuía);
    4. Duração completa bate com a duração original (tolerância <= 1% ou 1.5s);
    5. Decodificação real do trecho final até EOF sem erros.
    """
    if not output_path or not os.path.exists(output_path):
        return False, "Arquivo comprimido não encontrado.", {}

    new_size = os.path.getsize(output_path)
    if new_size <= 0:
        return False, "Arquivo comprimido vazio (0 bytes).", {}
    if orig_size > 0 and new_size >= orig_size:
        return False, f"Arquivo comprimido ({new_size} B) não ficou menor que o original ({orig_size} B).", {}

    reduction_pct = ((orig_size - new_size) / orig_size * 100.0) if orig_size > 0 else 0.0
    if reduction_pct < min_acceptable_reduction_pct:
        return (
            False,
            f"Redução obtida ({reduction_pct:.1f}%) ficou abaixo do mínimo exigido ({min_acceptable_reduction_pct:g}%).",
            {"reduction_pct": reduction_pct, "new_size": new_size},
        )

    out_probe = probe_video(output_path)
    if not out_probe or not out_probe.get("has_video") or int(out_probe.get("width") or 0) <= 0:
        return False, "Auditoria falhou: stream de vídeo ausente ou ilegível no ffprobe.", {}

    if orig_probe.get("has_audio") and not out_probe.get("has_audio"):
        return False, "Auditoria falhou: stream de áudio original foi perdido na compressão.", {}

    orig_dur = float(orig_probe.get("duration") or 0.0)
    out_dur = float(out_probe.get("duration") or 0.0)
    if orig_dur > 0:
        tolerance = max(1.5, orig_dur * 0.01)
        if out_dur <= 0 or abs(out_dur - orig_dur) > tolerance:
            return (
                False,
                f"Vídeo truncado/incompleto: duração final {out_dur:.2f}s difere da original {orig_dur:.2f}s.",
                {},
            )

    tail_ok, tail_msg = verify_tail_decode(output_path, out_dur or orig_dur)
    if not tail_ok:
        return False, tail_msg, {}

    out_probe["new_size"] = new_size
    out_probe["reduction_pct"] = round(reduction_pct, 2)
    return True, f"-{reduction_pct:.1f}%", out_probe


def compress_video_to_target(
    input_path: str,
    output_path: str,
    orig_probe: Dict[str, Any],
    orig_size: int,
    target_reduction_pct: float = 90.0,
    min_acceptable_reduction_pct: float = 80.0,
    codec: Optional[str] = None,
    crf: Optional[int] = None,
    preset: Optional[str] = None,
    threads: Optional[int] = None,
    on_progress: Optional[Callable[[float], None]] = None,
    on_status: Optional[Callable[[str], None]] = None,
    cancel_check: Optional[Callable[[], bool]] = None,
) -> Tuple[bool, str, Dict[str, Any]]:
    """
    Comprime `input_path` mirando `target_reduction_pct` (padrão 90% menor)
    e executa auditoria completa de integridade. Se a 1ª passagem ficar acima da
    margem do alvo, roda automaticamente uma 2ª passagem ABR estrita.
    """
    v_codec = codec or config.COMPRESS_CODEC
    v_crf = int(crf if crf is not None else config.COMPRESS_CRF)
    v_preset = preset or config.COMPRESS_PRESET
    v_threads = max(1, int(threads if threads is not None else config.COMPRESS_THREADS_PER_JOB))
    duration_s = float(orig_probe.get("duration") or 0.0)

    # Passagem 1: Constrained CRF + VBV
    plan1 = compute_compression_plan(orig_size, orig_probe, target_reduction_pct=target_reduction_pct, pass_attempt=1)
    if on_status:
        on_status(f"Comprimindo H.265 (alvo -{target_reduction_pct:g}%)...")

    ok1 = _run_ffmpeg_encode(
        input_path=input_path,
        output_path=output_path,
        plan=plan1,
        codec=v_codec,
        crf=v_crf,
        preset=v_preset,
        threads=v_threads,
        duration_s=duration_s,
        on_progress=on_progress,
        cancel_check=cancel_check,
    )
    if not ok1:
        msg = "Compressão cancelada." if (cancel_check and cancel_check()) else "Falha na codificação FFmpeg."
        return False, msg, {}

    # Verifica se Passagem 1 já atingiu o alvo (ou ficou dentro de +2 pontos percentuais do alvo)
    size1 = os.path.getsize(output_path)
    red1 = ((orig_size - size1) / orig_size * 100.0) if orig_size > 0 else 0.0
    need_second_pass = red1 < max(min_acceptable_reduction_pct, target_reduction_pct - 2.5)

    if need_second_pass and not (cancel_check and cancel_check()):
        if on_status:
            on_status(f"Ajuste fino (-{red1:.1f}% na 1ª etapa → refinando para -{target_reduction_pct:g}%)...")
        pass2_path = output_path + ".p2.mp4"
        try:
            plan2 = compute_compression_plan(
                orig_size, orig_probe, target_reduction_pct=target_reduction_pct, pass_attempt=2
            )
            ok2 = _run_ffmpeg_encode(
                input_path=input_path,
                output_path=pass2_path,
                plan=plan2,
                codec=v_codec,
                crf=v_crf,
                preset=v_preset,
                threads=v_threads,
                duration_s=duration_s,
                on_progress=on_progress,
                cancel_check=cancel_check,
            )
            if ok2 and os.path.exists(pass2_path):
                size2 = os.path.getsize(pass2_path)
                if 0 < size2 < size1:
                    os.replace(pass2_path, output_path)
        finally:
            if os.path.exists(pass2_path):
                try:
                    os.remove(pass2_path)
                except OSError:
                    pass

    if on_status:
        on_status("Auditando integridade completa do vídeo comprimido...")

    return verify_compressed_video_integrity(
        orig_probe=orig_probe,
        output_path=output_path,
        orig_size=orig_size,
        min_acceptable_reduction_pct=min_acceptable_reduction_pct,
    )
