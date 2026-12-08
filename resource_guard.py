"""
resource_guard.py - Monitor de recursos da VPS (CPU, RAM, Rede, Disco)
e limitador programável em tempo real para proteger o disco e a CPU da VPS.
"""

import ctypes
import json
import os
import shutil
import threading
import time
from contextlib import contextmanager
from typing import Any, Callable, Dict, Optional

import config

try:
    import psutil  # type: ignore
except Exception:
    psutil = None


LIMITS_FILE = os.path.join(config.DATA_DIR, "limits_config.json")
TRAFFIC_STATS_FILE = os.path.join(config.DATA_DIR, "traffic_stats.json")


class DiskLimitReached(Exception):
    """Lançada quando uma operação em disco ultrapassaria o teto de segurança da VPS."""


PRESETS: Dict[str, Dict[str, Any]] = {
    "eco": {
        "max_download_mbps": 25.0,
        "max_upload_mbps": 20.0,
        "max_concurrent_stations": 1,
        "daily_data_limit_gb": 50.0,
        "monthly_data_limit_gb": 500.0,
        "max_cpu_percent": 70.0,
        "max_ram_percent": 80.0,
        "max_disk_usage_percent": 88.0,
    },
    "balanced": {
        "max_download_mbps": 80.0,
        "max_upload_mbps": 60.0,
        "max_concurrent_stations": 2,
        "daily_data_limit_gb": 200.0,
        "monthly_data_limit_gb": 2000.0,
        "max_cpu_percent": 85.0,
        "max_ram_percent": 85.0,
        "max_disk_usage_percent": 90.0,
    },
    "max": {
        "max_download_mbps": 0.0,
        "max_upload_mbps": 0.0,
        "max_concurrent_stations": 4,
        "daily_data_limit_gb": 0.0,
        "monthly_data_limit_gb": 0.0,
        "max_cpu_percent": 0.0,
        "max_ram_percent": 0.0,
        "max_disk_usage_percent": 92.0,
    },
}


class _TokenBucket:
    def __init__(self):
        self._lock = threading.Lock()
        self._rate_bps: float = 0.0
        self._tokens: float = 0.0
        self._last_t: float = time.monotonic()

    def set_rate_mbps(self, mbps: float):
        bps = max(0.0, float(mbps)) * 1_000_000.0 / 8.0
        with self._lock:
            self._rate_bps = bps
            self._tokens = min(self._tokens, bps) if bps > 0 else 0.0
            self._last_t = time.monotonic()

    def acquire(self, num_bytes: int, cancel_check: Optional[Callable[[], bool]] = None):
        if num_bytes <= 0:
            return
        while True:
            if cancel_check and cancel_check():
                return
            with self._lock:
                rate = self._rate_bps
                if rate <= 0:
                    return
                now = time.monotonic()
                elapsed = max(0.0, now - self._last_t)
                self._last_t = now
                burst = max(rate, float(num_bytes) * 2.0, 262144.0)
                self._tokens = min(burst, self._tokens + elapsed * rate)
                if self._tokens >= num_bytes:
                    self._tokens -= num_bytes
                    return
                deficit = num_bytes - self._tokens
                wait_s = min(0.5, max(0.01, deficit / rate))
            time.sleep(wait_s)


class SystemMonitor:
    def __init__(self):
        self._lock = threading.Lock()
        self._prev_cpu: Optional[tuple] = None
        self._prev_net: Optional[tuple] = None
        self._last_sample: Dict[str, Any] = {
            "cpu_percent": 0.0,
            "cpu_cores": os.cpu_count() or 1,
            "ram_used_bytes": 0,
            "ram_total_bytes": 0,
            "ram_percent": 0.0,
            "net_rx_bytes": 0,
            "net_tx_bytes": 0,
            "net_rx_bps": 0.0,
            "net_tx_bps": 0.0,
            "disk_used_bytes": 0,
            "disk_total_bytes": 0,
            "disk_free_bytes": 0,
            "disk_percent": 0.0,
        }
        self._last_sample_ts: float = 0.0

    @staticmethod
    def _read_linux_cpu() -> Optional[tuple]:
        try:
            with open("/proc/stat", "r", encoding="utf-8") as f:
                parts = f.readline().split()
            if not parts or parts[0] != "cpu":
                return None
            vals = [int(x) for x in parts[1:]]
            idle = vals[3] + (vals[4] if len(vals) > 4 else 0)
            return sum(vals), idle
        except Exception:
            return None

    @staticmethod
    def _read_win_cpu() -> Optional[tuple]:
        try:
            class FILETIME(ctypes.Structure):
                _fields_ = [("dwLowDateTime", ctypes.c_uint32), ("dwHighDateTime", ctypes.c_uint32)]

            idle_ft, kernel_ft, user_ft = FILETIME(), FILETIME(), FILETIME()
            if not ctypes.windll.kernel32.GetSystemTimes(
                ctypes.byref(idle_ft), ctypes.byref(kernel_ft), ctypes.byref(user_ft)
            ):
                return None
            to_int = lambda ft: (ft.dwHighDateTime << 32) | ft.dwLowDateTime
            return to_int(kernel_ft) + to_int(user_ft), to_int(idle_ft)
        except Exception:
            return None

    @staticmethod
    def _read_ram() -> tuple:
        if psutil is not None:
            try:
                vm = psutil.virtual_memory()
                return int(vm.used), int(vm.total), float(vm.percent)
            except Exception:
                pass
        if os.path.exists("/proc/meminfo"):
            try:
                info: Dict[str, int] = {}
                with open("/proc/meminfo", "r", encoding="utf-8") as f:
                    for line in f:
                        if ":" in line:
                            k, v = line.split(":", 1)
                            info[k.strip()] = int(v.strip().split()[0]) * 1024
                total = info.get("MemTotal", 0)
                avail = info.get("MemAvailable", info.get("MemFree", 0))
                used = max(0, total - avail)
                pct = round((used / total) * 100.0, 1) if total > 0 else 0.0
                return used, total, pct
            except Exception:
                pass
        if os.name == "nt":
            try:
                class MEMORYSTATUSEX(ctypes.Structure):
                    _fields_ = [
                        ("dwLength", ctypes.c_uint32),
                        ("dwMemoryLoad", ctypes.c_uint32),
                        ("ullTotalPhys", ctypes.c_uint64),
                        ("ullAvailPhys", ctypes.c_uint64),
                        ("ullTotalPageFile", ctypes.c_uint64),
                        ("ullAvailPageFile", ctypes.c_uint64),
                        ("ullTotalVirtual", ctypes.c_uint64),
                        ("ullAvailVirtual", ctypes.c_uint64),
                        ("ullAvailExtendedVirtual", ctypes.c_uint64),
                    ]

                stat = MEMORYSTATUSEX()
                stat.dwLength = ctypes.sizeof(MEMORYSTATUSEX)
                if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(stat)):
                    total = int(stat.ullTotalPhys)
                    used = max(0, total - int(stat.ullAvailPhys))
                    pct = round((used / total) * 100.0, 1) if total > 0 else float(stat.dwMemoryLoad)
                    return used, total, pct
            except Exception:
                pass
        return 0, 0, 0.0

    @staticmethod
    def _read_net() -> tuple:
        if psutil is not None:
            try:
                io = psutil.net_io_counters()
                return int(io.bytes_recv), int(io.bytes_sent)
            except Exception:
                pass
        if os.path.exists("/proc/net/dev"):
            try:
                rx_total, tx_total = 0, 0
                with open("/proc/net/dev", "r", encoding="utf-8") as f:
                    for line in f.readlines()[2:]:
                        if ":" not in line:
                            continue
                        iface, rest = line.split(":", 1)
                        if iface.strip() == "lo":
                            continue
                        cols = rest.split()
                        if len(cols) >= 9:
                            rx_total += int(cols[0])
                            tx_total += int(cols[8])
                return rx_total, tx_total
            except Exception:
                pass
        return 0, 0

    def sample(self, min_interval: float = 1.0) -> Dict[str, Any]:
        with self._lock:
            now = time.monotonic()
            if (now - self._last_sample_ts) < min_interval and self._last_sample_ts > 0:
                return dict(self._last_sample)

            cpu_pct = self._last_sample["cpu_percent"]
            if psutil is not None:
                try:
                    cpu_pct = float(psutil.cpu_percent(interval=None))
                except Exception:
                    pass
            else:
                cur_cpu = self._read_linux_cpu() if os.path.exists("/proc/stat") else (
                    self._read_win_cpu() if os.name == "nt" else None
                )
                if cur_cpu is not None:
                    if self._prev_cpu is not None:
                        dt_total = cur_cpu[0] - self._prev_cpu[0]
                        dt_idle = cur_cpu[1] - self._prev_cpu[1]
                        if dt_total > 0:
                            cpu_pct = round(max(0.0, min(100.0, (1.0 - (dt_idle / dt_total)) * 100.0)), 1)
                    self._prev_cpu = cur_cpu

            ram_used, ram_total, ram_pct = self._read_ram()
            rx_bytes, tx_bytes = self._read_net()
            rx_bps, tx_bps = 0.0, 0.0
            if self._prev_net is not None:
                dt = max(0.1, now - self._prev_net[2])
                if rx_bytes >= self._prev_net[0]:
                    rx_bps = (rx_bytes - self._prev_net[0]) / dt
                if tx_bytes >= self._prev_net[1]:
                    tx_bps = (tx_bytes - self._prev_net[1]) / dt
            self._prev_net = (rx_bytes, tx_bytes, now)

            try:
                disk = shutil.disk_usage(config.DATA_DIR)
                disk_total = int(disk.total)
                disk_free = int(disk.free)
                disk_used = max(0, disk_total - disk_free)
                disk_pct = round((disk_used / disk_total) * 100.0, 1) if disk_total else 0.0
            except Exception:
                disk_used = self._last_sample.get("disk_used_bytes", 0)
                disk_total = self._last_sample.get("disk_total_bytes", 0)
                disk_free = self._last_sample.get("disk_free_bytes", 0)
                disk_pct = self._last_sample.get("disk_percent", 0.0)

            self._last_sample = {
                "cpu_percent": round(float(cpu_pct), 1),
                "cpu_cores": os.cpu_count() or 1,
                "ram_used_bytes": ram_used,
                "ram_total_bytes": ram_total,
                "ram_percent": round(float(ram_pct), 1),
                "net_rx_bytes": rx_bytes,
                "net_tx_bytes": tx_bytes,
                "net_rx_bps": round(rx_bps, 1),
                "net_tx_bps": round(tx_bps, 1),
                "disk_used_bytes": disk_used,
                "disk_total_bytes": disk_total,
                "disk_free_bytes": disk_free,
                "disk_percent": disk_pct,
            }
            self._last_sample_ts = now
            return dict(self._last_sample)


class ResourceGuard:
    """Controla banda, estações, cotas, CPU/RAM e reserva atômica de espaço em disco."""

    def __init__(self, limits_file: str = LIMITS_FILE, stats_file: str = TRAFFIC_STATS_FILE):
        self.limits_file = limits_file
        self.stats_file = stats_file
        self._lock = threading.Lock()
        self.system_monitor = SystemMonitor()
        self._dl_bucket = _TokenBucket()
        self._ul_bucket = _TokenBucket()

        self.limits: Dict[str, Any] = {
            "max_download_mbps": 0.0,
            "max_upload_mbps": 0.0,
            "max_concurrent_stations": int(config.MAX_CONCURRENT_WORKERS),
            "daily_data_limit_gb": 0.0,
            "monthly_data_limit_gb": 0.0,
            "max_cpu_percent": 0.0,
            "max_ram_percent": 0.0,
            "max_disk_usage_percent": 90.0,
        }
        self._disk_reserved_bytes = 0
        self._disk_limit_reason = ""

        today = time.strftime("%Y-%m-%d")
        month = time.strftime("%Y-%m")
        self.stats: Dict[str, Any] = {
            "day": today,
            "month": month,
            "session_download_bytes": 0,
            "session_upload_bytes": 0,
            "daily_download_bytes": 0,
            "daily_upload_bytes": 0,
            "monthly_download_bytes": 0,
            "monthly_upload_bytes": 0,
            "total_download_bytes": 0,
            "total_upload_bytes": 0,
        }

        self._dl_window_bytes = 0
        self._ul_window_bytes = 0
        self._window_ts = time.monotonic()
        self._app_dl_bps = 0.0
        self._app_ul_bps = 0.0
        self._last_stats_save = 0.0
        self.auto_paused_reason: str = ""
        self.throttle_reason: str = ""
        self._on_auto_pause: Optional[Callable[[str], None]] = None

        self._load_limits()
        self._load_stats()
        self._apply_bucket_rates()

    def set_auto_pause_callback(self, cb: Callable[[str], None]):
        self._on_auto_pause = cb

    def _apply_bucket_rates(self):
        self._dl_bucket.set_rate_mbps(self.limits["max_download_mbps"])
        self._ul_bucket.set_rate_mbps(self.limits["max_upload_mbps"])

    def _load_limits(self):
        if os.path.exists(self.limits_file):
            try:
                with open(self.limits_file, "r", encoding="utf-8") as f:
                    saved = json.load(f)
                self.update_limits(saved, persist=False)
            except Exception:
                pass

    def _save_limits(self):
        try:
            os.makedirs(os.path.dirname(self.limits_file), exist_ok=True)
            tmp = self.limits_file + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(self.limits, f, indent=2)
            os.replace(tmp, self.limits_file)
        except Exception:
            pass

    def _load_stats(self):
        if os.path.exists(self.stats_file):
            try:
                with open(self.stats_file, "r", encoding="utf-8") as f:
                    saved = json.load(f)
                for k in (
                    "day", "month", "daily_download_bytes", "daily_upload_bytes",
                    "monthly_download_bytes", "monthly_upload_bytes",
                    "total_download_bytes", "total_upload_bytes",
                ):
                    if k in saved:
                        self.stats[k] = saved[k]
                self._rollover_periods_locked()
            except Exception:
                pass

    def _save_stats(self, force: bool = False):
        now = time.monotonic()
        if not force and (now - self._last_stats_save) < 5.0:
            return
        self._last_stats_save = now
        try:
            os.makedirs(os.path.dirname(self.stats_file), exist_ok=True)
            tmp = self.stats_file + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(self.stats, f, indent=2)
            os.replace(tmp, self.stats_file)
        except Exception:
            pass

    def _rollover_periods_locked(self):
        today = time.strftime("%Y-%m-%d")
        month = time.strftime("%Y-%m")
        if self.stats.get("day") != today:
            self.stats["day"] = today
            self.stats["daily_download_bytes"] = 0
            self.stats["daily_upload_bytes"] = 0
        if self.stats.get("month") != month:
            self.stats["month"] = month
            self.stats["monthly_download_bytes"] = 0
            self.stats["monthly_upload_bytes"] = 0

    def update_limits(self, new_limits: Dict[str, Any], persist: bool = True) -> Dict[str, Any]:
        max_cap = max(1, int(config.MAX_STATIONS_CAP))
        with self._lock:
            if "max_download_mbps" in new_limits:
                self.limits["max_download_mbps"] = max(0.0, float(new_limits["max_download_mbps"]))
            if "max_upload_mbps" in new_limits:
                self.limits["max_upload_mbps"] = max(0.0, float(new_limits["max_upload_mbps"]))
            if "max_concurrent_stations" in new_limits:
                val = int(new_limits["max_concurrent_stations"])
                self.limits["max_concurrent_stations"] = max(1, min(max_cap, val))
            if "daily_data_limit_gb" in new_limits:
                self.limits["daily_data_limit_gb"] = max(0.0, float(new_limits["daily_data_limit_gb"]))
            if "monthly_data_limit_gb" in new_limits:
                self.limits["monthly_data_limit_gb"] = max(0.0, float(new_limits["monthly_data_limit_gb"]))
            if "max_cpu_percent" in new_limits:
                self.limits["max_cpu_percent"] = max(0.0, min(100.0, float(new_limits["max_cpu_percent"])))
            if "max_ram_percent" in new_limits:
                self.limits["max_ram_percent"] = max(0.0, min(100.0, float(new_limits["max_ram_percent"])))
            if "max_disk_usage_percent" in new_limits:
                self.limits["max_disk_usage_percent"] = max(50.0, min(95.0, float(new_limits["max_disk_usage_percent"])))
            self.auto_paused_reason = ""
            self._disk_limit_reason = ""
            self._apply_bucket_rates()
            if persist:
                self._save_limits()
            return dict(self.limits)

    def apply_preset(self, name: str) -> Dict[str, Any]:
        if name not in PRESETS:
            raise ValueError(f"Preset desconhecido: {name}")
        return self.update_limits(PRESETS[name], persist=True)

    def reset_session_stats(self):
        with self._lock:
            self.stats["session_download_bytes"] = 0
            self.stats["session_upload_bytes"] = 0
            self.auto_paused_reason = ""
            self._disk_limit_reason = ""
            self._save_stats(force=True)

    def _disk_usage(self) -> tuple:
        disk = shutil.disk_usage(config.DATA_DIR)
        total = int(disk.total)
        free = int(disk.free)
        return max(0, total - free), total, free

    def _disk_ceiling_bytes(self, total: int) -> int:
        percent = float(self.limits.get("max_disk_usage_percent", 90.0))
        hard_reserve = max(1024 ** 3, int(total * 0.02))
        return min(int(total * min(95.0, max(50.0, percent)) / 100.0), max(0, total - hard_reserve))

    def _disk_block(self, reason: str):
        callback = None
        with self._lock:
            first_block = not self._disk_limit_reason
            self._disk_limit_reason = reason
            if not self.auto_paused_reason:
                self.auto_paused_reason = reason
            if first_block:
                callback = self._on_auto_pause
        if callback:
            callback(reason)
        raise DiskLimitReached(reason)

    @contextmanager
    def reserve_disk_space(self, num_bytes: int, cancel_check: Optional[Callable[[], bool]] = None):
        n = max(0, int(num_bytes))
        if cancel_check and cancel_check():
            raise DiskLimitReached("Operação interrompida por pausa ou cancelamento.")
        try:
            used, total, _ = self._disk_usage()
        except Exception as exc:
            self._disk_block(f"Falha ao verificar disco da VPS ({exc}).")
        ceiling = self._disk_ceiling_bytes(total)
        with self._lock:
            fits = used + self._disk_reserved_bytes + n <= ceiling
            if fits:
                self._disk_reserved_bytes += n
            pct = float(self.limits.get("max_disk_usage_percent", 90.0))
        if not fits:
            current_pct = round(used * 100.0 / total, 1) if total else 100.0
            self._disk_block(
                f"Limite de disco atingido ({current_pct:.1f}% usado; teto {pct:g}%). "
                "Fila pausada automaticamente para proteger a VPS."
            )
        try:
            yield
        finally:
            with self._lock:
                self._disk_reserved_bytes = max(0, self._disk_reserved_bytes - n)

    def get_allowed_stations(self) -> int:
        with self._lock:
            return int(self.limits["max_concurrent_stations"])

    def _check_data_quota_locked(self) -> Optional[str]:
        self._rollover_periods_locked()
        daily_cap_gb = float(self.limits["daily_data_limit_gb"])
        if daily_cap_gb > 0:
            if (self.stats["daily_download_bytes"] + self.stats["daily_upload_bytes"]) >= daily_cap_gb * (1024 ** 3):
                return f"Cota diária atingida ({daily_cap_gb:g} GB)."
        monthly_cap_gb = float(self.limits["monthly_data_limit_gb"])
        if monthly_cap_gb > 0:
            if (self.stats["monthly_download_bytes"] + self.stats["monthly_upload_bytes"]) >= monthly_cap_gb * (1024 ** 3):
                return f"Cota mensal atingida ({monthly_cap_gb:g} GB)."
        return None

    def _record_bytes(self, dl_bytes: int = 0, ul_bytes: int = 0):
        trigger_pause_reason = None
        with self._lock:
            self._rollover_periods_locked()
            if dl_bytes > 0:
                self.stats["session_download_bytes"] += dl_bytes
                self.stats["daily_download_bytes"] += dl_bytes
                self.stats["monthly_download_bytes"] += dl_bytes
                self.stats["total_download_bytes"] += dl_bytes
                self._dl_window_bytes += dl_bytes
            if ul_bytes > 0:
                self.stats["session_upload_bytes"] += ul_bytes
                self.stats["daily_upload_bytes"] += ul_bytes
                self.stats["monthly_upload_bytes"] += ul_bytes
                self.stats["total_upload_bytes"] += ul_bytes
                self._ul_window_bytes += ul_bytes

            now = time.monotonic()
            dt = now - self._window_ts
            if dt >= 1.5:
                self._app_dl_bps = self._dl_window_bytes / dt
                self._app_ul_bps = self._ul_window_bytes / dt
                self._dl_window_bytes = 0
                self._ul_window_bytes = 0
                self._window_ts = now

            quota_reason = self._check_data_quota_locked()
            if quota_reason and not self.auto_paused_reason:
                self.auto_paused_reason = quota_reason
                trigger_pause_reason = quota_reason

            self._save_stats(force=bool(trigger_pause_reason))

        if trigger_pause_reason and self._on_auto_pause:
            self._on_auto_pause(trigger_pause_reason)

    def consume_download(self, num_bytes: int, cancel_check: Optional[Callable[[], bool]] = None):
        if num_bytes <= 0:
            return
        self._dl_bucket.acquire(num_bytes, cancel_check=cancel_check)
        self._record_bytes(dl_bytes=num_bytes)

    def consume_upload(self, num_bytes: int, cancel_check: Optional[Callable[[], bool]] = None):
        if num_bytes <= 0:
            return
        self._ul_bucket.acquire(num_bytes, cancel_check=cancel_check)
        self._record_bytes(ul_bytes=num_bytes)

    def wait_if_overloaded(self, cancel_check: Optional[Callable[[], bool]] = None):
        while True:
            if cancel_check and cancel_check():
                return
            with self._lock:
                max_cpu = float(self.limits["max_cpu_percent"])
                max_ram = float(self.limits["max_ram_percent"])
            if max_cpu <= 0 and max_ram <= 0:
                with self._lock:
                    self.throttle_reason = ""
                return
            sys_stats = self.system_monitor.sample(min_interval=1.0)
            reasons = []
            if max_cpu > 0 and sys_stats["cpu_percent"] >= max_cpu:
                reasons.append(f"CPU {sys_stats['cpu_percent']}% >= {max_cpu:g}%")
            if max_ram > 0 and sys_stats["ram_percent"] >= max_ram:
                reasons.append(f"RAM {sys_stats['ram_percent']}% >= {max_ram:g}%")
            if not reasons:
                with self._lock:
                    self.throttle_reason = ""
                return
            with self._lock:
                self.throttle_reason = "Aguardando alívio da VPS: " + ", ".join(reasons)
            time.sleep(1.0)

    def get_snapshot(self) -> Dict[str, Any]:
        sys_stats = self.system_monitor.sample(min_interval=1.0)
        with self._lock:
            self._rollover_periods_locked()
            now = time.monotonic()
            dt = now - self._window_ts
            if dt >= 2.0:
                self._app_dl_bps = self._dl_window_bytes / dt
                self._app_ul_bps = self._ul_window_bytes / dt
                self._dl_window_bytes = 0
                self._ul_window_bytes = 0
                self._window_ts = now

            daily_total = self.stats["daily_download_bytes"] + self.stats["daily_upload_bytes"]
            monthly_total = self.stats["monthly_download_bytes"] + self.stats["monthly_upload_bytes"]
            return {
                "system": sys_stats,
                "disk": {
                    "used_bytes": sys_stats.get("disk_used_bytes", 0),
                    "total_bytes": sys_stats.get("disk_total_bytes", 0),
                    "free_bytes": sys_stats.get("disk_free_bytes", 0),
                    "percent": sys_stats.get("disk_percent", 0.0),
                    "limit_percent": self.limits.get("max_disk_usage_percent", 90.0),
                    "limit_bytes": self._disk_ceiling_bytes(int(sys_stats.get("disk_total_bytes", 0) or 0)),
                    "blocked": bool(self._disk_limit_reason),
                    "reason": self._disk_limit_reason,
                },
                "app": {
                    "download_bps": round(self._app_dl_bps, 1),
                    "upload_bps": round(self._app_ul_bps, 1),
                    "session_download_bytes": self.stats["session_download_bytes"],
                    "session_upload_bytes": self.stats["session_upload_bytes"],
                    "daily_download_bytes": self.stats["daily_download_bytes"],
                    "daily_upload_bytes": self.stats["daily_upload_bytes"],
                    "daily_total_bytes": daily_total,
                    "monthly_download_bytes": self.stats["monthly_download_bytes"],
                    "monthly_upload_bytes": self.stats["monthly_upload_bytes"],
                    "monthly_total_bytes": monthly_total,
                    "total_download_bytes": self.stats["total_download_bytes"],
                    "total_upload_bytes": self.stats["total_upload_bytes"],
                    "day": self.stats["day"],
                    "month": self.stats["month"],
                },
                "limits": dict(self.limits),
                "auto_paused_reason": self.auto_paused_reason,
                "throttle_reason": self.throttle_reason,
            }
