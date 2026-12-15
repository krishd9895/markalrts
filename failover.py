#!/usr/bin/env python3
# --- STANDARD IMPORTS ---
import os
import sys
import time
import uuid
import json
import shlex
import random
import shutil
import socket
import signal
import hashlib
import http.client
import platform
import logging
import threading
import subprocess
from datetime import datetime, timezone

import pymongo
from pymongo.errors import PyMongoError, ConnectionFailure, DuplicateKeyError

# python-dotenv is optional; the watcher works fine with plain env vars.
try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass


# ---------------------------------------------------------------------------
# 0. ENVIRONMENT-DRIVEN CONFIGURATION
# ---------------------------------------------------------------------------
def _env_str(name, default=None):
    value = os.getenv(name)
    if value is None:
        return default
    value = value.strip()
    return value if value else default


def _env_int(name, default):
    try:
        return int(_env_str(name, str(default)))
    except (TypeError, ValueError):
        return default


def _env_float(name, default):
    try:
        return float(_env_str(name, str(default)))
    except (TypeError, ValueError):
        return default


def _env_bool(name, default):
    value = _env_str(name)
    if value is None:
        return default
    return value.lower() in ("1", "true", "yes", "on")


def _parse_ping_targets(raw):
    targets = []
    for entry in (raw or "").split(","):
        entry = entry.strip()
        if not entry:
            continue
        host, _, port = entry.rpartition(":")
        if not host or not port.isdigit():
            continue
        targets.append((host, int(port)))
    return tuple(targets)


# --- REQUIRED ---
SERVICE_ID = _env_str("SERVICE_ID", "Markalrts_Bot")
MONGO_URI = _env_str("MONGO_URI")

# --- STORAGE ---
DATABASE_NAME = _env_str("MONGO_DATABASE", "Failover")
COLLECTION_NAME = _env_str("MONGO_COLLECTION", "Services")

# --- LAUNCH VECTOR ---
LAUNCH_MODE = _env_str("LAUNCH_MODE", "PYTHON")
TARGET = _env_str("TARGET", "")
TARGET_ARGS = _env_str("TARGET_ARGS", "")
CUSTOM_RAW_COMMAND = _env_str("CUSTOM_RAW_COMMAND", "")

# --- CLUSTER TIMING GUARDRAILS ---
HEARTBEAT_INTERVAL = _env_int("HEARTBEAT_INTERVAL", 15)
HEARTBEAT_TIMEOUT = _env_int("HEARTBEAT_TIMEOUT", 60)
CHECK_INTERVAL = _env_int("CHECK_INTERVAL", 5)
LOCAL_RETRY_LIMIT = _env_int("LOCAL_RETRY_LIMIT", 3)
STARTUP_GRACE_PERIOD = _env_int("STARTUP_GRACE_PERIOD", 5)
MAX_NETWORK_GRACE_S = _env_int("MAX_NETWORK_GRACE_S", 30)
MAX_LEADER_HISTORY = _env_int("MAX_LEADER_HISTORY", 20)

# --- OPTIONAL LATENCY TELEMETRY ---
ENABLE_PING_TELEMETRY = _env_bool("ENABLE_PING_TELEMETRY", True)
PING_TIMEOUT_SEC = _env_float("PING_TIMEOUT_SEC", 1.0)
PING_TARGETS = _parse_ping_targets(
    _env_str("PING_TARGETS", "1.1.1.1:443,8.8.8.8:443,1.1.1.1:53")
) or (("1.1.1.1", 443), ("8.8.8.8", 443), ("1.1.1.1", 53))

# --- MISC ---
WATCHDOG_VERSION = "2.0.0"
LOG_LEVEL = _env_str("LOG_LEVEL", "INFO").upper()
LOG_TIMEZONE = _env_str("LOG_TIMEZONE", "UTC")

MONGO_URI = os.getenv("MONGO_URI")
IS_WINDOWS = platform.system() == "Windows"

if not SERVICE_ID or not MONGO_URI:
    print(
        "CRITICAL CONFIGURATION ERROR: SERVICE_ID and MONGO_URI are required!",
        file=sys.stderr,
    )
    sys.exit(1)


# ---------------------------------------------------------------------------
# 1. HOST IDENTIFICATION & NODE IDENTITY
# ---------------------------------------------------------------------------
# The node name is the physical PC name so operators can tell nodes apart in the
# dashboard, even when the watchdog runs inside its own container (a container's
# own hostname is just the container id). Resolution is automatic; no per-node
# value has to be hard-coded. In order:
#
#   1. HOST_PC_NAME / PC_NAME env override
#   2. a host-injected bind-mount file (below)
#   3. an injected host name env var (HOST_HOSTNAME / WSL_HOST_NAME / COMPUTERNAME)
#   4. direct WSL only: Windows interop probe (cmd.exe / powershell.exe %COMPUTERNAME%)
#   5. inside a container: ask the Docker daemon for its .Name over the socket —
#      the daemon runs on the WSL host, so this yields the real PC name. The
#      watchdog already needs this socket whenever LAUNCH_MODE=DOCKER_COMPOSE.
#   6. socket.gethostname() — last resort (container id / distro name)
#
# Optional hard override from a WSL terminal (writes both the env value and the
# mount-file source):
#
#   PC="$({ cmd.exe /c 'echo %COMPUTERNAME%' 2>/dev/null || /mnt/c/Windows/System32/cmd.exe /c 'echo %COMPUTERNAME%' 2>/dev/null; } | tr -d '\r\n')"; [ -n "$PC" ] || PC="$(hostname)"; printf '%s\n' "$PC" > ~/.host_hostname; echo "$PC"
#
# then, only if you prefer pinning it, hand it in via -e HOST_HOSTNAME="$PC"
# and/or -v ~/.host_hostname:/etc/host_hostname:ro :
HOSTNAME_MOUNT_FILES = (
    "/etc/host_hostname",
    "/etc/hostname_host",
    "/run/host_hostname",
    "/host/hostname",
)

# Docker socket locations probed to read the daemon's host name from a container.
DOCKER_SOCKET_FILES = (
    "/var/run/docker.sock",
    "/run/docker.sock",
)


class _UnixHTTPConnection(http.client.HTTPConnection):
    """Minimal HTTP client that speaks to the Docker daemon over its unix socket."""

    def __init__(self, socket_path, timeout=5):
        super().__init__("localhost", timeout=timeout)
        self._socket_path = socket_path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self._socket_path)


def _running_inside_container():
    """
    True when this process is a Docker/OCI container guest.

    Inside a container WSL interop (cmd.exe / powershell.exe) is unreachable, so
    the host name must arrive via an injected env var or a mount file instead.
    """
    if os.path.exists("/.dockerenv"):
        return True
    if os.path.exists("/run/.containerenv") or _env_str("container"):
        return True
    try:
        with open("/proc/1/cgroup", "r", encoding="utf-8", errors="ignore") as f:
            cgroup = f.read()
        return any(tok in cgroup for tok in ("docker", "containerd", "kubepods", "podman"))
    except Exception:
        return False


def _running_under_wsl():
    """Detect a WSL2 guest (Windows host) running the process directly."""
    if IS_WINDOWS:
        return False
    if _env_str("WSL_DISTRO_NAME") or _env_str("WSL_INTEROP"):
        return True
    try:
        with open("/proc/version", "r", encoding="utf-8", errors="ignore") as f:
            kernel = f.read().lower()
        return "microsoft" in kernel or "wsl" in kernel
    except Exception:
        return False


def _read_first_hostname_file(paths):
    """Return the first non-empty trimmed line from the given host paths."""
    for host_file in paths:
        if os.path.exists(host_file):
            try:
                with open(host_file, "r", encoding="utf-8") as f:
                    content = f.read().strip()
                if content:
                    return content
            except Exception:
                pass
    return None


def _query_windows_hostname_from_wsl():
    """
    Ask the Windows host for its computer name via WSL interop.

    WSL's own `socket.gethostname()` returns the *distro* name, not the PC name,
    so we shell out to the Windows `cmd`/`powershell` binaries. This only works
    when failover.py runs directly in WSL — inside a container it returns None.
    """
    if _running_inside_container() or not _running_under_wsl():
        return None

    probes = []
    cmd_exe = shutil.which("cmd.exe")
    if cmd_exe:
        probes.append([cmd_exe, "/c", "echo", "%COMPUTERNAME%"])
    powershell_exe = shutil.which("powershell.exe")
    if powershell_exe:
        probes.append([powershell_exe, "-NoProfile", "-NonInteractive", "-Command", "$env:COMPUTERNAME"])
    if os.path.exists("/mnt/c/Windows/System32/cmd.exe"):
        probes.append(["/mnt/c/Windows/System32/cmd.exe", "/c", "echo", "%COMPUTERNAME%"])

    for argv in probes:
        try:
            result = subprocess.run(argv, capture_output=True, text=True, timeout=5)
            name = (result.stdout or "").strip().strip("\r\n").strip()
            if name and name.upper() != "%COMPUTERNAME%":
                return name
        except Exception as e:
            print(f"WARNING: Windows hostname probe via {argv[0]} failed: {e}", file=sys.stderr)
    return None


def _candidate_docker_sockets():
    """Docker socket paths to probe, honouring an explicit DOCKER_HOST unix URL."""
    candidates = []
    docker_host = _env_str("DOCKER_HOST")
    if docker_host and docker_host.startswith("unix://"):
        candidates.append(docker_host[len("unix://"):])
    xdg_runtime = _env_str("XDG_RUNTIME_DIR")
    if xdg_runtime:
        candidates.append(os.path.join(xdg_runtime, "docker.sock"))
    candidates.extend(DOCKER_SOCKET_FILES)
    return candidates


def _query_hostname_via_docker_socket():
    """
    Read the Docker daemon's host name (`GET /info` -> `.Name`) over its socket.

    Inside a container `socket.gethostname()` is only the container id, but the
    Docker daemon lives on the WSL host, so its `.Name` exposes the real PC name.
    This works from failover.py's own container with no extra host wiring beyond
    the socket it already needs for LAUNCH_MODE=DOCKER_COMPOSE. Returns None when
    no socket is reachable.
    """
    for socket_path in _candidate_docker_sockets():
        if not os.path.exists(socket_path):
            continue
        connection = None
        try:
            connection = _UnixHTTPConnection(socket_path, timeout=5)
            connection.request("GET", "/info")
            response = connection.getresponse()
            if response.status != 200:
                continue
            payload = json.loads(response.read().decode("utf-8", "ignore"))
            name = (payload.get("Name") or "").strip()
            if name:
                return name
        except Exception as e:
            print(
                f"WARNING: Docker daemon hostname probe via {socket_path} failed: {e}",
                file=sys.stderr,
            )
        finally:
            if connection is not None:
                try:
                    connection.close()
                except Exception:
                    pass
    return None


def resolve_host_pc_name():
    """
    Identifies the physical machine name across bare-metal, WSL2 and Docker.

    Priority (see section 1 for detail):
      1. Explicit env override        (HOST_PC_NAME / PC_NAME)
      2. Host-injected mount file
      3. Injected host name env var   (HOST_HOSTNAME / WSL_HOST_NAME / COMPUTERNAME)
      4. Live WSL interop probe       (direct WSL only, never inside a container)
      5. Docker daemon `.Name`        (from inside a container, via the socket)
      6. Container / distro hostname  (last resort)
    """
    explicit_name = _env_str("HOST_PC_NAME") or _env_str("PC_NAME")
    if explicit_name:
        return explicit_name

    mounted = _read_first_hostname_file(HOSTNAME_MOUNT_FILES)
    if mounted:
        return mounted

    injected = _env_str("HOST_HOSTNAME") or _env_str("WSL_HOST_NAME") or _env_str("COMPUTERNAME")
    if injected:
        return injected

    wsl_hostname = _query_windows_hostname_from_wsl()
    if wsl_hostname:
        return wsl_hostname

    docker_hostname = _query_hostname_via_docker_socket()
    if docker_hostname:
        return docker_hostname

    return socket.gethostname()


HOSTNAME = resolve_host_pc_name()
OS_INFO = f"{platform.system()} {platform.release()}"
PYTHON_VERSION = platform.python_version()
PROJECT_PATH = os.path.dirname(os.path.abspath(__file__))

SYSTEM_HOME = os.path.expanduser("~")
MACHINE_ID_FILE = os.path.join(SYSTEM_HOME, f".ha_watchdog_{SERVICE_ID}.id")

if os.path.exists(MACHINE_ID_FILE):
    try:
        with open(MACHINE_ID_FILE, "r", encoding="utf-8") as f:
            PERSISTENT_MACHINE_UUID = f.read().strip()
    except Exception:
        PERSISTENT_MACHINE_UUID = str(uuid.uuid4())
else:
    PERSISTENT_MACHINE_UUID = str(uuid.uuid4())
    try:
        with open(MACHINE_ID_FILE, "w", encoding="utf-8") as f:
            f.write(PERSISTENT_MACHINE_UUID)
    except Exception as e:
        print(f"WARNING: Unable to persist machine identity token: {e}", file=sys.stderr)

NODE_ID = f"{PERSISTENT_MACHINE_UUID}:{PROJECT_PATH}"
PATH_HASH = hashlib.sha1(PROJECT_PATH.encode("utf-8")).hexdigest()[:8]
NODE_ALIAS = f"{HOSTNAME}:{PATH_HASH}"


# ---------------------------------------------------------------------------
# 2. LOGGING (configurable timezone, node alias injected into every record)
# ---------------------------------------------------------------------------
def _build_time_converter(tz_name):
    """Return a logging.converter that renders timestamps in the given zone."""
    try:
        from zoneinfo import ZoneInfo

        try:
            tz = ZoneInfo(tz_name)
        except Exception:
            tz = None
        if tz is not None:
            def _converter(secs):
                return datetime.fromtimestamp(secs, tz).timetuple()
            return _converter
    except ImportError:
        pass
    # Fallback: system local time.
    return time.localtime


old_log_record_factory = logging.getLogRecordFactory()


def custom_log_record_factory(*args, **kwargs):
    record = old_log_record_factory(*args, **kwargs)
    record.node_alias = NODE_ALIAS
    return record


logging.setLogRecordFactory(custom_log_record_factory)

logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s [%(levelname)s] [Node: %(node_alias)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
_time_converter = _build_time_converter(LOG_TIMEZONE)
for _h in logging.getLogger().handlers:
    if _h.formatter:
        _h.formatter.converter = _time_converter

logger = logging.getLogger("failover_watchdog")


def format_utc(dt):
    """Format an aware datetime as a stable UTC string for logs/telemetry."""
    if dt is None:
        return "unknown"
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


# ---------------------------------------------------------------------------
# 3. LAUNCH VECTOR RESOLUTION
# ---------------------------------------------------------------------------
final_exec_args = []
mode_upper = LAUNCH_MODE.strip().upper()

if mode_upper == "PYTHON":
    if not TARGET.strip():
        for candidate in ["main.py", "bot.py", "app.py"]:
            if os.path.exists(os.path.join(PROJECT_PATH, candidate)):
                TARGET = candidate
                break
        else:
            TARGET = "main.py"
    final_exec_args = [sys.executable, "-B", "-u", TARGET] + shlex.split(TARGET_ARGS)

elif mode_upper == "DOCKER_COMPOSE":
    DOCKER_BIN = shutil.which("docker") or "docker"
    additional_flags = shlex.split(TARGET_ARGS)
    final_exec_args = [DOCKER_BIN, "compose"] + additional_flags + ["up"]

elif mode_upper == "RAW":
    if not CUSTOM_RAW_COMMAND.strip():
        print(
            "CRITICAL LOGIC ERROR: LAUNCH_MODE='RAW' but CUSTOM_RAW_COMMAND is empty!",
            file=sys.stderr,
        )
        sys.exit(1)
    final_exec_args = shlex.split(CUSTOM_RAW_COMMAND)

else:
    print(f"CRITICAL LOGIC ERROR: Unknown LAUNCH_MODE '{LAUNCH_MODE}'!", file=sys.stderr)
    sys.exit(1)

START_COMMAND_STRING = " ".join(f'"{arg}"' for arg in final_exec_args)

# Fingerprint stable across OSes: for Python mode use a normalized form.
LOGICAL_COMMAND_STRING = (
    f"python {TARGET} {TARGET_ARGS}".strip()
    if mode_upper == "PYTHON"
    else START_COMMAND_STRING
)
CONFIG_PAYLOAD = f"{LOGICAL_COMMAND_STRING}|{HEARTBEAT_INTERVAL}|{HEARTBEAT_TIMEOUT}"
CONFIG_FINGERPRINT = hashlib.sha256(CONFIG_PAYLOAD.encode("utf-8")).hexdigest()


# ---------------------------------------------------------------------------
# 4. RUNTIME STATE
# ---------------------------------------------------------------------------
child_process = None
is_running = True
db_disconnect_tracker = None
startup_delay = random.uniform(0.5, 3.5)
watchdog_started_at = datetime.now(timezone.utc)
heartbeat_counter = 0
last_logged_status = {
    "leader": None,
    "forced_leader": None,
    "standby_count": None,
    "status": None,
}

# Pending shutdown reason shared between signal handlers and release_leadership()
_pending_shutdown_reason = None
# Set at the end of main() cleanup so the Windows ctrl handler can wait cleanly.
_cleanup_done_event = threading.Event()


def interruptible_sleep(seconds, step=0.25, proc=None):
    """Sleep in short slices so shutdown signals or early child exit wake quickly."""
    deadline = time.monotonic() + max(0.0, float(seconds))
    while is_running:
        if proc is not None and proc.poll() is not None:
            break
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        time.sleep(min(step, remaining))


try:
    mongo_client = pymongo.MongoClient(
        MONGO_URI, serverSelectionTimeoutMS=4000, retryReads=True, retryWrites=True
    )
    db_collection = mongo_client[DATABASE_NAME][COLLECTION_NAME]
except Exception as init_err:
    print(f"CRITICAL: Failed to initialize PyMongo pool: {init_err}", file=sys.stderr)
    sys.exit(1)


# ---------------------------------------------------------------------------
# 5. SIGNAL INTERCEPTION & CONTAINER-AWARE LIFECYCLE
# ---------------------------------------------------------------------------
def handle_shutdown_signal(signum, frame):
    global is_running, _pending_shutdown_reason
    # Signal handlers must stay lock-free and avoid blocking I/O; main() performs
    # the actual cleanup and stamps the shutdown reason.
    if not _pending_shutdown_reason:
        _pending_shutdown_reason = "clean_shutdown"
    is_running = False


signal.signal(signal.SIGINT, handle_shutdown_signal)
signal.signal(signal.SIGTERM, handle_shutdown_signal)

# Windows-only: catch OS shutdown / logoff / console close events.
if IS_WINDOWS:
    try:
        import ctypes
        import ctypes.wintypes

        _WIN_CTRL_HANDLER_TYPE = ctypes.WINFUNCTYPE(
            ctypes.wintypes.BOOL, ctypes.wintypes.DWORD
        )

        def _win_ctrl_handler(ctrl_type):
            # 0=CTRL_C, 1=CTRL_BREAK, 2=CTRL_CLOSE, 5=CTRL_LOGOFF, 6=CTRL_SHUTDOWN
            if ctrl_type in (2, 5, 6):
                global is_running, _pending_shutdown_reason
                _pending_shutdown_reason = "os_shutdown"
                is_running = False
                # Briefly hold off OS termination so main() can terminate the child
                # and release the lease before the process is killed.
                _cleanup_done_event.wait(timeout=4.5)
            return False

        _win_ctrl_handler_ref = _WIN_CTRL_HANDLER_TYPE(_win_ctrl_handler)
        ctypes.windll.kernel32.SetConsoleCtrlHandler(_win_ctrl_handler_ref, True)
        logger.debug("[SHUTDOWN] Windows console ctrl handler registered.")
    except Exception as _win_err:
        logger.warning(f"[SHUTDOWN] Could not register Windows ctrl handler: {_win_err}")


def terminate_child():
    global child_process

    if mode_upper == "DOCKER_COMPOSE":
        logger.warning("Executing proactive Docker Compose stack teardown sequence...")
        try:
            down_args = list(final_exec_args)
            if down_args[-1] == "up" and "compose" in down_args:
                down_args[-1] = "down"
            else:
                down_args = [shutil.which("docker") or "docker", "compose", "down"]
            subprocess.run(
                down_args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                timeout=20, check=False,
            )
            logger.info("Docker infrastructure successfully verified down.")
        except Exception as e:
            logger.error(f"Failed to cleanly invoke stack teardown sequence: {e}")

    if child_process and child_process.poll() is None:
        if IS_WINDOWS:
            try:
                subprocess.run(
                    ["taskkill", "/F", "/T", "/PID", str(child_process.pid)],
                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False,
                )
                child_process.wait(timeout=5)
            except Exception as e:
                logger.error(f"Windows taskkill tree termination failed: {e}")
        else:
            try:
                os.killpg(os.getpgid(child_process.pid), signal.SIGTERM)
                for _ in range(5):
                    if child_process.poll() is not None:
                        break
                    time.sleep(1)
                else:
                    os.killpg(os.getpgid(child_process.pid), signal.SIGKILL)
                    child_process.wait()
            except Exception as e:
                logger.error(f"POSIX process tree kill sequence failed: {e}")

    child_process = None


# ---------------------------------------------------------------------------
# 6. LEADER ELECTION PRIMITIVES (DETERMINISTIC LEASE MANAGEMENT)
# ---------------------------------------------------------------------------
def setup_database_indexes():
    try:
        db_collection.create_index(
            [("current_leader.node_id", pymongo.ASCENDING)], background=True
        )
        return True
    except PyMongoError as e:
        logger.error(f"Failed to optimize indexing configuration: {e}")
        return False


def get_normalized_forced_leader(doc):
    forced_leader = doc.get("forced_leader", {}).get("node_alias")
    if forced_leader == "":
        return None
    return forced_leader


def get_cluster_doc_and_now():
    """Fetch the cluster control document alongside MongoDB server UTC time ($$NOW)."""
    fallback_now = datetime.now(timezone.utc)
    try:
        agg_fn = getattr(db_collection, "aggregate", None)
        if callable(agg_fn):
            docs = list(agg_fn([
                {"$match": {"_id": SERVICE_ID}},
                {"$addFields": {"_server_now": "$$NOW"}},
            ]))
            if not docs:
                return None, fallback_now
            doc = docs[0]
            if isinstance(doc, dict):
                server_now = doc.pop("_server_now", None) or fallback_now
                if server_now.tzinfo is None:
                    server_now = server_now.replace(tzinfo=timezone.utc)
                return doc, server_now
    except PyMongoError:
        raise
    except Exception as exc:
        logger.debug(
            f"[CLOCK] Server-time lookup unavailable, falling back to find_one: {exc}"
        )
    doc = db_collection.find_one({"_id": SERVICE_ID})
    return doc, fallback_now


def is_leader_active(doc, now=None):
    current_leader = doc.get("current_leader")
    if not current_leader:
        return False
    if not current_leader.get("node_id") or current_leader.get("status") == "offline":
        return False

    last_heartbeat = current_leader.get("last_heartbeat")
    if not last_heartbeat:
        return False

    try:
        if last_heartbeat.tzinfo is None:
            last_heartbeat = last_heartbeat.replace(tzinfo=timezone.utc)
        ref_now = now or datetime.now(timezone.utc)
        if ref_now.tzinfo is None:
            ref_now = ref_now.replace(tzinfo=timezone.utc)
        return (ref_now - last_heartbeat).total_seconds() < HEARTBEAT_TIMEOUT
    except Exception as e:
        logger.error(f"Error checking leader heartbeat: {e}")
        return False


def is_forced_leader_currently_active(doc, forced_leader_node_alias, now=None):
    if not forced_leader_node_alias:
        return False
    current_leader = doc.get("current_leader", {})
    if current_leader.get("node_alias") != forced_leader_node_alias:
        return False
    return is_leader_active(doc, now=now)


def remove_stale_standby_nodes(doc, now=None):
    standby_nodes = doc.get("standby_nodes", [])
    current_time = now or datetime.now(timezone.utc)
    if current_time.tzinfo is None:
        current_time = current_time.replace(tzinfo=timezone.utc)
    updated_standby_nodes = []

    for node in standby_nodes:
        last_heartbeat = node.get("last_heartbeat")
        if last_heartbeat:
            try:
                if last_heartbeat.tzinfo is None:
                    last_heartbeat = last_heartbeat.replace(tzinfo=timezone.utc)
                if (current_time - last_heartbeat).total_seconds() < HEARTBEAT_TIMEOUT:
                    updated_standby_nodes.append(node)
            except Exception as e:
                logger.error(f"Error checking standby node heartbeat: {e}")

    return updated_standby_nodes


def measure_internet_ping_ms(timeout_sec=PING_TIMEOUT_SEC):
    """Measure TCP round-trip latency (ms) to the first reachable public endpoint."""
    if not ENABLE_PING_TELEMETRY:
        return None
    for host, port in PING_TARGETS:
        sock = None
        try:
            start = time.perf_counter()
            sock = socket.create_connection((host, port), timeout=timeout_sec)
            return round((time.perf_counter() - start) * 1000, 2)
        except OSError:
            continue
        finally:
            if sock is not None:
                try:
                    sock.close()
                except OSError:
                    pass
    return None


def _compute_best_ping_node(current_leader, standby_nodes, now=None):
    """Return the active node (leader or standby) with the lowest internet ping."""
    if not ENABLE_PING_TELEMETRY:
        return None
    ref_now = now or datetime.now(timezone.utc)
    if ref_now.tzinfo is None:
        ref_now = ref_now.replace(tzinfo=timezone.utc)

    candidates = []
    if current_leader and is_leader_active({"current_leader": current_leader}, now=ref_now):
        leader_ping = current_leader.get("internet_ping_ms")
        if isinstance(leader_ping, (int, float)):
            candidates.append({
                "node_alias": current_leader.get("node_alias"),
                "node_id": current_leader.get("node_id"),
                "role": "leader",
                "internet_ping_ms": float(leader_ping),
                "updated_at": ref_now,
            })

    for node in (standby_nodes or []):
        node_ping = node.get("internet_ping_ms")
        if isinstance(node_ping, (int, float)):
            candidates.append({
                "node_alias": node.get("node_alias"),
                "node_id": node.get("node_id"),
                "role": "standby",
                "internet_ping_ms": float(node_ping),
                "updated_at": ref_now,
            })

    if not candidates:
        return None
    return min(candidates, key=lambda item: item["internet_ping_ms"])


# ---------------------------------------------------------------------------
# 7. STANDBY HEARTBEAT MANAGEMENT
# ---------------------------------------------------------------------------
def update_standby_node_heartbeat():
    try:
        doc, current_time = get_cluster_doc_and_now()
        if not doc:
            return

        internet_ping_ms = measure_internet_ping_ms()
        updated_standby_nodes = remove_stale_standby_nodes(doc, now=current_time)

        standby_entry = {
            "node_id": NODE_ID,
            "node_alias": NODE_ALIAS,
            "hostname": HOSTNAME,
            "last_heartbeat": current_time,
            "internet_ping_ms": internet_ping_ms,
            "os": OS_INFO,
            "python_version": PYTHON_VERSION,
        }

        node_found = False
        for i, node in enumerate(updated_standby_nodes):
            if node.get("node_id") == NODE_ID:
                updated_standby_nodes[i] = standby_entry
                node_found = True
                break
        if not node_found:
            updated_standby_nodes.append(standby_entry)

        best_ping_node = _compute_best_ping_node(
            doc.get("current_leader", {}), updated_standby_nodes, now=current_time
        )

        db_collection.update_one(
            {"_id": SERVICE_ID},
            {"$set": {
                "standby_nodes": updated_standby_nodes,
                "best_ping_node": best_ping_node,
            }},
        )
        ping_label = f"{internet_ping_ms}ms" if internet_ping_ms is not None else "N/A"
        logger.debug(f"[STANDBY HEARTBEAT] Updated standby heartbeat (Ping: {ping_label})")
    except Exception as e:
        logger.error(f"Failed to update standby heartbeat: {e}")


def remove_self_from_standby():
    try:
        doc, current_time = get_cluster_doc_and_now()
        if not doc:
            return

        updated_standby_nodes = [
            node for node in remove_stale_standby_nodes(doc, now=current_time)
            if node.get("node_id") != NODE_ID
        ]
        best_ping_node = _compute_best_ping_node(
            doc.get("current_leader", {}), updated_standby_nodes, now=current_time
        )

        db_collection.update_one(
            {"_id": SERVICE_ID},
            {"$set": {
                "standby_nodes": updated_standby_nodes,
                "best_ping_node": best_ping_node,
            }},
        )
        logger.debug("[STANDBY] Removed self from standby nodes")
    except Exception as e:
        logger.error(f"Failed to remove self from standby nodes: {e}")


# ---------------------------------------------------------------------------
# 8. CLUSTER BOOTSTRAP & LEASE RELEASE
# ---------------------------------------------------------------------------
def bootstrap_and_validate_lock():
    try:
        doc = db_collection.find_one({"_id": SERVICE_ID})

        if not doc:
            initial_state = {
                "_id": SERVICE_ID,
                "watchdog_version": WATCHDOG_VERSION,
                "current_leader": {
                    "node_id": None,
                    "node_alias": None,
                    "status": "offline",
                    "last_heartbeat": datetime.fromtimestamp(0, tz=timezone.utc),
                    "hostname": None,
                    "pid": None,
                    "started_at": None,
                    "heartbeat_count": 0,
                    "internet_ping_ms": None,
                    "os": None,
                    "python_version": None,
                    "shutdown_reason": None,
                    "shutdown_at": None,
                },
                "forced_leader": {"node_alias": None},
                "standby_nodes": [],
                "best_ping_node": None,
                "leader_history": [],
                "last_crash": None,
                "statistics": {
                    "leader_changes": 0,
                    "bot_restarts": 0,
                    "forced_takeovers": 0,
                },
                "config_fingerprint": CONFIG_FINGERPRINT,
            }
            try:
                db_collection.insert_one(initial_state)
                doc = initial_state
                logger.info("Successfully bootstrapped the missing cluster control record.")
            except DuplicateKeyError:
                doc = db_collection.find_one({"_id": SERVICE_ID})
        else:
            doc_forced_leader = doc.get("forced_leader", {}).get("node_alias")
            if doc_forced_leader == "":
                logger.info("Normalizing forced_leader from empty string to None")
                db_collection.update_one(
                    {"_id": SERVICE_ID},
                    {"$set": {"forced_leader.node_alias": None}},
                )

            updates = {}
            if "standby_nodes" not in doc:
                updates["standby_nodes"] = []
            if "best_ping_node" not in doc:
                updates["best_ping_node"] = None
            if "leader_history" not in doc:
                updates["leader_history"] = []
            if "last_crash" not in doc:
                updates["last_crash"] = None
            if "statistics" not in doc:
                updates["statistics"] = {
                    "leader_changes": 0,
                    "bot_restarts": 0,
                    "forced_takeovers": 0,
                }
            if "watchdog_version" not in doc:
                updates["watchdog_version"] = WATCHDOG_VERSION
            if "current_leader" in doc:
                if "internet_ping_ms" not in doc.get("current_leader", {}):
                    updates["current_leader.internet_ping_ms"] = None
                if "shutdown_reason" not in doc.get("current_leader", {}):
                    updates["current_leader.shutdown_reason"] = None
                if "shutdown_at" not in doc.get("current_leader", {}):
                    updates["current_leader.shutdown_at"] = None

            if updates:
                db_collection.update_one({"_id": SERVICE_ID}, {"$set": updates})

        if doc and doc.get("config_fingerprint") != CONFIG_FINGERPRINT:
            logger.warning(
                "[CONFIG] Configuration fingerprint mismatch (stored=%s local=%s). "
                "Non-fatal: adopting the local fingerprint and continuing.",
                doc.get("config_fingerprint"),
                CONFIG_FINGERPRINT,
            )
            db_collection.update_one(
                {"_id": SERVICE_ID},
                {"$set": {"config_fingerprint": CONFIG_FINGERPRINT}},
            )

        return True

    except (ConnectionFailure, PyMongoError) as e:
        logger.error(f"Error checking cluster validation status: {e}. Retrying pool in 5s...")
        interruptible_sleep(5)
        return False


def release_leadership(doc=None, reason=None):
    global heartbeat_counter
    try:
        query = {"_id": SERVICE_ID, "current_leader.node_id": NODE_ID}

        if not doc:
            doc, current_time = get_cluster_doc_and_now()
            if doc and doc.get("current_leader", {}).get("node_id") != NODE_ID:
                doc = None
        else:
            current_time = datetime.now(timezone.utc)

        if doc:
            current_leader = doc.get("current_leader", {})
            already_offline = current_leader.get("status") == "offline"
            if not already_offline:
                logger.info("[LEADER STATUS] Stepping down as leader - was previously active node")

            leader_history = list(doc.get("leader_history", []))
            started_at = current_leader.get("started_at")

            if started_at and not already_offline:
                leader_history.append({
                    "node_alias": current_leader.get("node_alias"),
                    "started_at": started_at,
                    "ended_at": current_time,
                })
                if len(leader_history) > MAX_LEADER_HISTORY:
                    leader_history = leader_history[-MAX_LEADER_HISTORY:]

            effective_reason = reason or _pending_shutdown_reason or "unknown"
            active_standby = remove_stale_standby_nodes(doc, now=current_time)
            best_ping_node = _compute_best_ping_node({}, active_standby, now=current_time)

            update = {
                "$set": {
                    "current_leader.status": "offline",
                    "current_leader.started_at": None,
                    "current_leader.pid": None,
                    "current_leader.internet_ping_ms": None,
                    "current_leader.shutdown_reason": effective_reason,
                    "current_leader.shutdown_at": current_time,
                    "best_ping_node": best_ping_node,
                    "leader_history": leader_history,
                }
            }
            res = db_collection.update_one(query, update)
            if res.matched_count > 0:
                logger.info(f"Released leadership lock successfully (reason: '{effective_reason}').")
            else:
                logger.debug("Leadership lock already reassigned before release update.")
        else:
            logger.debug("Release skipped: this node is no longer recorded as current leader.")

        heartbeat_counter = 0
    except Exception as e:
        logger.error(f"Failed to issue clean leadership release: {e}")


def _describe_previous_node(node_alias, shutdown_reason):
    """Human-readable explanation of why the previous leader stopped."""
    if not node_alias:
        return "No previous leader — first node to claim leadership."
    reason_map = {
        "clean_shutdown": "was shut down cleanly (SIGINT/SIGTERM — normal stop or Ctrl+C).",
        "os_shutdown": "was stopped by the OS (system shutdown, logoff, or console close event).",
        "crash_limit_exceeded": "stepped down after breaching the local bot restart limit.",
        "administrative_override": "stepped down due to a forced leader override.",
        "heartbeat_lost": "stopped sending heartbeats — likely sudden power loss, crash, or network outage.",
        "unknown": "stopped for an unknown reason.",
    }
    detail = reason_map.get(shutdown_reason or "unknown", f"stopped (reason: {shutdown_reason}).")
    return f"Previous node '{node_alias}' {detail}"


# ---------------------------------------------------------------------------
# 9. LEADERSHIP CLAIM / MAINTENANCE
# ---------------------------------------------------------------------------
def _execute_leadership_claim(
    doc,
    current_time,
    takeover_reason,
    is_this_node_active_leader,
    is_forced_claim=False,
):
    """Apply an atomic lease claim/renewal in MongoDB for forced or normal election."""
    global heartbeat_counter, db_disconnect_tracker, is_running

    current_leader = doc.get("current_leader", {})
    previous_leader_alias = current_leader.get("node_alias")
    was_this_node_leader_before = is_this_node_active_leader

    if not was_this_node_leader_before:
        doc_fp = doc.get("config_fingerprint")
        if doc_fp and doc_fp != CONFIG_FINGERPRINT:
            logger.warning(
                "[CONFIG] Configuration fingerprint mismatch on takeover (stored=%s local=%s). "
                "Non-fatal: proceeding with leadership takeover.",
                doc_fp,
                CONFIG_FINGERPRINT,
            )

        if is_forced_claim:
            logger.info("[LEADER STATUS] This is the forced leader! Attempting to take over leadership...")
            if previous_leader_alias and previous_leader_alias != NODE_ALIAS:
                logger.warning(f"[LEADER STATUS] Taking over from previous leader: {previous_leader_alias}")
        else:
            logger.warning(
                f"[LEADER STATUS] Previous leader {previous_leader_alias if previous_leader_alias else 'No leader'} - claiming leadership"
            )

    leader_history = list(doc.get("leader_history", []))
    if (
        not was_this_node_leader_before
        and previous_leader_alias
        and current_leader.get("status") != "offline"
        and current_leader.get("started_at")
    ):
        leader_history.append({
            "node_alias": previous_leader_alias,
            "started_at": current_leader.get("started_at"),
            "ended_at": current_time,
        })
        if len(leader_history) > MAX_LEADER_HISTORY:
            leader_history = leader_history[-MAX_LEADER_HISTORY:]

    if was_this_node_leader_before:
        heartbeat_counter += 1
    else:
        heartbeat_counter = 1

    stats = dict(doc.get("statistics") or {"leader_changes": 0, "bot_restarts": 0, "forced_takeovers": 0})
    if not was_this_node_leader_before:
        stats["leader_changes"] = stats.get("leader_changes", 0) + 1
        if is_forced_claim:
            stats["forced_takeovers"] = stats.get("forced_takeovers", 0) + 1

    # Capture the reason locally without mutating the live doc before the CAS.
    prev_shutdown_reason = current_leader.get("shutdown_reason") if not was_this_node_leader_before else None
    if not was_this_node_leader_before and previous_leader_alias and not prev_shutdown_reason:
        prev_shutdown_reason = "heartbeat_lost"

    if is_forced_claim:
        filter_query = {"_id": SERVICE_ID}
    else:
        filter_query = {
            "_id": SERVICE_ID,
            "$expr": {
                "$or": [
                    {"$eq": ["$current_leader.node_id", NODE_ID]},
                    {"$eq": ["$current_leader.node_id", None]},
                    {"$eq": ["$current_leader.status", "offline"]},
                    {"$eq": ["$current_leader.last_heartbeat", None]},
                    {"$gt": [
                        "$$NOW",
                        {"$add": ["$current_leader.last_heartbeat", HEARTBEAT_TIMEOUT * 1000]},
                    ]},
                ]
            },
        }

    active_pid = child_process.pid if (child_process and child_process.poll() is None) else None
    internet_ping_ms = measure_internet_ping_ms()
    active_standby = [
        node for node in remove_stale_standby_nodes(doc, now=current_time)
        if node.get("node_id") != NODE_ID
    ]
    best_ping_node = _compute_best_ping_node(
        {
            "node_id": NODE_ID,
            "node_alias": NODE_ALIAS,
            "status": "active",
            "last_heartbeat": current_time,
            "internet_ping_ms": internet_ping_ms,
        },
        active_standby,
        now=current_time,
    )
    update_modifier = {
        "$set": {
            "current_leader.node_id": NODE_ID,
            "current_leader.node_alias": NODE_ALIAS,
            "current_leader.status": "active",
            "current_leader.hostname": HOSTNAME,
            "current_leader.os": OS_INFO,
            "current_leader.python_version": PYTHON_VERSION,
            "current_leader.heartbeat_count": heartbeat_counter,
            "current_leader.pid": active_pid,
            "current_leader.internet_ping_ms": internet_ping_ms,
            "current_leader.shutdown_reason": None,
            "current_leader.shutdown_at": None,
            "best_ping_node": best_ping_node,
            "leader_history": leader_history,
            "statistics": stats,
            "watchdog_version": WATCHDOG_VERSION,
            "config_fingerprint": CONFIG_FINGERPRINT,
        },
        "$currentDate": {"current_leader.last_heartbeat": True},
    }

    if not was_this_node_leader_before:
        update_modifier["$set"]["current_leader.started_at"] = current_time

    result = db_collection.find_one_and_update(
        filter_query,
        update_modifier,
        upsert=False,
        return_document=pymongo.ReturnDocument.AFTER,
    )

    became_leader = bool(result and result.get("current_leader", {}).get("node_id") == NODE_ID)
    if became_leader and not was_this_node_leader_before:
        logger.info(f"🎉 [TAKEOVER COMPLETE!] Took over as leader at {format_utc(current_time)}")
        logger.info("📋 [TAKEOVER DETAILS]:")
        logger.info(f"   • Previous node : {previous_leader_alias if previous_leader_alias else 'None'}")
        logger.info(f"   • Previous node status: {_describe_previous_node(previous_leader_alias, prev_shutdown_reason)}")
        logger.info(f"   • Reason        : {takeover_reason}")

    db_disconnect_tracker = None
    return became_leader


def try_acquire_or_maintain_leadership(force_check_only=False):
    global db_disconnect_tracker

    try:
        doc, current_time = get_cluster_doc_and_now()
        if not doc:
            return False

        forced_leader = get_normalized_forced_leader(doc)
        this_node_is_forced_leader = (forced_leader == NODE_ALIAS)

        current_leader = doc.get("current_leader", {})
        current_leader_node_alias = current_leader.get("node_alias")
        is_this_node_current_leader = (current_leader.get("node_id") == NODE_ID)
        is_this_node_active_leader = is_this_node_current_leader and current_leader.get("status") != "offline"
        is_current_leader_active = is_leader_active(doc, now=current_time)

        standby_nodes_count = len(doc.get("standby_nodes", []))

        status_changed = False
        if last_logged_status["leader"] != current_leader_node_alias:
            last_logged_status["leader"] = current_leader_node_alias
            status_changed = True
        if last_logged_status["forced_leader"] != forced_leader:
            last_logged_status["forced_leader"] = forced_leader
            status_changed = True
        if last_logged_status["standby_count"] != standby_nodes_count:
            last_logged_status["standby_count"] = standby_nodes_count
            status_changed = True

        if status_changed:
            logger.info(f"[LEADER STATUS] Forced leader: '{forced_leader}', This node is forced leader: {this_node_is_forced_leader}")
            logger.info(f"[LEADER STATUS] Current leader: '{current_leader_node_alias}', Active: {is_current_leader_active}")
            logger.info(f"[LEADER STATUS] Standby nodes: {standby_nodes_count}")
            logger.info(f"[LEADER STATUS] This node: '{NODE_ALIAS}'")

        if force_check_only:
            db_disconnect_tracker = None
            if is_this_node_active_leader:
                if forced_leader and not this_node_is_forced_leader:
                    if is_forced_leader_currently_active(doc, forced_leader, now=current_time):
                        logger.warning(
                            f"[LEADER STATUS] Administrative override active! Forced leader '{forced_leader}' is active. Stepping down."
                        )
                        return False
                return True
            return False

        if this_node_is_forced_leader:
            return _execute_leadership_claim(
                doc=doc,
                current_time=current_time,
                takeover_reason="This node is the configured forced leader",
                is_this_node_active_leader=is_this_node_active_leader,
                is_forced_claim=True,
            )

        if forced_leader:
            if is_forced_leader_currently_active(doc, forced_leader, now=current_time):
                if last_logged_status["status"] != "waiting_for_fl":
                    logger.info(f"[LEADER STATUS] Waiting for forced leader '{forced_leader}' - it's currently active")
                    last_logged_status["status"] = "waiting_for_fl"
                return False
            if last_logged_status["status"] != "fl_offline":
                logger.warning(f"[LEADER STATUS] Forced leader '{forced_leader}' is offline! Any node can take over!")
                last_logged_status["status"] = "fl_offline"

        if is_current_leader_active and not is_this_node_active_leader:
            return False

        fl_prefix = f"Forced leader {forced_leader} is offline" if forced_leader else ""
        if is_this_node_active_leader:
            takeover_reason = "Continuing as current leader" + (f" ({fl_prefix.lower()})" if fl_prefix else "")
        elif not current_leader_node_alias or current_leader_node_alias == NODE_ALIAS:
            takeover_reason = f"{fl_prefix}, no active leader, claiming leadership" if fl_prefix else "No active leader, claiming leadership"
        elif current_leader.get("status") == "offline":
            base = f"Previous leader {current_leader_node_alias} stepped down ({current_leader.get('shutdown_reason') or 'offline'})"
            takeover_reason = f"{fl_prefix}! {base}" if fl_prefix else base
        else:
            last_heartbeat = current_leader.get("last_heartbeat")
            if last_heartbeat:
                try:
                    if last_heartbeat.tzinfo is None:
                        last_heartbeat = last_heartbeat.replace(tzinfo=timezone.utc)
                    base = f"Previous leader {current_leader_node_alias} heartbeat expired (last heartbeat: {format_utc(last_heartbeat)})"
                except Exception:
                    base = f"Previous leader {current_leader_node_alias} heartbeat unreadable"
            else:
                base = f"Previous leader {current_leader_node_alias} has no heartbeat"
            takeover_reason = f"{fl_prefix}! {base}" if fl_prefix else base

        return _execute_leadership_claim(
            doc=doc,
            current_time=current_time,
            takeover_reason=takeover_reason,
            is_this_node_active_leader=is_this_node_active_leader,
            is_forced_claim=False,
        )

    except (ConnectionFailure, PyMongoError) as e:
        logger.error(f"Database network communication fault: {e}")
        if db_disconnect_tracker is None:
            db_disconnect_tracker = time.time()
        if (time.time() - db_disconnect_tracker) > MAX_NETWORK_GRACE_S:
            logger.critical(f"🚨 CIRCUIT BREAKER TRIPPED! DB offline >{MAX_NETWORK_GRACE_S}s. Dropping lease.")
            return False
        return True


# ---------------------------------------------------------------------------
# 10. RUNTIME MAIN LOOP
# ---------------------------------------------------------------------------
def main():
    global child_process, is_running

    print("======================================================================", flush=True)
    print(f"🔥 HA PROCESS WATCHDOG ACTIVE | Mode: {LAUNCH_MODE}", flush=True)
    print(f"Service ID : {SERVICE_ID}", flush=True)
    print(f"NODE ALIAS : {NODE_ALIAS}", flush=True)
    print(f"Vector     : {final_exec_args}", flush=True)
    print(f"Version    : {WATCHDOG_VERSION}", flush=True)
    print("======================================================================\n", flush=True)

    is_leader = False
    try:
        logger.info(f"[STARTUP] Waiting {startup_delay:.2f}s before starting (randomized startup delay)")
        interruptible_sleep(startup_delay)
        if not is_running:
            return

        if not setup_database_indexes() or not bootstrap_and_validate_lock():
            return

        local_failures = 0
        last_heartbeat_time = 0
        last_standby_heartbeat_time = 0
        last_lease_check_time = 0
        reacquire_cooldown_until = 0

        while is_running:
            try:
                # --- STANDBY MONITORING LAYER ---
                if not is_leader:
                    if last_logged_status["status"] != "standby":
                        logger.info("[STATUS] This node is standby, checking for leadership...")
                        last_logged_status["status"] = "standby"

                    current_time = time.time()
                    if current_time - last_standby_heartbeat_time >= HEARTBEAT_INTERVAL:
                        update_standby_node_heartbeat()
                        last_standby_heartbeat_time = current_time

                    if current_time < reacquire_cooldown_until:
                        interruptible_sleep(CHECK_INTERVAL)
                        continue

                    if not try_acquire_or_maintain_leadership():
                        interruptible_sleep(CHECK_INTERVAL)
                        continue

                    remove_self_from_standby()
                    is_leader = True
                    local_failures = 0
                    last_lease_check_time = time.time()

                # --- ACTIVE SUPERVISOR LAYER ---
                if is_leader:
                    if child_process is None or child_process.poll() is not None:
                        if child_process and child_process.poll() is not None:
                            exit_code = child_process.poll()
                            local_failures += 1
                            logger.warning(
                                f"[BOT STATUS] Bot process crashed (Exit code: {exit_code}). "
                                f"Failures: {local_failures}/{LOCAL_RETRY_LIMIT}"
                            )

                            try:
                                crash_time = datetime.now(timezone.utc)
                                stats = db_collection.find_one({"_id": SERVICE_ID}, {"statistics": 1})
                                if stats:
                                    stats = stats.get("statistics", {"leader_changes": 0, "bot_restarts": 0, "forced_takeovers": 0})
                                    stats["bot_restarts"] = stats.get("bot_restarts", 0) + 1
                                    db_collection.update_one(
                                        {"_id": SERVICE_ID},
                                        {"$set": {
                                            "last_crash": {
                                                "exit_code": exit_code,
                                                "timestamp": crash_time,
                                                "node_alias": NODE_ALIAS,
                                            },
                                            "statistics": stats,
                                        }},
                                    )
                            except Exception as e:
                                logger.error(f"Failed to update last crash info: {e}")

                            child_process = None

                            if local_failures >= LOCAL_RETRY_LIMIT:
                                logger.critical("[BOT STATUS] Local recovery limit breached. Relinquishing leadership lock.")
                                terminate_child()
                                release_leadership(reason="crash_limit_exceeded")
                                is_leader = False
                                last_standby_heartbeat_time = 0
                                reacquire_cooldown_until = time.time() + max(CHECK_INTERVAL * 3, HEARTBEAT_INTERVAL)
                                last_logged_status["status"] = None
                                interruptible_sleep(CHECK_INTERVAL)
                                continue

                        if not try_acquire_or_maintain_leadership():
                            logger.warning("[LEADER STATUS] Split-brain caught during crash recovery phase. Reverting to standby.")
                            is_leader = False
                            last_standby_heartbeat_time = 0
                            last_logged_status["status"] = None
                            continue

                        logger.info(f"[BOT STATUS] Starting bot process with: {final_exec_args}")
                        try:
                            if IS_WINDOWS:
                                child_process = subprocess.Popen(
                                    final_exec_args, cwd=PROJECT_PATH,
                                    creationflags=subprocess.CREATE_NEW_PROCESS_GROUP,
                                )
                            else:
                                child_process = subprocess.Popen(
                                    final_exec_args, cwd=PROJECT_PATH, start_new_session=True
                                )

                            interruptible_sleep(STARTUP_GRACE_PERIOD, proc=child_process)
                            if not is_running:
                                continue
                            if child_process.poll() is not None:
                                logger.error("[BOT STATUS] Bot process died during startup grace window.")
                                continue

                            if try_acquire_or_maintain_leadership():
                                now_ts = time.time()
                                last_heartbeat_time = now_ts
                                last_lease_check_time = now_ts
                                logger.info("[BOT STATUS] Bot passed initial checks. Heartbeat tracking active.")
                            else:
                                logger.critical("[LEADER STATUS] Failed to retain lock during verification. Stopping bot.")
                                terminate_child()
                                is_leader = False
                                last_standby_heartbeat_time = 0
                                last_logged_status["status"] = None
                                continue
                        except Exception as e:
                            logger.error(f"[BOT STATUS] System failure attempting to start bot: {e}")
                            child_process = None
                            interruptible_sleep(CHECK_INTERVAL)
                            continue

                    # --- STEADY-STATE RUNTIME OPERATION ---
                    current_time = time.time()

                    if current_time - last_heartbeat_time >= HEARTBEAT_INTERVAL:
                        if child_process.poll() is None:
                            if try_acquire_or_maintain_leadership():
                                logger.debug(f"[HEARTBEAT] Heartbeat logged successfully (Count: {heartbeat_counter})")
                                now_ts = time.time()
                                last_heartbeat_time = now_ts
                                last_lease_check_time = now_ts
                                local_failures = 0
                            else:
                                logger.critical("[LEADER STATUS] LEASE LOST! Lock overridden during heartbeat update. Stopping bot.")
                                terminate_child()
                                if db_disconnect_tracker is None:
                                    release_leadership(reason="administrative_override")
                                is_leader = False
                                last_standby_heartbeat_time = 0
                                last_logged_status["status"] = None
                                continue
                        else:
                            logger.warning("[BOT STATUS] Bot process died inside scheduled pulse window.")
                    elif current_time - last_lease_check_time >= CHECK_INTERVAL:
                        last_lease_check_time = current_time
                        if not try_acquire_or_maintain_leadership(force_check_only=True):
                            logger.critical("[LEADER STATUS] STEPDOWN TRIGGERED! Node identity overtaken or manual override active. Stopping bot.")
                            terminate_child()
                            if db_disconnect_tracker is None:
                                release_leadership(reason="administrative_override")
                            is_leader = False
                            last_standby_heartbeat_time = 0
                            last_logged_status["status"] = None
                            continue

                    interruptible_sleep(1, proc=child_process)

            except PyMongoError as e:
                logger.error(f"[DATABASE] Database infrastructure connectivity issue: {e}. Re-verifying pool...")
                interruptible_sleep(2)
            except Exception as e:
                logger.error(f"[SYSTEM] Unhandled exception in runtime supervisor loop: {e}")
                interruptible_sleep(2)
    finally:
        terminate_child()
        if is_leader:
            release_leadership(reason=_pending_shutdown_reason or "clean_shutdown")
        else:
            remove_self_from_standby()
        _cleanup_done_event.set()
        logger.info("[STATUS] Watchdog cleanup executed cleanly. Shutting down wrapper.")


if __name__ == "__main__":
    main()
