// src/plugins/python/pyodideBootstrap.ts
export const GATEWAY_PYODIDE_BOOTSTRAP = String.raw`
import asyncio
import contextvars
import gc
import importlib
import inspect
import json
import logging
import os
import shutil
import socket
import sys
import threading
import time
import traceback
import types
import zipfile

_CURRENT_BOT_KEY = contextvars.ContextVar("_CURRENT_BOT_KEY", default="")
_CURRENT_RUN_ID = contextvars.ContextVar("_CURRENT_RUN_ID", default="")

if hasattr(socket, "getaddrinfo"):
    _orig_getaddrinfo = socket.getaddrinfo

    def _patched_getaddrinfo(host, port, family=0, type=0, proto=0, flags=0):
        if hasattr(socket, "AI_ADDRCONFIG"):
            flags = flags & ~socket.AI_ADDRCONFIG
        return _orig_getaddrinfo(host, port, family, type, proto, flags)

    socket.getaddrinfo = _patched_getaddrinfo

try:
    import ssl as _ssl_check
    _ssl_check.create_default_context()
except Exception:
    _ssl_mod = sys.modules.get("ssl") or types.ModuleType("ssl")

    class _WasmSSLContext:
        def load_verify_locations(self, *args, **kwargs):
            pass

        def set_ciphers(self, *args, **kwargs):
            pass

        def set_alpn_protocols(self, *args, **kwargs):
            pass

    _ssl_mod.SSLContext = getattr(_ssl_mod, "SSLContext", _WasmSSLContext)
    _ssl_mod.create_default_context = lambda *args, **kwargs: _WasmSSLContext()
    sys.modules["ssl"] = _ssl_mod

# Совместимость с Python 3.13 (PEP 594): audioop, imghdr, sndhdr, aifc, chunk
_AUDIOOP_SHIM_CODE = (
    "class error(Exception): pass\n"
    "def mul(fragment, width, factor): return fragment\n"
    "def add(fragment1, fragment2, width): return fragment1\n"
    "def bias(fragment, width, bias): return fragment\n"
    "def lin2lin(fragment, width, newwidth): return fragment\n"
    "def ratecv(fragment, width, nchannels, inrate, outrate, state, weightA=1, weightB=0): return (fragment, state)\n"
    "def tomono(fragment, width, lfactor, rfactor): return fragment\n"
    "def tostereo(fragment, width, lfactor, rfactor): return fragment\n"
    "def rms(fragment, width): return 0\n"
    "def max(fragment, width): return 0\n"
    "def avg(fragment, width): return 0\n"
    "def minmax(fragment, width): return (0, 0)\n"
)

try:
    import audioop as _audioop_check
except Exception:
    _audioop_mod = types.ModuleType("audioop")
    _audioop_mod.__molo_shim__ = True
    exec(_AUDIOOP_SHIM_CODE, _audioop_mod.__dict__)
    sys.modules["audioop"] = _audioop_mod

for _legacy_mod_name in ("imghdr", "sndhdr", "aifc", "chunk"):
    try:
        importlib.import_module(_legacy_mod_name)
    except Exception:
        _m = types.ModuleType(_legacy_mod_name)
        _m.__molo_shim__ = True
        if _legacy_mod_name == "imghdr":
            _m.what = lambda file, h=None: None
        elif _legacy_mod_name == "sndhdr":
            _m.what = lambda filename: None
            _m.whathdr = lambda filename: None
        sys.modules[_legacy_mod_name] = _m

_orig_thread_start = threading.Thread.start


def _start_async_keepalive_task(handler_obj):
    loop = getattr(getattr(handler_obj, "ws", None), "loop", None)
    if loop is None:
        try:
            loop = asyncio.get_running_loop()
        except Exception:
            return False

    bkey = ""
    rid = ""
    try:
        bkey = _CURRENT_BOT_KEY.get("")
        rid = _CURRENT_RUN_ID.get("")
    except Exception:
        pass

    stop_ev = getattr(handler_obj, "_stop_ev", None)

    async def _keepalive_loop():
        if bkey:
            _CURRENT_BOT_KEY.set(bkey)
        if rid:
            _CURRENT_RUN_ID.set(rid)
        interval = float(getattr(handler_obj, "interval", 41.25) or 41.25)
        hb_timeout = float(getattr(handler_obj, "heartbeat_timeout", 60.0) or 60.0)
        ws = getattr(handler_obj, "ws", None)
        try:
            while not (stop_ev and stop_ev.is_set()):
                if bkey and rid and _ACTIVE_RUN_IDS.get(bkey) != rid:
                    break
                if ws is None:
                    break
                elapsed = 0.0
                while elapsed < interval and not (stop_ev and stop_ev.is_set()):
                    if bkey and rid and _ACTIVE_RUN_IDS.get(bkey) != rid:
                        return
                    step = min(1.0, interval - elapsed)
                    await asyncio.sleep(step)
                    elapsed += step
                if stop_ev and stop_ev.is_set():
                    break

                last_recv = getattr(handler_obj, "_last_recv", 0.0)
                if last_recv and (last_recv + hb_timeout) < time.perf_counter():
                    if bkey:
                        _emit_log(bkey, "WARN: Discord Gateway heartbeat ACK timeout — переподключение...")
                    try:
                        await ws.close(4000)
                    except Exception:
                        pass
                    break

                data = handler_obj.get_payload()
                try:
                    await asyncio.wait_for(ws.send_heartbeat(data), timeout=min(hb_timeout, 30.0))
                    handler_obj._last_send = time.perf_counter()
                except asyncio.CancelledError:
                    raise
                except Exception as hb_err:
                    if bkey:
                        _emit_log(bkey, f"WARN: Ошибка heartbeat Discord: {hb_err}")
                    try:
                        await ws.close(4000)
                    except Exception:
                        pass
                    break
        except asyncio.CancelledError:
            pass

    task = loop.create_task(_keepalive_loop())
    handler_obj._wasm_task = task

    def _async_stop():
        if stop_ev is not None:
            try:
                stop_ev.set()
            except Exception:
                pass
        if not task.done():
            task.cancel()

    handler_obj.stop = _async_stop
    handler_obj.is_alive = lambda: not task.done()
    return True


def _patched_thread_start(self):
    try:
        return _orig_thread_start(self)
    except RuntimeError as err:
        if "can't start new thread" not in str(err):
            raise
        if hasattr(self, "_stop_ev") and hasattr(self, "ws") and hasattr(self, "get_payload"):
            if _start_async_keepalive_task(self):
                return None
        bkey = ""
        try:
            bkey = _CURRENT_BOT_KEY.get("")
        except Exception:
            pass
        if bkey:
            _emit_log(bkey, f"WARN: Поток {type(self).__name__} пропущен в WASM ({err})")
        return None


threading.Thread.start = _patched_thread_start

GATEWAY_SITE_DIR = "/home/pyodide/gateway_site"
_BOT_TASKS = {}
_BOT_WATCHDOGS = {}
_ACTIVE_RUN_IDS = {}
_BOT_SYS_PATHS = {}
_BOT_ENTERPRISES = {}
_BOT_ENVS = {}


class _ScopedEnviron:
    """Изолирует .env переменные каждого запущенного в Pyodide бота по _CURRENT_BOT_KEY."""

    def __init__(self, base):
        self._base = base

    def _bot_env(self):
        bkey = _CURRENT_BOT_KEY.get("")
        return _BOT_ENVS.get(bkey) if bkey else None

    def get(self, key, default=None):
        be = self._bot_env()
        if be is not None and key in be:
            return be[key]
        return self._base.get(key, default)

    def __getitem__(self, key):
        be = self._bot_env()
        if be is not None and key in be:
            return be[key]
        return self._base[key]

    def __setitem__(self, key, value):
        bkey = _CURRENT_BOT_KEY.get("")
        if bkey and not str(key).startswith("MOLO_"):
            _BOT_ENVS.setdefault(bkey, {})[str(key)] = str(value)
        else:
            self._base[key] = value

    def __delitem__(self, key):
        be = self._bot_env()
        if be is not None and key in be:
            del be[key]
            return
        del self._base[key]

    def __contains__(self, key):
        be = self._bot_env()
        if be is not None and key in be:
            return True
        return key in self._base

    def __iter__(self):
        be = self._bot_env()
        if be:
            merged = dict(self._base)
            merged.update(be)
            return iter(merged)
        return iter(self._base)

    def __len__(self):
        be = self._bot_env()
        if be:
            return len(set(self._base.keys()) | set(be.keys()))
        return len(self._base)

    def keys(self):
        return list(iter(self))

    def items(self):
        return [(k, self[k]) for k in self]

    def values(self):
        return [self[k] for k in self]

    def setdefault(self, key, default=None):
        if key in self:
            return self[key]
        self[key] = default
        return default

    def update(self, *args, **kwargs):
        for k, v in dict(*args, **kwargs).items():
            self[k] = v

    def pop(self, key, *args):
        be = self._bot_env()
        if be is not None and key in be:
            return be.pop(key)
        return self._base.pop(key, *args)

    def copy(self):
        merged = dict(self._base)
        be = self._bot_env()
        if be:
            merged.update(be)
        return merged

    def __getattr__(self, name):
        return getattr(self._base, name)


os.environ = _ScopedEnviron(os.environ)
os.getenv = lambda key, default=None: os.environ.get(key, default)


def _emit_log(bot_key, text):
    fn = getattr(sys.modules.get("__main__"), "gateway_bot_log", None)
    if fn and text:
        try:
            fn(str(bot_key), str(text))
        except Exception:
            pass


class _ScopedBotStream:
    def __init__(self, fallback_stream, is_err=False):
        self._fallback = fallback_stream
        self._is_err = is_err
        self._buf = {}

    def write(self, data):
        if not data:
            return 0
        text = str(data)
        bkey = ""
        try:
            bkey = _CURRENT_BOT_KEY.get("")
        except Exception:
            pass
        if not bkey and len(_ACTIVE_RUN_IDS) == 1:
            bkey = next(iter(_ACTIVE_RUN_IDS.keys()), "")
        if not bkey:
            if self._fallback:
                try:
                    return self._fallback.write(text)
                except Exception:
                    pass
            return len(text)

        combined = self._buf.get(bkey, "") + text
        lines = combined.split("\n")
        self._buf[bkey] = lines.pop()
        for line in lines:
            clean = line.rstrip("\r")
            if clean:
                prefix = "STDERR: " if self._is_err and not clean.startswith(("ERROR", "Traceback", "  File ")) else ""
                _emit_log(bkey, prefix + clean)
        return len(text)

    def flush(self):
        for bkey, tail in list(self._buf.items()):
            if tail.strip():
                _emit_log(bkey, tail.rstrip("\r"))
            self._buf.pop(bkey, None)
        if self._fallback:
            try:
                self._fallback.flush()
            except Exception:
                pass


if not isinstance(sys.stdout, _ScopedBotStream):
    sys.stdout = _ScopedBotStream(sys.stdout, is_err=False)
if not isinstance(sys.stderr, _ScopedBotStream):
    sys.stderr = _ScopedBotStream(sys.stderr, is_err=True)


class _BotLogHandler(logging.Handler):
    def emit(self, record):
        msg = self.format(record)
        bkey = ""
        try:
            bkey = _CURRENT_BOT_KEY.get("")
        except Exception:
            pass
        if bkey:
            _emit_log(bkey, msg)
        elif len(_ACTIVE_RUN_IDS) == 1:
            _emit_log(next(iter(_ACTIVE_RUN_IDS.keys())), msg)


def _get_alive_pyodide_bots():
    alive = []
    for k, t in list(_BOT_TASKS.items()):
        if t is not None and not t.done():
            alive.append(k)
    return json.dumps(alive)


def _trim_pyodide_memory():
    cleaned = 0
    try:
        now = time.time()
        if os.path.isdir("/tmp"):
            for name in os.listdir("/tmp"):
                if name.endswith((".whl", ".zip")):
                    fp = os.path.join("/tmp", name)
                    try:
                        if os.path.isfile(fp) and (now - os.path.getmtime(fp)) > 60:
                            os.unlink(fp)
                            cleaned += 1
                    except Exception:
                        pass
    except Exception:
        pass
    collected = gc.collect()
    return json.dumps({"cleanedFiles": cleaned, "collected": collected})


def _setup_gateway_base(molodb_code, aiohttp_code):
    aiohttp_dir = os.path.join(GATEWAY_SITE_DIR, "aiohttp")
    os.makedirs(aiohttp_dir, exist_ok=True)

    dotenv_shim = (
        "def load_dotenv(*args, **kwargs):\n"
        "    return True\n"
        "def dotenv_values(*args, **kwargs):\n"
        "    return {}\n"
    )

    files_to_write = {
        os.path.join(GATEWAY_SITE_DIR, "moloflow_db.py"): molodb_code,
        os.path.join(GATEWAY_SITE_DIR, "dotenv.py"): dotenv_shim,
        os.path.join(aiohttp_dir, "__init__.py"): aiohttp_code,
        os.path.join(aiohttp_dir, "hdrs.py"): (
            "from aiohttp import USER_AGENT\n"
            "METH_ANY = '*'\n"
            "METH_CONNECT = 'CONNECT'\n"
            "METH_HEAD = 'HEAD'\n"
            "METH_GET = 'GET'\n"
            "METH_DELETE = 'DELETE'\n"
            "METH_OPTIONS = 'OPTIONS'\n"
            "METH_PATCH = 'PATCH'\n"
            "METH_POST = 'POST'\n"
            "METH_PUT = 'PUT'\n"
            "METH_TRACE = 'TRACE'\n"
            "AUTHORIZATION = 'Authorization'\n"
            "CONTENT_TYPE = 'Content-Type'\n"
            "CONTENT_LENGTH = 'Content-Length'\n"
            "ACCEPT = 'Accept'\n"
            "ACCEPT_ENCODING = 'Accept-Encoding'\n"
            "HOST = 'Host'\n"
            "LOCATION = 'Location'\n"
            "TRANSFER_ENCODING = 'Transfer-Encoding'\n"
        ),
        os.path.join(aiohttp_dir, "http.py"): (
            "from aiohttp import SERVER_SOFTWARE, WSMsgType, WSMessage, WSCloseCode, HttpVersion, HttpVersion10, HttpVersion11\n"
        ),
        os.path.join(aiohttp_dir, "http_websocket.py"): (
            "from aiohttp import WSMsgType, WSMessage, WSCloseCode\n"
        ),
        os.path.join(aiohttp_dir, "client_exceptions.py"): (
            "from aiohttp import (\n"
            "    ClientError, ClientConnectionError, ClientOSError, ClientConnectorError,\n"
            "    ClientConnectorCertificateError, ClientConnectorSSLError, ClientProxyConnectionError,\n"
            "    ClientHttpProxyError, ClientPayloadError, ServerConnectionError, ServerDisconnectedError,\n"
            "    ServerTimeoutError, ConnectionTimeoutError, SocketTimeoutError, ServerFingerprintMismatch,\n"
            "    ClientResponseError, ContentTypeError, WSServerHandshakeError, InvalidURL,\n"
            "    InvalidUrlClientError, NonHttpUrlClientError, RedirectClientError, TooManyRedirects,\n"
            ")\n"
        ),
        os.path.join(aiohttp_dir, "formdata.py"): "from aiohttp import FormData\n",
        os.path.join(aiohttp_dir, "helpers.py"): "from aiohttp import BasicAuth\n",
        os.path.join(aiohttp_dir, "client.py"): (
            "from aiohttp import (\n"
            "    ClientSession, ClientResponse, ClientTimeout, ClientWSTimeout,\n"
            "    ClientWebSocketResponse, request, RequestInfo, Fingerprint, _RequestContextManager,\n"
            ")\n"
        ),
        os.path.join(aiohttp_dir, "connector.py"): (
            "from aiohttp import BaseConnector, TCPConnector, UnixConnector, NamedPipeConnector\n"
        ),
        os.path.join(aiohttp_dir, "abc.py"): (
            "from aiohttp import AbstractCookieJar, AbstractResolver\n"
            "class Application:\n"
            "    pass\n"
        ),
        os.path.join(aiohttp_dir, "cookiejar.py"): "from aiohttp import CookieJar, DummyCookieJar\n",
        os.path.join(aiohttp_dir, "resolver.py"): (
            "from aiohttp import AbstractResolver, DefaultResolver, AsyncResolver, ThreadedResolver\n"
        ),
        os.path.join(aiohttp_dir, "tracing.py"): "from aiohttp import TraceConfig\n",
        os.path.join(aiohttp_dir, "typedefs.py"): (
            "from aiohttp import StrOrURL, LooseHeaders, LooseCookies\n"
        ),
        os.path.join(aiohttp_dir, "payload.py"): (
            "from aiohttp import Payload, BytesPayload, BytesIOPayload, StringPayload, JsonPayload, AsyncIterablePayload\n"
        ),
        os.path.join(aiohttp_dir, "web.py"): (
            "class Application:\n    pass\n"
            "class Request:\n    pass\n"
            "class Response:\n    pass\n"
            "class StreamResponse:\n    pass\n"
            "class WebSocketResponse:\n    pass\n"
            "class HTTPException(Exception):\n    pass\n"
        ),
    }

    if getattr(sys.modules.get("audioop"), "__molo_shim__", False):
        files_to_write[os.path.join(GATEWAY_SITE_DIR, "audioop.py")] = _AUDIOOP_SHIM_CODE

    for file_path, content in files_to_write.items():
        with open(file_path, "w", encoding="utf-8") as fh:
            fh.write(content)

    while GATEWAY_SITE_DIR in sys.path:
        sys.path.remove(GATEWAY_SITE_DIR)
    sys.path.insert(0, GATEWAY_SITE_DIR)


def _cleanup_bot_sys_path(bot_key):
    prev_paths = _BOT_SYS_PATHS.pop(bot_key, [])
    for p in prev_paths:
        while p in sys.path:
            sys.path.remove(p)


async def _stop_bot_task_async(bot_key):
    _ACTIVE_RUN_IDS.pop(bot_key, None)

    to_cancel = set()
    for task_map in (_BOT_WATCHDOGS, _BOT_TASKS):
        task = task_map.pop(bot_key, None)
        if task and not task.done():
            to_cancel.add(task)

    try:
        me = asyncio.current_task()
        for t in list(asyncio.all_tasks()):
            if t is me or t.done():
                continue
            try:
                t_ctx = t.get_context()
                if t_ctx.get(_CURRENT_BOT_KEY, "") == bot_key:
                    to_cancel.add(t)
            except Exception:
                pass
    except Exception:
        pass

    for t in to_cancel:
        try:
            t.cancel()
        except Exception:
            pass

    if to_cancel:
        try:
            await asyncio.wait(to_cancel, timeout=2.5)
        except BaseException:
            pass

    _BOT_ENTERPRISES.pop(bot_key, None)
    _BOT_ENVS.pop(bot_key, None)
    _cleanup_bot_sys_path(bot_key)
    gc.collect()
    return True


def _extract_zip_file_safe(zip_path, target_dir):
    os.makedirs(target_dir, exist_ok=True)
    with zipfile.ZipFile(zip_path, "r") as zf:
        for info in zf.infolist():
            name = info.filename.replace("\\", "/")
            if not name or name.startswith("/") or ".." in name.split("/"):
                continue
            top = name.split("/", 1)[0].lower()
            if top in ("aiohttp", "moloflow_db.py"):
                continue
            if name.endswith((".so", ".pyd", ".dll", ".dylib")):
                continue
            zf.extract(info, target_dir)


def _prepare_bot_workspace(bot_key, enterprise_id, files_json, wheel_entries_json="[]"):
    _cleanup_bot_sys_path(bot_key)

    # Уходим из bot_dir до удаления (обязательно для NODEFS, иначе EBUSY)
    try:
        os.chdir("/home/pyodide")
    except Exception:
        pass

    bot_dir = f"/home/pyodide/bots/{bot_key}"
    if os.path.isdir(bot_dir):
        shutil.rmtree(bot_dir, ignore_errors=True)
    os.makedirs(bot_dir, exist_ok=True)

    site_packages = os.path.join(bot_dir, "site-packages")
    os.makedirs(site_packages, exist_ok=True)

    for whl in json.loads(wheel_entries_json or "[]"):
        tmp_path = whl.get("tmpPath", "")
        label = whl.get("label", "package")
        try:
            if tmp_path and os.path.isfile(tmp_path):
                _extract_zip_file_safe(tmp_path, site_packages)
                _emit_log(bot_key, f"Установлен {label}")
        except Exception as err:
            _emit_log(bot_key, f"Ошибка распаковки {label}: {err}")
        finally:
            if tmp_path and os.path.exists(tmp_path):
                try:
                    os.unlink(tmp_path)
                except Exception:
                    pass

    for forbidden in ("aiohttp", "moloflow_db.py"):
        fp = os.path.join(site_packages, forbidden)
        if os.path.isdir(fp):
            shutil.rmtree(fp, ignore_errors=True)
        elif os.path.isfile(fp):
            os.unlink(fp)

    written_files = []
    extra_sub_dirs = []

    for file_item in json.loads(files_json):
        rel_path = str(file_item.get("path") or "").strip().lstrip("/")
        if not rel_path or ".." in rel_path.split("/"):
            continue
        dest_path = os.path.join(bot_dir, rel_path)
        parent_dir = os.path.dirname(dest_path)
        os.makedirs(parent_dir, exist_ok=True)
        with open(dest_path, "w", encoding="utf-8") as fh:
            fh.write(file_item.get("code") or "")
        written_files.append(rel_path)
        if rel_path.endswith(".py") and parent_dir != bot_dir and parent_dir not in extra_sub_dirs:
            extra_sub_dirs.append(parent_dir)

    _emit_log(bot_key, f"Файлы модуля ({len(written_files)}): {', '.join(sorted(written_files))}")

    ordered_paths = [bot_dir, *extra_sub_dirs, GATEWAY_SITE_DIR, site_packages]
    for p in ordered_paths:
        while p in sys.path:
            sys.path.remove(p)
    for p in reversed(ordered_paths):
        sys.path.insert(0, p)

    _BOT_SYS_PATHS[bot_key] = [bot_dir, *extra_sub_dirs, site_packages]
    os.chdir(bot_dir)

    for mod_name, mod_obj in list(sys.modules.items()):
        mod_file = str(getattr(mod_obj, "__file__", "") or "")
        if (
            mod_file.startswith(bot_dir)
            or ((mod_name == "aiohttp" or mod_name.startswith("aiohttp.")) and not mod_file.startswith(GATEWAY_SITE_DIR))
        ):
            del sys.modules[mod_name]

    importlib.invalidate_caches()

    _BOT_ENVS[bot_key] = {}
    _env_candidates = []
    for _rf in sorted(written_files):
        _bn = os.path.basename(_rf).lower()
        if _bn == ".env" or _bn.startswith(".env.") or _bn.endswith(".env"):
            _env_candidates.append(_rf)
    _env_candidates.sort(key=lambda p: (0 if os.path.basename(p).lower() == ".env" else 1, p))
    for _rf in _env_candidates:
        try:
            with open(os.path.join(bot_dir, _rf), "r", encoding="utf-8") as _ef:
                for _raw_line in _ef:
                    _line = _raw_line.strip()
                    if not _line or _line.startswith("#"):
                        continue
                    if _line.startswith("export "):
                        _line = _line[7:].strip()
                    if "=" not in _line:
                        continue
                    _k, _v = _line.split("=", 1)
                    _k = _k.strip()
                    if not _k or _k.startswith("MOLO_") or not (_k[0].isalpha() or _k[0] == "_"):
                        continue
                    _v = _v.strip()
                    if len(_v) >= 2 and _v[0] in ("'", '"') and _v[-1] == _v[0]:
                        _q = _v[0]
                        _v = _v[1:-1]
                        if _q == '"':
                            _v = _v.replace("\\n", "\n").replace("\\r", "\r").replace("\\t", "\t").replace('\\"', '"').replace("\\\\", "\\")
                    elif " #" in _v:
                        _v = _v.split(" #", 1)[0].rstrip()
                    _BOT_ENVS[bot_key][_k] = _v
        except Exception:
            pass

    _BOT_ENTERPRISES[bot_key] = str(enterprise_id or "")
    import moloflow_db
    moloflow_db.db.configure(enterprise_id)
    return bot_dir


async def _launch_bot_in_pyodide(
    bot_key,
    run_id,
    enterprise_id,
    entry_file,
    files_json,
    wheel_entries_json="[]",
):
    await _stop_bot_task_async(bot_key)
    _ACTIVE_RUN_IDS[bot_key] = run_id

    root_logger = logging.getLogger()
    root_logger.setLevel(logging.INFO)
    if not any(isinstance(h, _BotLogHandler) for h in root_logger.handlers):
        for existing_handler in list(root_logger.handlers):
            root_logger.removeHandler(existing_handler)
        handler = _BotLogHandler()
        handler.setFormatter(logging.Formatter("%(levelname)s | %(name)s | %(message)s"))
        root_logger.addHandler(handler)

    bot_dir = _prepare_bot_workspace(bot_key, enterprise_id, files_json, wheel_entries_json)
    target_path = os.path.join(bot_dir, entry_file)
    if not os.path.isfile(target_path):
        _emit_log(bot_key, f"ERROR: Входной файл «{entry_file}» не найден в {bot_dir}")
        return False

    with open(target_path, "r", encoding="utf-8") as fh:
        source = fh.read()

    import moloflow_db

    async def _runner():
        _CURRENT_BOT_KEY.set(bot_key)
        _CURRENT_RUN_ID.set(run_id)
        retry_delay = 5
        exit_reason = "finished"
        try:
            while _ACTIVE_RUN_IDS.get(bot_key) == run_id:
                started_ts = time.monotonic()
                try:
                    os.chdir(bot_dir)
                    namespace = {
                        "__name__": "__molo_bot__",
                        "__file__": target_path,
                        "db": moloflow_db.db,
                    }
                    exec(compile(source, target_path, "exec"), namespace)
                    entry_fn = namespace.get("main") or namespace.get("handler") or namespace.get("run")
                    if not entry_fn:
                        _emit_log(bot_key, "ERROR: Функция main()/handler()/run() не найдена в " + entry_file)
                        exit_reason = "no_entry"
                        return

                    sig = inspect.signature(entry_fn)
                    result = entry_fn({}) if len(sig.parameters) > 0 else entry_fn()
                    if inspect.isawaitable(result):
                        await result

                    if _ACTIVE_RUN_IDS.get(bot_key) != run_id:
                        exit_reason = "stopped"
                        break
                    if time.monotonic() - started_ts > 60:
                        retry_delay = 5
                    _emit_log(bot_key, f"WARN: Основной цикл бота завершился — автоматический перезапуск через {retry_delay}с...")
                    await asyncio.sleep(retry_delay)
                    retry_delay = min(retry_delay * 2, 30)
                except asyncio.CancelledError:
                    exit_reason = "stopped"
                    break
                except SystemExit as err:
                    _emit_log(bot_key, f"ERROR: Бот завершился через SystemExit: {err}")
                    exit_reason = "system_exit"
                    return
                except (SyntaxError, IndentationError, ModuleNotFoundError, ImportError) as err:
                    if _ACTIVE_RUN_IDS.get(bot_key) != run_id:
                        exit_reason = "stopped"
                        break
                    _emit_log(bot_key, f"ERROR: {err}\n{traceback.format_exc()}")
                    await asyncio.sleep(30)
                except BaseException as err:
                    if _ACTIVE_RUN_IDS.get(bot_key) != run_id:
                        exit_reason = "stopped"
                        break
                    if time.monotonic() - started_ts > 60:
                        retry_delay = 5
                    _emit_log(bot_key, f"ERROR: {err}\n{traceback.format_exc()}")
                    await asyncio.sleep(retry_delay)
                    retry_delay = min(retry_delay * 2, 30)
        finally:
            try:
                sys.stdout.flush()
                sys.stderr.flush()
            except Exception:
                pass
            if _ACTIVE_RUN_IDS.get(bot_key) == run_id:
                _ACTIVE_RUN_IDS.pop(bot_key, None)
            exit_fn = getattr(sys.modules.get("__main__"), "gateway_bot_exited", None)
            if exit_fn:
                try:
                    exit_fn(bot_key, run_id, exit_reason)
                except Exception:
                    pass

    _ctx_tok = _CURRENT_BOT_KEY.set(bot_key)
    _run_tok = _CURRENT_RUN_ID.set(run_id)
    try:
        task = asyncio.create_task(_runner())
    finally:
        _CURRENT_BOT_KEY.reset(_ctx_tok)
        _CURRENT_RUN_ID.reset(_run_tok)
    _BOT_TASKS[bot_key] = task

    cluster_mode = bool(getattr(sys.modules.get("__main__"), "gateway_cluster_enabled", False))
    if cluster_mode:
        async def _watchdog():
            check_fn = getattr(sys.modules.get("__main__"), "gateway_check_lock", None)
            while _ACTIVE_RUN_IDS.get(bot_key) == run_id and not task.done():
                await asyncio.sleep(30)
                if not check_fn:
                    continue
                try:
                    still_owner = await check_fn(bot_key, run_id)
                    if not still_owner:
                        _emit_log(bot_key, "Остановка старого экземпляра (лидерство передано другому серверу)")
                        await _stop_bot_task_async(bot_key)
                        break
                except Exception:
                    pass

        _BOT_WATCHDOGS[bot_key] = asyncio.create_task(_watchdog())
    return True


async def _run_script_once_in_pyodide(
    run_key,
    enterprise_id,
    entry_file,
    files_json,
    context_json,
    wheel_entries_json="[]",
):
    _ACTIVE_RUN_IDS[run_key] = run_key
    _tok = _CURRENT_BOT_KEY.set(run_key)
    _rtok = _CURRENT_RUN_ID.set(run_key)
    try:
        bot_dir = _prepare_bot_workspace(run_key, enterprise_id, files_json, wheel_entries_json)
        target_path = os.path.join(bot_dir, entry_file)
        with open(target_path, "r", encoding="utf-8") as fh:
            source = fh.read()

        ctx = json.loads(context_json or "{}")
        import moloflow_db

        namespace = {
            "__name__": "__molo_once__",
            "__file__": target_path,
            "context": ctx,
            "db": moloflow_db.db,
        }
        exec(compile(source, target_path, "exec"), namespace)

        entry_fn = namespace.get("main") or namespace.get("handler") or namespace.get("run")
        result = None
        if entry_fn and callable(entry_fn):
            sig = inspect.signature(entry_fn)
            res = entry_fn(ctx) if len(sig.parameters) > 0 else entry_fn()
            if inspect.isawaitable(res):
                res = await res
            result = res

        return json.dumps({"ok": True, "result": result}, ensure_ascii=False, default=str)
    except Exception as err:
        return json.dumps({"ok": False, "error": f"{err}\n{traceback.format_exc()}"}, ensure_ascii=False)
    finally:
        try:
            sys.stdout.flush()
            sys.stderr.flush()
        except Exception:
            pass
        _ACTIVE_RUN_IDS.pop(run_key, None)
        _BOT_ENTERPRISES.pop(run_key, None)
        _BOT_ENVS.pop(run_key, None)
        _CURRENT_BOT_KEY.reset(_tok)
        _CURRENT_RUN_ID.reset(_rtok)
        _cleanup_bot_sys_path(run_key)
        try:
            os.chdir("/home/pyodide")
        except Exception:
            pass
        shutil.rmtree(f"/home/pyodide/bots/{run_key}", ignore_errors=True)
`