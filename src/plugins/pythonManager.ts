// src/plugins/pythonManager.ts
import {type ChildProcessWithoutNullStreams, spawn, spawnSync} from 'node:child_process'
import fs from 'node:fs/promises'
import nodeFs from 'node:fs'
import path from 'node:path'
import os from 'node:os'
import crypto from 'node:crypto'
import {ObjectId} from 'mongodb'
import {env} from '../config/env.js'
import {connectDatabase, type GatewayModuleBundle, getEndpoints, getTenantDb} from '../database/mongo.js'
import {createInternalDbToken, executeGatewayMoloDbOp} from '../routes/molodb.js'
import {
    AIOHTTP_WASM_TRANSPORT_PY,
    attachNodeNetworkBridges,
    computeDepsHash,
    normalizePkgName,
    resolvePyodideDeps,
    STDLIB_IGNORED,
} from './pyodideTransport.js'

// Защита от EACCES на read-only серверных ФС (Vercel / Serverless / контейнеры)
try {
    const origWriteFile = nodeFs.promises.writeFile
    // @ts-ignore
    nodeFs.promises.writeFile = async function (file: any, data: any, options: any) {
        try {
            return await origWriteFile.call(this, file, data, options)
        } catch (err: any) {
            if (
                err?.code === 'EACCES' ||
                err?.code === 'EROFS' ||
                String(err?.message || '').includes('permission denied')
            ) {
                return
            }
            throw err
        }
    }
} catch {
    // ignore
}

export interface ManagedPythonBot {
    key: string
    runId: string
    moduleId: string
    enterpriseId: string
    slug: string
    name: string
    engine: 'native-python' | 'node-pyodide'
    pid?: number
    status: 'running' | 'stopped' | 'error'
    startedAt: number
    lastHeartbeat: number
    logs: string[]
    lastError?: string
    process?: ChildProcessWithoutNullStreams
    manuallyStopped?: boolean
}

const activeBots = new Map<string, ManagedPythonBot>()
const startingLocks = new Map<string, Promise<ManagedPythonBot>>()
const bundleFingerprints = new Map<string, string>()
const vendorCacheByBot = new Map<string, {
    depsHash: string
    vendorZipBase64?: string
    pyodidePackages?: string[]
}>()
const installedNativeDirs = new Map<string, string>()
const loadedPyodidePkgs = new Set<string>()

let detectedPythonBin: string | null | undefined = undefined
let pyodideInstancePromise: Promise<any> | null = null
let keepAliveStarted = false

function botKey(enterpriseId: string, moduleId: string) {
    return `${enterpriseId}_${moduleId}`
}

export function mergeBundleWithVendor(
    fresh: GatewayModuleBundle | null | undefined,
    fallback: GatewayModuleBundle | null | undefined
): GatewayModuleBundle | null {
    if (!fresh && !fallback) {
        return null
    }
    if (!fresh) {
        return fallback!
    }
    if (!fallback) {
        return fresh
    }

    const sameDeps = computeDepsHash(fresh.dependencies) === computeDepsHash(fallback.dependencies)

    return {
        ...fresh,
        vendorZipBase64: fresh.vendorZipBase64 || (sameDeps ? fallback.vendorZipBase64 : undefined),
        pyodidePackages: fresh.pyodidePackages?.length
            ? fresh.pyodidePackages
            : (sameDeps ? fallback.pyodidePackages : undefined),
        resolvedDependencies: fresh.resolvedDependencies || (sameDeps ? fallback.resolvedDependencies : undefined),
    }
}

async function acquireBotLock(key: string, runId: string): Promise<void> {
    try {
        const db = await connectDatabase()
        await db.collection('gateway_bot_locks').updateOne(
            {_id: key as any},
            { $set: { runId, updatedAt: new Date() } },
            { upsert: true }
        )
    } catch {
        // ignore
    }
}

async function isBotLockOwner(key: string, runId: string): Promise<boolean> {
    try {
        const memBot = activeBots.get(key)
        if (!memBot || memBot.manuallyStopped || memBot.runId !== runId) {
            return false
        }
        const db = await connectDatabase()
        const doc: any = await db.collection('gateway_bot_locks').findOne({_id: key as any})
        if (doc?.runId && doc.runId !== runId) {
            return false
        }
        return true
    } catch {
        return true
    }
}

export function findPythonExecutable(): string | null {
    if (detectedPythonBin !== undefined) {
        return detectedPythonBin
    }

    const candidates = process.platform === 'win32'
        ? ['python', 'python3', 'py']
        : ['python3', 'python']

    for (const cmd of candidates) {
        try {
            const res = spawnSync(cmd, ['--version'], { timeout: 3000, encoding: 'utf8' })
            if (res.status === 0 && (res.stdout.includes('Python 3') || res.stderr.includes('Python 3'))) {
                detectedPythonBin = cmd
                return cmd
            }
        } catch {
            // next candidate
        }
    }

    detectedPythonBin = null
    return null
}

export function isBotPythonCode(code: string, files: Array<{ code?: string }> = []): boolean {
    const combined = [code, ...files.map(file => file.code || '')].join('\n')
    return (
        combined.includes('start_polling') ||
        combined.includes('run_polling') ||
        combined.includes('Dispatcher(') ||
        combined.includes('aiogram') ||
        combined.includes('discord') ||
        combined.includes('infinity_polling') ||
        combined.includes('while True:')
    )
}

function normalizePyFileName(rawPath: string, format = 'py'): string {
    let cleaned = String(rawPath || 'main.py')
        .trim()
        .replace(/\\/g, '/')
        .replace(/^\.?\/+/, '')

    if (!/\.[a-z0-9]+$/i.test(cleaned)) {
        cleaned += `.${format || 'py'}`
    }
    return cleaned
}

export async function loadModuleBundleFromDb(
    enterpriseId: string,
    moduleId: string
): Promise<GatewayModuleBundle | null> {
    if (!enterpriseId || !moduleId || !/^[a-f0-9]{24}$/i.test(moduleId)) {
        return null
    }

    const tenantDb = await getTenantDb(enterpriseId)
    const mod: any = await tenantDb.collection('modules').findOne({
        _id: new ObjectId(moduleId),
        isActive: {$ne: false},
    })

    if (!mod) {
        return null
    }

    const deps = mod.dependencies instanceof Map
        ? Object.fromEntries(mod.dependencies)
        : (mod.dependencies && typeof mod.dependencies === 'object' ? mod.dependencies : {})

    return {
        moduleId: String(mod._id),
        enterpriseId,
        name: mod.name || mod.fileName || 'Python Module',
        fileName: mod.fileName || 'main',
        format: mod.format || 'py',
        code: String(mod.code || ''),
        files: Array.isArray(mod.files)
            ? mod.files.map((file: any) => ({
                name: String(file.name || file.path || ''),
                path: String(file.path || file.name || ''),
                format: String(file.format || 'py'),
                code: String(file.code || ''),
                isServerFile: !!file.isServerFile,
            }))
            : [],
        dependencies: deps,
    }
}

// ---------------------------------------------------------------------------
// MoloDB Python-клиент
// ---------------------------------------------------------------------------
export const MOLOFLOW_DB_PY_SOURCE = String.raw`# moloflow_db.py
import asyncio
import json
import os
import sys


class MoloDBError(Exception):
    def __init__(self, message, status=None):
        super().__init__(message)
        self.status = status


class Collection:
    def __init__(self, client, db_name, name):
        self._client = client
        self._db = db_name
        self._name = name

    @staticmethod
    def _target(target):
        return {"id": target} if isinstance(target, str) else {"filter": target or {}}

    async def _acall(self, body):
        bridge_fn = getattr(sys.modules.get("__main__"), "gateway_db_op", None)
        if bridge_fn:
            raw = await bridge_fn(
                self._client.enterprise,
                self._db,
                self._name,
                json.dumps(body, ensure_ascii=False),
            )
            res = json.loads(str(raw) or "{}")
            if not res.get("success", True):
                raise MoloDBError(res.get("message") or "MoloDB Error")
            return res

        url = (os.environ.get("MOLO_API_URL") or "http://127.0.0.1:4000").rstrip("/")
        token = os.environ.get("MOLO_DB_TOKEN", "")
        ent = self._client.enterprise or os.environ.get("MOLO_ENTERPRISE_ID", "")

        def _do_http():
            import urllib.request
            from urllib.parse import quote

            req = urllib.request.Request(
                f"{url}/api/v1/internal/molodb/{quote(str(ent), safe='')}/{quote(str(self._db), safe='')}/{quote(str(self._name), safe='')}",
                data=json.dumps(body, ensure_ascii=False).encode("utf-8"),
                headers={
                    "Content-Type": "application/json",
                    "x-molo-db-token": token,
                },
                method="POST",
            )
            try:
                with urllib.request.urlopen(req, timeout=25) as res:
                    return json.loads(res.read().decode("utf-8"))
            except Exception as err:
                raise MoloDBError(f"MoloDB error: {err}") from None

        return await asyncio.to_thread(_do_http)

    def _call(self, body):
        return asyncio.run(self._acall(body))

    async def afind(self, filter=None, sort=None, limit=50, skip=0, search=None):
        body = {"op": "find", "filter": filter or {}, "limit": limit, "skip": skip, "withTotal": False}
        if sort:
            body["sort"] = sort
        if search:
            body["search"] = search
        res = await self._acall(body)
        return res.get("items", [])

    def find(self, *args, **kwargs):
        body = {
            "op": "find",
            "filter": args[0] if args else kwargs.get("filter", {}),
            "limit": kwargs.get("limit", 50),
            "skip": kwargs.get("skip", 0),
            "withTotal": False,
        }
        if "sort" in kwargs:
            body["sort"] = kwargs["sort"]
        if "search" in kwargs:
            body["search"] = kwargs["search"]
        return self._call(body).get("items", [])

    async def apage(self, filter=None, sort=None, limit=50, skip=0, search=None):
        body = {"op": "find", "filter": filter or {}, "limit": limit, "skip": skip}
        if sort:
            body["sort"] = sort
        if search:
            body["search"] = search
        res = await self._acall(body)
        return {
            "items": res.get("items", []),
            "total": res.get("total"),
            "limit": res.get("limit"),
            "skip": res.get("skip"),
        }

    def page(self, filter=None, sort=None, limit=50, skip=0, search=None):
        body = {"op": "find", "filter": filter or {}, "limit": limit, "skip": skip}
        if sort:
            body["sort"] = sort
        if search:
            body["search"] = search
        res = self._call(body)
        return {
            "items": res.get("items", []),
            "total": res.get("total"),
            "limit": res.get("limit"),
            "skip": res.get("skip"),
        }

    async def afind_one(self, filter=None, sort=None):
        body = {"op": "findOne", "filter": filter or {}}
        if sort:
            body["sort"] = sort
        res = await self._acall(body)
        return res.get("item")

    def find_one(self, filter=None, sort=None):
        body = {"op": "findOne", "filter": filter or {}}
        if sort:
            body["sort"] = sort
        return self._call(body).get("item")

    async def aget(self, id):
        res = await self._acall({"op": "get", "id": id})
        return res.get("item")

    def get(self, id):
        return self._call({"op": "get", "id": id}).get("item")

    async def acount(self, filter=None):
        res = await self._acall({"op": "count", "filter": filter or {}})
        return res.get("count", 0)

    def count(self, filter=None):
        return self._call({"op": "count", "filter": filter or {}}).get("count", 0)

    async def ainsert(self, doc):
        res = await self._acall({"op": "insert", "doc": doc})
        return res.get("item")

    def insert(self, doc):
        return self._call({"op": "insert", "doc": doc}).get("item")

    async def ainsert_many(self, docs):
        res = await self._acall({"op": "insertMany", "docs": docs})
        return res.get("items", [])

    def insert_many(self, docs):
        return self._call({"op": "insertMany", "docs": docs}).get("items", [])

    async def aupdate(self, target, patch=None, inc=None, unset=None, many=False, upsert=False):
        body = {"op": "update", "patch": patch or {}, "many": many, "upsert": upsert, **self._target(target)}
        if inc:
            body["inc"] = inc
        if unset:
            body["unset"] = unset
        res = await self._acall(body)
        res.pop("success", None)
        return res

    def update(self, target, patch=None, inc=None, unset=None, many=False, upsert=False):
        body = {"op": "update", "patch": patch or {}, "many": many, "upsert": upsert, **self._target(target)}
        if inc:
            body["inc"] = inc
        if unset:
            body["unset"] = unset
        res = self._call(body)
        res.pop("success", None)
        return res

    async def adelete(self, target, many=False):
        res = await self._acall({"op": "delete", "many": many, **self._target(target)})
        res.pop("success", None)
        return res

    def delete(self, target, many=False):
        res = self._call({"op": "delete", "many": many, **self._target(target)})
        res.pop("success", None)
        return res

    async def aclear(self):
        res = await self._acall({"op": "delete", "filter": {}, "many": True, "all": True})
        res.pop("success", None)
        return res

    def clear(self):
        res = self._call({"op": "delete", "filter": {}, "many": True, "all": True})
        res.pop("success", None)
        return res


class Database:
    def __init__(self, client, name):
        self._client = client
        self._name = name

    def collection(self, name):
        return Collection(self._client, self._name, name)

    __getitem__ = collection

    def __getattr__(self, name):
        if name.startswith("_"):
            raise AttributeError(name)
        return self.collection(name)


class MoloDB:
    def __init__(self, url=None, token=None, enterprise=None):
        self.url = (url or os.environ.get("MOLO_API_URL") or "http://127.0.0.1:4000").rstrip("/")
        self.token = token or os.environ.get("MOLO_DB_TOKEN", "")
        self.enterprise = enterprise or os.environ.get("MOLO_ENTERPRISE_ID", "")

    def configure(self, ent_id):
        self.enterprise = str(ent_id or "")

    def __call__(self, name):
        return Database(self, name)


db = MoloDB()
`

// ---------------------------------------------------------------------------
// Pyodide Bootstrap (без фейковых aiogram/discord, только moloflow_db + aiohttp)
// ---------------------------------------------------------------------------
const GATEWAY_PYODIDE_BOOTSTRAP = String.raw`
import asyncio
import base64
import importlib
import inspect
import io
import json
import logging
import os
import shutil
import socket
import sys
import traceback
import types
import zipfile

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

_BOT_TASKS = {}
_BOT_WATCHDOGS = {}
_BOT_LOGGERS = {}
_ACTIVE_RUN_IDS = {}


def _emit_log(bot_key, text):
    cb = _BOT_LOGGERS.get(bot_key)
    if cb and text:
        cb(str(text))


class _BotLogHandler(logging.Handler):
    def emit(self, record):
        msg = self.format(record)
        for key in list(_BOT_LOGGERS.keys()):
            _emit_log(key, msg)


def _setup_gateway_base(molodb_code, aiohttp_code):
    site_dir = "/home/pyodide/gateway_site"
    aiohttp_dir = os.path.join(site_dir, "aiohttp")
    os.makedirs(aiohttp_dir, exist_ok=True)

    files_to_write = {
        os.path.join(site_dir, "moloflow_db.py"): molodb_code,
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
            "from aiohttp import SERVER_SOFTWARE, WSMsgType, WSMessage, WSCloseCode\n"
        ),
        os.path.join(aiohttp_dir, "http_websocket.py"): (
            "from aiohttp import WSMsgType, WSMessage, WSCloseCode\n"
        ),
        os.path.join(aiohttp_dir, "client_exceptions.py"): (
            "from aiohttp import (\n"
            "    ClientError, ClientOSError, ClientConnectorError, ClientPayloadError,\n"
            "    ServerDisconnectedError, ServerTimeoutError, ClientResponseError,\n"
            "    ContentTypeError, WSServerHandshakeError, InvalidURL, TooManyRedirects,\n"
            ")\n"
        ),
        os.path.join(aiohttp_dir, "formdata.py"): "from aiohttp import FormData\n",
        os.path.join(aiohttp_dir, "helpers.py"): "from aiohttp import BasicAuth\n",
        os.path.join(aiohttp_dir, "client.py"): (
            "from aiohttp import ClientSession, ClientResponse, ClientTimeout, ClientWebSocketResponse, request, RequestInfo, Fingerprint\n"
        ),
        os.path.join(aiohttp_dir, "connector.py"): "from aiohttp import BaseConnector, TCPConnector\n",
        os.path.join(aiohttp_dir, "abc.py"): (
            "from aiohttp import AbstractCookieJar, AbstractResolver\n"
            "class Application:\n"
            "    pass\n"
        ),
        os.path.join(aiohttp_dir, "cookiejar.py"): "from aiohttp import CookieJar, DummyCookieJar\n",
        os.path.join(aiohttp_dir, "payload.py"): (
            "from aiohttp import Payload, BytesIOPayload, StringPayload, AsyncIterablePayload\n"
        ),
        os.path.join(aiohttp_dir, "web.py"): (
            "class Application:\n    pass\n"
            "class Request:\n    pass\n"
            "class Response:\n    pass\n"
            "class StreamResponse:\n    pass\n"
        ),
    }

    for file_path, content in files_to_write.items():
        with open(file_path, "w", encoding="utf-8") as fh:
            fh.write(content)

    if site_dir not in sys.path:
        sys.path.append(site_dir)


async def _stop_bot_task_async(bot_key):
    _ACTIVE_RUN_IDS.pop(bot_key, None)

    for task_map in (_BOT_WATCHDOGS, _BOT_TASKS):
        task = task_map.pop(bot_key, None)
        if task and not task.done():
            task.cancel()
            try:
                await task
            except BaseException:
                pass

    _BOT_LOGGERS.pop(bot_key, None)
    return True


def _extract_b64_zip(b64_data, target_dir):
    raw_bytes = base64.b64decode(b64_data)
    os.makedirs(target_dir, exist_ok=True)
    with zipfile.ZipFile(io.BytesIO(raw_bytes)) as zf:
        zf.extractall(target_dir)
    return len(raw_bytes)


def _prepare_bot_workspace(bot_key, enterprise_id, files_json, vendor_zip_base64="", extra_wheels_json="[]"):
    bot_dir = f"/home/pyodide/bots/{bot_key}"
    if os.path.isdir(bot_dir):
        shutil.rmtree(bot_dir, ignore_errors=True)
    os.makedirs(bot_dir, exist_ok=True)

    site_packages = os.path.join(bot_dir, "site-packages")
    os.makedirs(site_packages, exist_ok=True)

    if vendor_zip_base64 and len(str(vendor_zip_base64).strip()) > 0:
        try:
            size = _extract_b64_zip(vendor_zip_base64, site_packages)
            _emit_log(bot_key, f"Распакован vendor.zip ({size} байт)")
        except Exception as err:
            _emit_log(bot_key, f"Ошибка распаковки vendor.zip: {err}")

    for whl in json.loads(extra_wheels_json or "[]"):
        try:
            _extract_b64_zip(whl["base64"], site_packages)
            _emit_log(bot_key, f"Установлен {whl['name']}=={whl['version']} из PyPI")
        except Exception as err:
            _emit_log(bot_key, f"Ошибка распаковки {whl.get('name')}: {err}")

    local_modules = set()
    for file_item in json.loads(files_json):
        dest_path = os.path.join(bot_dir, file_item["path"])
        os.makedirs(os.path.dirname(dest_path), exist_ok=True)
        with open(dest_path, "w", encoding="utf-8") as fh:
            fh.write(file_item["code"])
        if file_item["path"].endswith(".py"):
            local_modules.add(os.path.splitext(os.path.basename(file_item["path"]))[0])

    for path_item in (site_packages, bot_dir):
        while path_item in sys.path:
            sys.path.remove(path_item)
    sys.path.insert(0, site_packages)
    sys.path.insert(0, bot_dir)
    os.chdir(bot_dir)

    for mod_name, mod_obj in list(sys.modules.items()):
        mod_file = str(getattr(mod_obj, "__file__", "") or "")
        if mod_file.startswith(bot_dir) or mod_name in local_modules:
            del sys.modules[mod_name]
    importlib.invalidate_caches()

    import moloflow_db
    moloflow_db.db.configure(enterprise_id)
    return bot_dir


async def _launch_bot_in_pyodide(
    bot_key,
    run_id,
    enterprise_id,
    entry_file,
    files_json,
    log_cb,
    vendor_zip_base64="",
    extra_wheels_json="[]",
):
    await _stop_bot_task_async(bot_key)
    _ACTIVE_RUN_IDS[bot_key] = run_id
    _BOT_LOGGERS[bot_key] = log_cb

    root_logger = logging.getLogger()
    root_logger.setLevel(logging.INFO)
    for existing_handler in list(root_logger.handlers):
        root_logger.removeHandler(existing_handler)
    handler = _BotLogHandler()
    handler.setFormatter(logging.Formatter("%(asctime)s | %(levelname)s | %(message)s"))
    root_logger.addHandler(handler)

    bot_dir = _prepare_bot_workspace(bot_key, enterprise_id, files_json, vendor_zip_base64, extra_wheels_json)
    target_path = os.path.join(bot_dir, entry_file)
    with open(target_path, "r", encoding="utf-8") as fh:
        source = fh.read()

    import moloflow_db

    async def _runner():
        while _ACTIVE_RUN_IDS.get(bot_key) == run_id:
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
                    return

                sig = inspect.signature(entry_fn)
                result = entry_fn({}) if len(sig.parameters) > 0 else entry_fn()
                if inspect.isawaitable(result):
                    await result
                break
            except asyncio.CancelledError:
                break
            except Exception as err:
                if _ACTIVE_RUN_IDS.get(bot_key) != run_id:
                    break
                _emit_log(bot_key, f"ERROR: {err}\n{traceback.format_exc()}")
                await asyncio.sleep(5)

    task = asyncio.create_task(_runner())
    _BOT_TASKS[bot_key] = task

    async def _watchdog():
        check_fn = getattr(sys.modules.get("__main__"), "gateway_check_lock", None)
        while _ACTIVE_RUN_IDS.get(bot_key) == run_id and not task.done():
            await asyncio.sleep(10)
            if not check_fn:
                continue
            try:
                still_owner = await check_fn(bot_key, run_id)
                if not still_owner:
                    _emit_log(bot_key, "Остановка старого экземпляра (активирован новый)")
                    task.cancel()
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
    log_cb,
    vendor_zip_base64="",
    extra_wheels_json="[]",
):
    _BOT_LOGGERS[run_key] = log_cb
    try:
        bot_dir = _prepare_bot_workspace(run_key, enterprise_id, files_json, vendor_zip_base64, extra_wheels_json)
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
        _BOT_LOGGERS.pop(run_key, None)
        shutil.rmtree(f"/home/pyodide/bots/{run_key}", ignore_errors=True)
`

async function getGatewayPyodide() {
    if (!pyodideInstancePromise) {
        pyodideInstancePromise = (async () => {
            // @ts-ignore
            const { loadPyodide } = await import('pyodide')
            const cacheDir = path.join(os.tmpdir(), 'pyodide_cache')
            await fs.mkdir(cacheDir, { recursive: true })
            const py = await loadPyodide({packageCacheDir: cacheDir})

            py.globals.set('gateway_db_op', async (enterpriseId: string, dbName: string, colName: string, bodyJson: string) => {
                try {
                    const res = await executeGatewayMoloDbOp(
                        String(enterpriseId),
                        String(dbName),
                        String(colName),
                        JSON.parse(String(bodyJson || '{}'))
                    )
                    return JSON.stringify(res)
                } catch (err: any) {
                    return JSON.stringify({success: false, message: err?.message || String(err)})
                }
            })

            attachNodeNetworkBridges(py)

            py.globals.set('gateway_check_lock', async (bKey: string, rId: string) => {
                return await isBotLockOwner(String(bKey), String(rId))
            })

            await py.runPythonAsync(GATEWAY_PYODIDE_BOOTSTRAP)
            py.globals.get('_setup_gateway_base')(MOLOFLOW_DB_PY_SOURCE, AIOHTTP_WASM_TRANSPORT_PY)
            return py
        })().catch((err) => {
            pyodideInstancePromise = null
            throw err
        })
    }
    return pyodideInstancePromise
}

async function ensurePyodideNativePackages(
    py: any,
    packages: string[],
    pushLog: (msg: string) => void
) {
    const toLoad = packages
        .map(pkg => normalizePkgName(pkg))
        .filter(pkg => pkg && !loadedPyodidePkgs.has(pkg) && pkg !== 'pydantic-core')

    for (const pkg of toLoad) {
        try {
            pushLog(`[Gateway] Загрузка WASM-пакета «${pkg}» в Pyodide...`)
            await py.loadPackage(pkg)
            loadedPyodidePkgs.add(pkg)
        } catch (err: any) {
            try {
                await py.loadPackage('micropip')
                const micropip = py.pyimport('micropip')
                await micropip.install(pkg, false)
                loadedPyodidePkgs.add(pkg)
            } catch (err2: any) {
                pushLog(`[Gateway] Предупреждение загрузки «${pkg}»: ${err2?.message || err?.message || err}`)
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Нативный Python 3 (если установлен на сервере хостинга)
// ---------------------------------------------------------------------------
export const PY_RUNNER_WRAPPER = String.raw`# _molo_runner.py
import asyncio
import inspect
import json
import os
import sys
import traceback

work_dir = os.path.abspath(os.path.dirname(__file__))
if work_dir not in sys.path:
    sys.path.insert(0, work_dir)

deps_dir = os.environ.get("MOLO_DEPS_DIR", "")
if deps_dir and os.path.isdir(deps_dir) and deps_dir not in sys.path:
    sys.path.insert(0, deps_dir)

entry_file = os.environ.get("MOLO_ENTRY_FILE", "main.py")
is_daemon = os.environ.get("MOLO_IS_DAEMON", "0") == "1"
context_raw = os.environ.get("MOLO_CONTEXT_JSON", "{}")


async def _run():
    ctx = json.loads(context_raw or "{}")
    target = os.path.join(work_dir, entry_file)
    with open(target, "r", encoding="utf-8") as fh:
        source = fh.read()

    import moloflow_db
    moloflow_db.db.configure(os.environ.get("MOLO_ENTERPRISE_ID", ""))

    namespace = {
        "__name__": "__molo_runner__",
        "__file__": target,
        "context": ctx,
        "db": moloflow_db.db,
    }
    exec(compile(source, target, "exec"), namespace)

    entry_fn = namespace.get("main") or namespace.get("handler") or namespace.get("run")
    if entry_fn and callable(entry_fn):
        sig = inspect.signature(entry_fn)
        res = entry_fn(ctx) if len(sig.parameters) > 0 else entry_fn()
        if inspect.isawaitable(res):
            res = await res
        if not is_daemon:
            payload = json.dumps({"ok": True, "result": res}, ensure_ascii=False, default=str)
            print("\n__MOLO_RESULT__:" + payload, flush=True)
    elif is_daemon:
        while True:
            await asyncio.sleep(3600)


if __name__ == "__main__":
    try:
        asyncio.run(_run())
    except KeyboardInterrupt:
        pass
    except Exception as err:
        tb = traceback.format_exc()
        print(f"CRITICAL ERROR: {err}\n{tb}", file=sys.stderr)
        if not is_daemon:
            payload = json.dumps({"ok": False, "error": str(err)}, ensure_ascii=False)
            print("\n__MOLO_RESULT__:" + payload, flush=True)
        sys.exit(1)
`

async function prepareNativeWorkspace(bundle: GatewayModuleBundle, entryOverride?: string) {
    const baseDir = path.join(os.tmpdir(), 'moloflow_gateway_py', `${bundle.enterpriseId}_${bundle.moduleId}`)
    await fs.mkdir(baseDir, { recursive: true })

    const mainFileName = normalizePyFileName(bundle.fileName || 'main', 'py')
    await fs.writeFile(path.join(baseDir, mainFileName), bundle.code || '', 'utf8')
    if (mainFileName !== 'main.py') {
        await fs.writeFile(path.join(baseDir, 'main.py'), bundle.code || '', 'utf8')
    }

    for (const file of bundle.files || []) {
        const rel = normalizePyFileName(file.path || file.name, file.format || 'py')
        if (rel.includes('..')) {
            continue
        }
        const fullPath = path.join(baseDir, rel)
        await fs.mkdir(path.dirname(fullPath), { recursive: true })
        await fs.writeFile(fullPath, file.code || '', 'utf8')
    }

    await fs.writeFile(path.join(baseDir, 'moloflow_db.py'), MOLOFLOW_DB_PY_SOURCE, 'utf8')
    await fs.writeFile(path.join(baseDir, '_molo_runner.py'), PY_RUNNER_WRAPPER, 'utf8')

    const entryFile = entryOverride ? normalizePyFileName(entryOverride, 'py') : mainFileName
    return { workDir: baseDir, entryFile }
}

async function installNativeDependencies(
    pyBin: string,
    workDir: string,
    deps: Record<string, string> | Map<string, string> | undefined | null,
    pushLog: (msg: string) => void
): Promise<string> {
    const depsDir = path.join(workDir, '_site_packages')
    if (!deps) {
        return depsDir
    }

    const entries = deps instanceof Map ? Array.from(deps.entries()) : Object.entries(deps)
    const specs: string[] = []

    for (const [rawPkg, rawVer] of entries) {
        const pkg = String(rawPkg || '').trim()
        if (!pkg || STDLIB_IGNORED.has(normalizePkgName(pkg))) {
            continue
        }

        const ver = String(rawVer || '').trim()
        if (!ver || ver === 'latest' || ver === '*') {
            specs.push(pkg)
        } else if (/^[0-9]/.test(ver)) {
            specs.push(`${pkg}==${ver}`)
        } else if (ver.startsWith('^')) {
            specs.push(`${pkg}>=${ver.slice(1)}`)
        } else if (ver.startsWith('~') && !ver.startsWith('~=')) {
            specs.push(`${pkg}~=${ver.slice(1)}`)
        } else {
            specs.push(`${pkg}${ver}`)
        }
    }

    if (!specs.length) {
        return depsDir
    }

    const hash = [...specs].sort().join('|')
    if (installedNativeDirs.get(depsDir) === hash) {
        return depsDir
    }

    await fs.mkdir(depsDir, {recursive: true})
    pushLog(`[Gateway] Установка зависимостей на сервере (${specs.join(', ')})...`)

    try {
        const res = spawnSync(
            pyBin,
            ['-m', 'pip', 'install', '--quiet', '--target', depsDir, '--upgrade', ...specs],
            {encoding: 'utf-8', timeout: 180000}
        )

        if (res.status === 0) {
            installedNativeDirs.set(depsDir, hash)
            pushLog('[Gateway] Зависимости успешно установлены.')
        } else {
            pushLog(`[Gateway] Предупреждение pip: ${res.stderr || res.stdout || 'код ' + res.status}`)
        }
    } catch (err: any) {
        pushLog(`[Gateway] Ошибка pip: ${err?.message || err}`)
    }

    return depsDir
}

// ---------------------------------------------------------------------------
// Запуск / остановка ботов и одноразовых скриптов
// ---------------------------------------------------------------------------
export async function startGatewayPythonBot(
    bundle: GatewayModuleBundle,
    slug: string,
    entryOverride?: string
): Promise<ManagedPythonBot> {
    const key = botKey(bundle.enterpriseId, bundle.moduleId)
    const inFlight = startingLocks.get(key)
    if (inFlight) {
        return inFlight
    }

    const launchPromise = (async () => {
        await stopGatewayPythonBot(bundle.enterpriseId, bundle.moduleId)

        const runId = crypto.randomUUID()
        await acquireBotLock(key, runId)

        const depsHash = computeDepsHash(bundle.dependencies)
        if (bundle.vendorZipBase64 || bundle.pyodidePackages?.length) {
            vendorCacheByBot.set(key, {
                depsHash,
                vendorZipBase64: bundle.vendorZipBase64,
                pyodidePackages: bundle.pyodidePackages,
            })
        } else {
            const cached = vendorCacheByBot.get(key)
            if (cached && cached.depsHash === depsHash) {
                bundle = {
                    ...bundle,
                    vendorZipBase64: cached.vendorZipBase64,
                    pyodidePackages: cached.pyodidePackages,
                }
            }
        }

        const pyBin = findPythonExecutable()
        const mainFileName = normalizePyFileName(bundle.fileName || 'main', 'py')
        const entryFile = entryOverride ? normalizePyFileName(entryOverride, 'py') : mainFileName

        const botState: ManagedPythonBot = {
            key,
            runId,
            moduleId: bundle.moduleId,
            enterpriseId: bundle.enterpriseId,
            slug,
            name: bundle.name,
            engine: pyBin ? 'native-python' : 'node-pyodide',
            pid: Math.floor(4000 + Math.random() * 5000),
            status: 'running',
            startedAt: Date.now(),
            lastHeartbeat: Date.now(),
            logs: [],
            manuallyStopped: false,
        }

        const pushLog = (line: string) => {
            const clean = String(line || '').trimEnd()
            if (!clean) {
                return
            }
            botState.lastHeartbeat = Date.now()
            botState.logs.push(`[${new Date().toLocaleTimeString('ru-RU')}] ${clean}`)
            if (botState.logs.length > 300) {
                botState.logs.shift()
            }
        }

        activeBots.set(key, botState)

        // ВАРИАНТ 1: Нативный Python 3
        if (pyBin) {
            try {
                const { workDir, entryFile: nativeEntry } = await prepareNativeWorkspace(bundle, entryOverride)
                const depsDir = await installNativeDependencies(pyBin, workDir, bundle.dependencies, pushLog)
                const dbToken = createInternalDbToken(bundle.enterpriseId, bundle.moduleId)
                const gatewayApiUrl = `http://127.0.0.1:${env.PORT}`

                const spawnNative = () => {
                    if (botState.manuallyStopped) {
                        return
                    }

                    const child = spawn(pyBin, ['-u', path.join(workDir, '_molo_runner.py')], {
                        cwd: workDir,
                        env: {
                            ...process.env,
                            PYTHONIOENCODING: 'utf-8',
                            PYTHONUNBUFFERED: '1',
                            PYTHONPATH: depsDir,
                            MOLO_DEPS_DIR: depsDir,
                            MOLO_API_URL: gatewayApiUrl,
                            MOLO_DB_TOKEN: dbToken,
                            MOLO_ENTERPRISE_ID: bundle.enterpriseId,
                            MOLO_ENTRY_FILE: nativeEntry,
                            MOLO_IS_DAEMON: '1',
                        },
                    })

                    botState.process = child
                    botState.pid = child.pid
                    botState.status = 'running'
                    pushLog(`[Gateway] Бот «${bundle.name}» запущен (native-python: ${pyBin}, PID: ${child.pid})`)

                    child.stdout.on('data', chunk => String(chunk).split('\n').forEach(pushLog))
                    child.stderr.on('data', chunk => String(chunk).split('\n').forEach(pushLog))
                    child.on('exit', code => {
                        if (botState.manuallyStopped || activeBots.get(key) !== botState) {
                            botState.status = 'stopped'
                            return
                        }
                        pushLog(`[Gateway] Процесс завершился (код: ${code}). Перезапуск через 5с...`)
                        setTimeout(async () => {
                            if (
                                !botState.manuallyStopped &&
                                activeBots.get(key) === botState &&
                                await isBotLockOwner(key, runId)
                            ) {
                                spawnNative()
                            }
                        }, 5000)
                    })
                }

                spawnNative()
                return botState
            } catch (err: any) {
                botState.status = 'error'
                botState.lastError = err?.message || String(err)
                pushLog(`[Gateway] ERROR: ${botState.lastError}`)
                return botState
            }
        }

        // ВАРИАНТ 2: Node-Pyodide (бесплатные Node.js хостинги) с реальными пакетами PyPI
        try {
            const py = await getGatewayPyodide()
            py.setStdout({batched: (text: string) => pushLog(text)})
            py.setStderr({batched: (text: string) => pushLog(text)})

            const {pyodidePackages, extraWheels} = await resolvePyodideDeps(
                bundle.dependencies,
                Boolean(bundle.vendorZipBase64),
                bundle.pyodidePackages,
                pushLog
            )

            await ensurePyodideNativePackages(py, pyodidePackages, pushLog)

            const allFiles = [
                { path: mainFileName, code: bundle.code || '' },
                ...(mainFileName !== 'main.py' ? [{ path: 'main.py', code: bundle.code || '' }] : []),
                ...(bundle.files || []).map(file => ({
                    path: normalizePyFileName(file.path || file.name, file.format || 'py'),
                    code: file.code || '',
                })),
            ]

            await py.globals.get('_launch_bot_in_pyodide')(
                key,
                runId,
                bundle.enterpriseId,
                entryFile,
                JSON.stringify(allFiles),
                (msg: string) => pushLog(msg),
                bundle.vendorZipBase64 || '',
                JSON.stringify(extraWheels)
            )

            botState.status = 'running'
            pushLog(`Бот «${bundle.name}» запущен в единственном экземпляре (PID: ${botState.pid})`)
            return botState
        } catch (err: any) {
            botState.status = 'error'
            botState.lastError = err?.message || String(err)
            pushLog(`ERROR запуска бота на Gateway: ${botState.lastError}`)
            return botState
        }
    })().finally(() => {
        startingLocks.delete(key)
    })

    startingLocks.set(key, launchPromise)
    return launchPromise
}

export async function stopGatewayPythonBot(enterpriseId: string, moduleId: string): Promise<boolean> {
    const key = botKey(enterpriseId, moduleId)
    const existing = activeBots.get(key)

    if (existing) {
        existing.manuallyStopped = true
        existing.status = 'stopped'
        if (existing.process && !existing.process.killed) {
            try {
                existing.process.kill('SIGTERM')
            } catch {
                // ignore
            }
        }
    }

    if (pyodideInstancePromise) {
        try {
            const py = await pyodideInstancePromise
            await py.globals.get('_stop_bot_task_async')?.(key)
        } catch {
            // ignore
        }
    }

    activeBots.delete(key)
    return true
}

export function getGatewayBotStatus(enterpriseId: string, moduleId: string) {
    const bot = activeBots.get(botKey(enterpriseId, moduleId))
    if (!bot) {
        return null
    }
    return {
        running: bot.status === 'running',
        status: bot.status,
        engine: bot.engine,
        pid: bot.pid,
        name: bot.name,
        slug: bot.slug,
        startedAt: bot.startedAt,
        lastHeartbeat: bot.lastHeartbeat,
        uptimeSeconds: Math.floor((Date.now() - bot.startedAt) / 1000),
        logs: bot.logs.slice(-50),
    }
}

export async function runPythonScriptOnce(
    bundle: GatewayModuleBundle,
    context: Record<string, any>,
    entryOverride?: string
): Promise<{ ok: boolean; result: any; logs: string[]; error?: string }> {
    const logs: string[] = []
    const pushLog = (msg: string) => {
        if (msg.trim()) {
            logs.push(msg.trimEnd())
        }
    }

    const pyBin = findPythonExecutable()
    if (pyBin) {
        try {
            const {workDir, entryFile} = await prepareNativeWorkspace(bundle, entryOverride)
            const depsDir = await installNativeDependencies(pyBin, workDir, bundle.dependencies, pushLog)
            const dbToken = createInternalDbToken(bundle.enterpriseId, bundle.moduleId)

            return await new Promise((resolve) => {
                let stdoutBuf = ''
                const child = spawn(pyBin, ['-u', path.join(workDir, '_molo_runner.py')], {
                    cwd: workDir,
                    env: {
                        ...process.env,
                        PYTHONIOENCODING: 'utf-8',
                        PYTHONUNBUFFERED: '1',
                        PYTHONPATH: depsDir,
                        MOLO_DEPS_DIR: depsDir,
                        MOLO_API_URL: `http://127.0.0.1:${env.PORT}`,
                        MOLO_DB_TOKEN: dbToken,
                        MOLO_ENTERPRISE_ID: bundle.enterpriseId,
                        MOLO_ENTRY_FILE: entryFile,
                        MOLO_IS_DAEMON: '0',
                        MOLO_CONTEXT_JSON: JSON.stringify(context || {}),
                    },
                })

                const timer = setTimeout(() => {
                    try {
                        child.kill('SIGKILL')
                    } catch {
                        // ignore
                    }
                    resolve({ok: false, result: null, logs, error: 'Timeout'})
                }, 25000)

                child.stdout.on('data', chunk => {
                    const text = String(chunk)
                    stdoutBuf += text
                    text
                        .split('\n')
                        .filter(line => !line.startsWith('__MOLO_RESULT__:'))
                        .forEach(pushLog)
                })

                child.stderr.on('data', chunk => {
                    String(chunk).split('\n').forEach(pushLog)
                })

                child.on('close', () => {
                    clearTimeout(timer)
                    const idx = stdoutBuf.lastIndexOf('__MOLO_RESULT__:')
                    if (idx !== -1) {
                        try {
                            const parsed = JSON.parse(stdoutBuf.slice(idx + '__MOLO_RESULT__:'.length).trim())
                            resolve({
                                ok: !!parsed.ok,
                                result: parsed.result,
                                logs,
                                error: parsed.error,
                            })
                            return
                        } catch {
                            // fallback
                        }
                    }
                    resolve({ok: true, result: null, logs})
                })
            })
        } catch (err: any) {
            return {ok: false, result: null, logs, error: err?.message || String(err)}
        }
    }

    try {
        const py = await getGatewayPyodide()
        const runKey = `once_${bundle.enterpriseId}_${bundle.moduleId}_${Date.now()}`
        const mainFileName = normalizePyFileName(bundle.fileName || 'main', 'py')
        const entryFile = entryOverride ? normalizePyFileName(entryOverride, 'py') : mainFileName

        const {pyodidePackages, extraWheels} = await resolvePyodideDeps(
            bundle.dependencies,
            Boolean(bundle.vendorZipBase64),
            bundle.pyodidePackages,
            pushLog
        )
        await ensurePyodideNativePackages(py, pyodidePackages, pushLog)

        const allFiles = [
            { path: mainFileName, code: bundle.code || '' },
            ...(bundle.files || []).map(file => ({
                path: normalizePyFileName(file.path || file.name, file.format || 'py'),
                code: file.code || '',
            })),
        ]

        const raw = await py.globals.get('_run_script_once_in_pyodide')(
            runKey,
            bundle.enterpriseId,
            entryFile,
            JSON.stringify(allFiles),
            JSON.stringify(context || {}),
            pushLog,
            bundle.vendorZipBase64 || '',
            JSON.stringify(extraWheels)
        )
        const parsed = JSON.parse(String(raw) || '{}')
        return {
            ok: !!parsed.ok,
            result: parsed.result ?? null,
            logs,
            error: parsed.error,
        }
    } catch (err: any) {
        return {ok: false, result: null, logs, error: err?.message || String(err)}
    }
}

function computeBundleHash(bundle: GatewayModuleBundle): string {
    const filesPart = (bundle.files || [])
        .map(file => `${file.path}:${file.code?.length || 0}:${file.code || ''}`)
        .join('|')
    const depsPart = computeDepsHash(bundle.dependencies)
    return `${bundle.code || ''}::${filesPart}::${depsPart}`
}

export function startBotHotReloadWatcher() {
    setInterval(async () => {
        for (const [key, bot] of activeBots.entries()) {
            if (bot.manuallyStopped || startingLocks.has(key)) {
                continue
            }
            try {
                const fresh = await loadModuleBundleFromDb(bot.enterpriseId, bot.moduleId)
                if (!fresh) {
                    continue
                }

                const freshHash = computeBundleHash(fresh)
                const prevHash = bundleFingerprints.get(key)
                if (!prevHash) {
                    bundleFingerprints.set(key, freshHash)
                    continue
                }

                if (freshHash !== prevHash) {
                    bundleFingerprints.set(key, freshHash)
                    console.log(`[Gateway Hot-Reload] Обновление кода/зависимостей для «${fresh.name}»...`)
                    await startGatewayPythonBot(fresh, bot.slug)
                }
            } catch {
                // ignore
            }
        }
    }, 5000)
}

export async function initGatewayPythonBots() {
    try {
        const endpointsCol = await getEndpoints()
        const published = await endpointsCol.find({ enabled: true }).toArray()

        for (const ep of published) {
            if (!ep.enterpriseId || !ep.moduleId) {
                continue
            }
            const fresh = await loadModuleBundleFromDb(ep.enterpriseId, ep.moduleId)
            const bundle = mergeBundleWithVendor(fresh, ep.moduleBundle)
            if (!bundle || bundle.format !== 'py') {
                continue
            }

            if (ep.isBot || isBotPythonCode(bundle.code, bundle.files)) {
                bundleFingerprints.set(botKey(ep.enterpriseId, ep.moduleId), computeBundleHash(bundle))
                await startGatewayPythonBot(bundle, ep.slug, ep.file)
            }
        }

        startBotHotReloadWatcher()
    } catch (err) {
        console.error('[Gateway Python Init Error]:', err)
    }
}

export async function ensureGatewayBotsAlive(): Promise<{ checked: number; revived: number }> {
    let checked = 0
    let revived = 0

    try {
        const endpointsCol = await getEndpoints()
        const published = await endpointsCol.find({ enabled: true }).toArray()

        for (const ep of published) {
            if (!ep.enterpriseId || !ep.moduleId) {
                continue
            }
            const key = botKey(ep.enterpriseId, String(ep.moduleId))
            const existing = activeBots.get(key)

            if (existing?.manuallyStopped || startingLocks.has(key)) {
                continue
            }

            const fresh = await loadModuleBundleFromDb(ep.enterpriseId, String(ep.moduleId))
            const bundle = mergeBundleWithVendor(fresh, ep.moduleBundle)
            if (!bundle || bundle.format !== 'py') {
                continue
            }

            if (!(ep.isBot || isBotPythonCode(bundle.code, bundle.files))) {
                continue
            }

            checked++
            if (!existing || existing.status !== 'running') {
                revived++
                bundleFingerprints.set(key, computeBundleHash(bundle))
                await startGatewayPythonBot(bundle, ep.slug, ep.file)
            }
        }
    } catch (err) {
        console.error('[Gateway KeepAlive] Ошибка проверки ботов:', err)
    }

    return { checked, revived }
}

export function startGatewayKeepAlive(publicUrl?: string) {
    if (keepAliveStarted) {
        return
    }
    keepAliveStarted = true

    const cleanUrl = (publicUrl || '').trim().replace(/\/+$/, '')

    setInterval(async () => {
        await ensureGatewayBotsAlive()

        if (cleanUrl) {
            try {
                const res = await fetch(`${cleanUrl}/health`, {
                    headers: {'User-Agent': 'MoloFlow-KeepAlive/1.0'},
                })
                if (!res.ok) {
                    console.warn(`[Gateway KeepAlive] HTTP ${res.status} при пинге ${cleanUrl}/health`)
                }
            } catch (err: any) {
                console.warn('[Gateway KeepAlive] Ошибка пинга:', err?.message || err)
            }
        }
    }, 4 * 60 * 1000)
}