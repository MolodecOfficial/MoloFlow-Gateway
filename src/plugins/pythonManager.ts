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
    closeBotWebSockets,
    computeDepsHash,
    getPyodideLockfilePackages,
    normalizePkgName,
    resolvePyodideDeps,
    STDLIB_IGNORED,
    WASM_BRIDGED_PACKAGES,
} from './pyodideTransport.js'
import {INSTANCE_ID, isBotLeader} from './leader.js'
import {gwEvent, gwLog} from './logger.js'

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
    entryOverride?: string
    engine: 'native-python' | 'node-pyodide'
    pid?: number
    memoryMb?: number
    restartCount: number
    status: 'starting' | 'running' | 'stopped' | 'error'
    startedAt: number
    lastHeartbeat: number
    logs: string[]
    lastError?: string
    lastErrorAt?: number
    process?: ChildProcessWithoutNullStreams
    manuallyStopped?: boolean
}

const activeBots = new Map<string, ManagedPythonBot>()
const startingLocks = new Map<string, Promise<ManagedPythonBot>>()
const reviveTimers = new Map<string, ReturnType<typeof setTimeout>>()
const reviveAttempts = new Map<string, number>()
const moduleUpdatedAtCache = new Map<string, number>()
const bundleFingerprints = new Map<string, string>()
const vendorCacheByBot = new Map<string, {
    depsHash: string
    vendorZipBase64?: string
    pyodidePackages?: string[]
}>()
const installedNativeDirs = new Map<string, string>()
const loadedPyodidePkgs = new Set<string>()
const botLogSinks = new Map<string, (line: string) => void>()

let detectedPythonBin: string | null | undefined = undefined
let pyodideInstancePromise: Promise<any> | null = null
let pyodideVersionTuple: number[] = [3, 12]
let pyodideLockfilePkgs = new Set<string>()
let activePyodideStdoutSink: ((line: string) => void) | null = null
let keepAliveStarted = false
let hotReloadStarted = false
let lastAliveCheckAt = 0
let aliveCheckInFlight: Promise<{ checked: number; revived: number }> | null = null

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
    if (!env.GATEWAY_CLUSTER_MODE) {
        return
    }
    try {
        const db = await connectDatabase()
        await db.collection('gateway_bot_locks').updateOne(
            {_id: key as any},
            {$set: {runId, instanceId: INSTANCE_ID, updatedAt: new Date()}},
            {upsert: true}
        )
    } catch {
        // ignore
    }
}

async function isBotLockOwner(key: string, runId: string): Promise<boolean> {
    try {
        if (!isBotLeader()) {
            return false
        }
        const memBot = activeBots.get(key)
        if (!memBot || memBot.manuallyStopped || memBot.runId !== runId) {
            return false
        }
        if (!env.GATEWAY_CLUSTER_MODE) {
            return true
        }
        const db = await connectDatabase()
        const doc: any = await db.collection('gateway_bot_locks').findOne({_id: key as any})
        if (doc?.runId && doc.runId !== runId) {
            const sink = botLogSinks.get(key)
            sink?.(`[Gateway] Lock перехвачен другим инстансом: ${doc.instanceId || 'unknown'} (текущий: ${INSTANCE_ID})`)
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
            const res = spawnSync(cmd, ['--version'], {timeout: 3000, encoding: 'utf8'})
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
// Pyodide Bootstrap (moloflow_db + полный aiohttp WASM-мост + изоляция путей)
// ---------------------------------------------------------------------------
const GATEWAY_PYODIDE_BOOTSTRAP = String.raw`
import asyncio
import contextvars
import importlib
import inspect
import json
import logging
import os
import shutil
import socket
import sys
import time
import traceback
import types
import zipfile

_CURRENT_BOT_KEY = contextvars.ContextVar("_CURRENT_BOT_KEY", default="")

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

GATEWAY_SITE_DIR = "/home/pyodide/gateway_site"
_BOT_TASKS = {}
_BOT_WATCHDOGS = {}
_ACTIVE_RUN_IDS = {}
_BOT_SYS_PATHS = {}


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


def _setup_gateway_base(molodb_code, aiohttp_code):
    aiohttp_dir = os.path.join(GATEWAY_SITE_DIR, "aiohttp")
    os.makedirs(aiohttp_dir, exist_ok=True)

    files_to_write = {
        os.path.join(GATEWAY_SITE_DIR, "moloflow_db.py"): molodb_code,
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

    for task_map in (_BOT_WATCHDOGS, _BOT_TASKS):
        task = task_map.pop(bot_key, None)
        if task and not task.done():
            task.cancel()
            try:
                await task
            except BaseException:
                pass

    _cleanup_bot_sys_path(bot_key)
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

    local_modules = set()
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
        if rel_path.endswith(".py"):
            local_modules.add(os.path.splitext(os.path.basename(rel_path))[0])
            if parent_dir != bot_dir and parent_dir not in extra_sub_dirs:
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
            or mod_name in local_modules
            or ((mod_name == "aiohttp" or mod_name.startswith("aiohttp.")) and not mod_file.startswith(GATEWAY_SITE_DIR))
        ):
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
        handler.setFormatter(logging.Formatter("%(asctime)s | %(levelname)s | %(message)s"))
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
                        break
                    if time.monotonic() - started_ts > 60:
                        retry_delay = 5
                    _emit_log(bot_key, f"WARN: Основной цикл бота завершился — автоматический перезапуск через {retry_delay}с...")
                    await asyncio.sleep(retry_delay)
                    retry_delay = min(retry_delay * 2, 30)
                except asyncio.CancelledError:
                    exit_reason = "stopped"
                    break
                except (SyntaxError, IndentationError, ModuleNotFoundError, ImportError) as err:
                    if _ACTIVE_RUN_IDS.get(bot_key) != run_id:
                        break
                    _emit_log(bot_key, f"ERROR: {err}\n{traceback.format_exc()}")
                    await asyncio.sleep(30)
                except BaseException as err:
                    if _ACTIVE_RUN_IDS.get(bot_key) != run_id:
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
    try:
        task = asyncio.create_task(_runner())
    finally:
        _CURRENT_BOT_KEY.reset(_ctx_tok)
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
    wheel_entries_json="[]",
):
    _tok = _CURRENT_BOT_KEY.set(run_key)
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
        _CURRENT_BOT_KEY.reset(_tok)
        _cleanup_bot_sys_path(run_key)
        shutil.rmtree(f"/home/pyodide/bots/{run_key}", ignore_errors=True)
`

async function getGatewayPyodide() {
    if (!pyodideInstancePromise) {
        pyodideInstancePromise = (async () => {
            // @ts-ignore
            const {loadPyodide} = await import('pyodide')
            const cacheDir = path.join(os.tmpdir(), 'pyodide_cache')
            await fs.mkdir(cacheDir, {recursive: true}).catch(() => {
            })
            const py = await loadPyodide({packageCacheDir: cacheDir})

            py.setStdout({
                batched: (text: string) => {
                    if (activePyodideStdoutSink) activePyodideStdoutSink(text)
                }
            })
            py.setStderr({
                batched: (text: string) => {
                    if (activePyodideStdoutSink) activePyodideStdoutSink(text)
                }
            })

            py.globals.set('gateway_bot_log', (bKey: string, text: string) => {
                const sink = botLogSinks.get(String(bKey))
                if (sink) sink(String(text))
            })

            py.globals.set('gateway_bot_exited', (bKey: string, rId: string, reason: string) => {
                const key = String(bKey)
                const bot = activeBots.get(key)
                if (bot && bot.runId === String(rId)) {
                    closeBotWebSockets(key)
                    if (bot.manuallyStopped || reason === 'stopped') {
                        bot.status = 'stopped'
                        return
                    }
                    bot.status = 'error'
                    bot.lastError = reason
                    bot.lastErrorAt = Date.now()
                    gwEvent({
                        level: 'WARN',
                        scope: `Bot:${bot.slug}`,
                        event: 'bot_exit',
                        message: `Задача бота «${bot.name}» в Pyodide завершилась (причина: ${reason}). Планирую автоподъём...`,
                        alert: reason !== 'no_entry',
                    })
                    if (reason !== 'no_entry') {
                        scheduleBotRevive(bot.enterpriseId, bot.moduleId, bot.slug, bot.entryOverride, `выход задачи (${reason})`)
                    }
                }
            })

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

            attachNodeNetworkBridges(py, (bKey: string) => {
                const bot = activeBots.get(bKey)
                if (bot) bot.lastHeartbeat = Date.now()
            })

            py.globals.set('gateway_cluster_enabled', Boolean(env.GATEWAY_CLUSTER_MODE))
            py.globals.set('gateway_check_lock', async (bKey: string, rId: string) => {
                return await isBotLockOwner(String(bKey), String(rId))
            })

            await py.runPythonAsync(GATEWAY_PYODIDE_BOOTSTRAP)

            const verStr = String(py.runPython('import sys; f"{sys.version_info[0]}.{sys.version_info[1]}"') || '3.12')
            const verParts = verStr.split('.').map(Number)
            if (verParts.length >= 2 && Number.isFinite(verParts[0]) && Number.isFinite(verParts[1])) {
                pyodideVersionTuple = [verParts[0], verParts[1]]
            }
            pyodideLockfilePkgs = getPyodideLockfilePackages(py)

            const setupFn = py.globals.get('_setup_gateway_base')
            try {
                setupFn(MOLOFLOW_DB_PY_SOURCE, AIOHTTP_WASM_TRANSPORT_PY)
            } finally {
                setupFn?.destroy?.()
            }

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
    const alreadyInPy = new Set<string>(
        Object.keys(py?.loadedPackages || {}).map(normalizePkgName)
    )

    const toLoad = packages
        .map(pkg => normalizePkgName(pkg))
        .filter(pkg =>
            pkg &&
            !WASM_BRIDGED_PACKAGES.has(pkg) &&
            !loadedPyodidePkgs.has(pkg) &&
            !alreadyInPy.has(pkg) &&
            pkg !== 'pydantic-core' &&
            (pyodideLockfilePkgs.size === 0 || pyodideLockfilePkgs.has(pkg))
        )

    if (!toLoad.length) {
        return
    }

    const prevSink = activePyodideStdoutSink
    activePyodideStdoutSink = pushLog
    try {
        pushLog(`[Gateway] Загрузка WASM-пакетов Pyodide: ${toLoad.join(', ')}...`)
        try {
            await py.loadPackage(toLoad)
            for (const pkg of toLoad) loadedPyodidePkgs.add(pkg)
            return
        } catch {
            // Если один из пакетов в батче не загрузился — грузим по одному
        }

        for (const pkg of toLoad) {
            try {
                await py.loadPackage(pkg)
                loadedPyodidePkgs.add(pkg)
            } catch (err: any) {
                pushLog(`[Gateway] Предупреждение загрузки WASM-пакета «${pkg}»: ${err?.message || err}`)
            }
        }
    } finally {
        activePyodideStdoutSink = prevSink
    }
}

function stageArchivesIntoPyodideFs(
    py: any,
    runTag: string,
    vendorZipBase64: string | undefined,
    extraWheels: Array<{ name: string; version: string; bytes: Uint8Array }>
): Array<{ tmpPath: string; label: string }> {
    const entries: Array<{ tmpPath: string; label: string }> = []
    try {
        py.FS.mkdir('/tmp')
    } catch {
        // already exists
    }

    if (vendorZipBase64 && vendorZipBase64.trim().length > 0) {
        try {
            const buf = Buffer.from(vendorZipBase64, 'base64')
            const tmpPath = `/tmp/${runTag}_vendor.zip`
            py.FS.writeFile(tmpPath, new Uint8Array(buf.buffer, buf.byteOffset, buf.byteLength))
            entries.push({tmpPath, label: `vendor.zip (${buf.byteLength} байт)`})
        } catch {
            // ignore broken vendor zip
        }
    }

    extraWheels.forEach((whl, idx) => {
        const tmpPath = `/tmp/${runTag}_whl_${idx}.whl`
        py.FS.writeFile(tmpPath, whl.bytes)
        entries.push({tmpPath, label: `${whl.name}==${whl.version} из PyPI`})
    })

    return entries
}

// ---------------------------------------------------------------------------
// Нативный Python 3 (если установлен на сервере хостинга)
// ---------------------------------------------------------------------------
export const PY_RUNNER_WRAPPER = String.raw`# _molo_runner.py
import asyncio
import inspect
import json
import os
import socket
import sys
import traceback

socket.setdefaulttimeout(90)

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
    await fs.mkdir(baseDir, {recursive: true})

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
        await fs.mkdir(path.dirname(fullPath), {recursive: true})
        await fs.writeFile(fullPath, file.code || '', 'utf8')
    }

    await fs.writeFile(path.join(baseDir, 'moloflow_db.py'), MOLOFLOW_DB_PY_SOURCE, 'utf8')
    await fs.writeFile(path.join(baseDir, '_molo_runner.py'), PY_RUNNER_WRAPPER, 'utf8')

    const entryFile = entryOverride ? normalizePyFileName(entryOverride, 'py') : mainFileName
    return {workDir: baseDir, entryFile}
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
// Вспомогательные функции завершения процессов, памяти и автоподъёма ботов
// ---------------------------------------------------------------------------
export function readProcessRssMb(pid?: number): number | null {
    if (!pid || pid <= 0 || process.platform !== 'linux') {
        return null
    }
    try {
        const status = nodeFs.readFileSync(`/proc/${pid}/status`, 'utf8')
        const match = status.match(/^VmRSS:\s*(\d+)\s*kB/m)
        if (match) {
            return Math.round(Number(match[1]) / 1024)
        }
    } catch {
        // Процесс уже завершился или нет /proc
    }
    return null
}

async function killChildProcessGracefully(child?: ChildProcessWithoutNullStreams, timeoutMs = 3000): Promise<void> {
    if (!child || child.exitCode !== null || child.signalCode !== null) {
        return
    }
    await new Promise<void>((resolve) => {
        let done = false
        const finish = () => {
            if (!done) {
                done = true
                clearTimeout(forceTimer)
                resolve()
            }
        }
        child.once('exit', finish)
        child.once('close', finish)

        try {
            child.kill('SIGTERM')
        } catch {
            finish()
            return
        }

        const forceTimer = setTimeout(() => {
            try {
                if (child.exitCode === null && child.signalCode === null) {
                    child.kill('SIGKILL')
                }
            } catch {
                // ignore
            }
            setTimeout(finish, 200).unref()
        }, timeoutMs)
        forceTimer.unref()
    })
}

function clearReviveTimer(key: string) {
    const t = reviveTimers.get(key)
    if (t) {
        clearTimeout(t)
        reviveTimers.delete(key)
    }
}

function nextBackoffMs(attempt: number): number {
    const steps = [3_000, 6_000, 15_000, 30_000, 60_000]
    return steps[Math.min(Math.max(attempt - 1, 0), steps.length - 1)]
}

function scheduleBotRevive(
    enterpriseId: string,
    moduleId: string,
    slug: string,
    entryOverride?: string,
    reason = 'сбой'
) {
    const key = botKey(enterpriseId, moduleId)
    if (reviveTimers.has(key) || !isBotLeader()) {
        return
    }
    const cur = activeBots.get(key)
    if (cur?.manuallyStopped) {
        return
    }

    const attempt = (reviveAttempts.get(key) || 0) + 1
    reviveAttempts.set(key, attempt)
    const delayMs = nextBackoffMs(attempt)

    gwLog('WARN', `Bot:${slug}`, `Автоподъём #${attempt} запланирован через ${Math.round(delayMs / 1000)}с (${reason})`)

    const timer = setTimeout(async () => {
        reviveTimers.delete(key)
        if (!isBotLeader()) return
        const latest = activeBots.get(key)
        if (latest?.manuallyStopped || latest?.status === 'running' || startingLocks.has(key)) {
            return
        }

        try {
            const endpointsCol = await getEndpoints()
            const ep = await endpointsCol.findOne({enterpriseId, slug, enabled: true})
                ?? await endpointsCol.findOne({enterpriseId, moduleId, enabled: true})
            if (!ep) {
                return
            }
            const fresh = await loadModuleBundleFromDb(enterpriseId, moduleId)
            const bundle = mergeBundleWithVendor(fresh, ep.moduleBundle)
            if (!bundle || bundle.format !== 'py') {
                return
            }
            await startGatewayPythonBot(bundle, ep.slug || slug, entryOverride ?? ep.file, {isRevive: true})
        } catch (err: any) {
            gwLog('ERROR', `Bot:${slug}`, `Ошибка при автоподъёме: ${err?.message || err}`)
            scheduleBotRevive(enterpriseId, moduleId, slug, entryOverride, 'повтор после ошибки подъёма')
        }
    }, delayMs)
    timer.unref()
    reviveTimers.set(key, timer)
}

// ---------------------------------------------------------------------------
// Запуск / остановка ботов и одноразовых скриптов
// ---------------------------------------------------------------------------
export async function startGatewayPythonBot(
    bundle: GatewayModuleBundle,
    slug: string,
    entryOverride?: string,
    opts: { isRevive?: boolean } = {}
): Promise<ManagedPythonBot> {
    const key = botKey(bundle.enterpriseId, bundle.moduleId)

    // Ботов запускает только лидер — иначе два сервера будут поллить один токен (Telegram 409 Conflict)
    if (!isBotLeader()) {
        return {
            key,
            runId: '',
            moduleId: bundle.moduleId,
            enterpriseId: bundle.enterpriseId,
            slug,
            name: bundle.name,
            engine: 'node-pyodide',
            restartCount: 0,
            status: 'stopped',
            startedAt: Date.now(),
            lastHeartbeat: Date.now(),
            logs: [`[Gateway] Инстанс ${INSTANCE_ID} в режиме standby — бот запускается на ведущем сервере`],
            lastError: 'standby',
        }
    }

    const inFlight = startingLocks.get(key)
    if (inFlight) {
        return inFlight
    }

    clearReviveTimer(key)
    const prevRestarts = activeBots.get(key)?.restartCount ?? 0
    const prevLogs = opts.isRevive ? (activeBots.get(key)?.logs.slice(-150) ?? []) : []

    const launchPromise = (async () => {
        await stopGatewayPythonBot(bundle.enterpriseId, bundle.moduleId, {silent: true})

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

        bundleFingerprints.set(key, computeBundleHash(bundle))

        const pyBin = findPythonExecutable()
        const mainFileName = normalizePyFileName(bundle.fileName || 'main', 'py')
        const entryFile = entryOverride ? normalizePyFileName(entryOverride, 'py') : mainFileName
        const logScope = `Bot:${slug || bundle.name}`

        const botState: ManagedPythonBot = {
            key,
            runId,
            moduleId: bundle.moduleId,
            enterpriseId: bundle.enterpriseId,
            slug,
            name: bundle.name,
            entryOverride,
            engine: pyBin ? 'native-python' : 'node-pyodide',
            pid: Math.floor(4000 + Math.random() * 5000),
            restartCount: opts.isRevive ? prevRestarts + 1 : prevRestarts,
            status: 'starting',
            startedAt: Date.now(),
            lastHeartbeat: Date.now(),
            logs: [...prevLogs],
            manuallyStopped: false,
        }

        const pushLog = (line: string, fromStderr = false) => {
            const clean = String(line || '').trimEnd()
            if (!clean) {
                return
            }
            botState.lastHeartbeat = Date.now()
            botState.logs.push(`[${new Date().toLocaleTimeString('ru-RU')}] ${clean}`)
            if (botState.logs.length > 300) {
                botState.logs.shift()
            }

            const upper = clean.toUpperCase()
            const level =
                fromStderr || upper.includes('CRITICAL ERROR') || upper.startsWith('ERROR') || upper.includes('| ERROR |') || upper.startsWith('TRACEBACK')
                    ? 'ERROR'
                    : upper.startsWith('WARN') || upper.includes('| WARNING |') || upper.startsWith('STDERR:')
                        ? 'WARN'
                        : 'INFO'
            gwLog(level, logScope, clean)
        }

        activeBots.set(key, botState)
        botLogSinks.set(key, pushLog)

        // ВАРИАНТ 1: Нативный Python 3
        if (pyBin) {
            try {
                const {workDir, entryFile: nativeEntry} = await prepareNativeWorkspace(bundle, entryOverride)
                const depsDir = await installNativeDependencies(pyBin, workDir, bundle.dependencies, pushLog)
                const dbToken = createInternalDbToken(bundle.enterpriseId, bundle.moduleId)
                const gatewayApiUrl = `http://127.0.0.1:${env.PORT}`

                const spawnNative = (isChildRestart = false) => {
                    if (botState.manuallyStopped || activeBots.get(key) !== botState || !isBotLeader()) {
                        return
                    }

                    const spawnStartedAt = Date.now()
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
                    botState.startedAt = spawnStartedAt
                    botState.lastHeartbeat = spawnStartedAt
                    botState.status = 'running'
                    if (isChildRestart) {
                        botState.restartCount++
                    }

                    gwEvent({
                        level: 'INFO',
                        scope: logScope,
                        event: isChildRestart || opts.isRevive ? 'bot_restarted' : 'bot_started',
                        message: `Бот «${bundle.name}» запущен (native-python, PID: ${child.pid}, перезапусков: ${botState.restartCount})`,
                        meta: {pid: child.pid, engine: 'native-python', restartCount: botState.restartCount},
                    })

                    child.stdout.on('data', chunk => String(chunk).split('\n').forEach(l => pushLog(l, false)))
                    child.stderr.on('data', chunk => String(chunk).split('\n').forEach(l => pushLog(l, true)))

                    let handledExit = false
                    const handleChildTermination = (code: number | null, signal: NodeJS.Signals | null, errMsg?: string) => {
                        if (handledExit) return
                        handledExit = true

                        if (botState.manuallyStopped || activeBots.get(key) !== botState) {
                            botState.status = 'stopped'
                            return
                        }

                        const ranForMs = Date.now() - spawnStartedAt
                        if (ranForMs > 60_000) {
                            reviveAttempts.set(key, 0)
                        }
                        const attempt = (reviveAttempts.get(key) || 0) + 1
                        reviveAttempts.set(key, attempt)
                        const delayMs = nextBackoffMs(attempt)

                        const reasonDesc = errMsg
                            ? `ошибка запуска: ${errMsg}`
                            : signal === 'SIGKILL'
                                ? 'убит системой (SIGKILL — вероятна нехватка памяти OOM)'
                                : signal
                                    ? `сигнал ${signal}`
                                    : `код выхода ${code}`

                        botState.status = 'error'
                        botState.lastError = reasonDesc
                        botState.lastErrorAt = Date.now()

                        gwEvent({
                            level: signal === 'SIGKILL' || (code !== 0 && code !== null) ? 'ERROR' : 'WARN',
                            scope: logScope,
                            event: 'bot_crashed',
                            message: `Процесс бота «${bundle.name}» остановился (${reasonDesc}). Автоподъём #${attempt} через ${Math.round(delayMs / 1000)}с...`,
                            meta: {code, signal, ranForSec: Math.round(ranForMs / 1000), attempt},
                            alert: attempt === 1 || attempt % 5 === 0,
                        })

                        const timer = setTimeout(async () => {
                            reviveTimers.delete(key)
                            if (
                                !botState.manuallyStopped &&
                                activeBots.get(key) === botState &&
                                await isBotLockOwner(key, runId)
                            ) {
                                spawnNative(true)
                            }
                        }, delayMs)
                        timer.unref()
                        reviveTimers.set(key, timer)
                    }

                    child.on('error', err => handleChildTermination(null, null, err.message))
                    child.on('exit', (code, signal) => handleChildTermination(code, signal))
                }

                spawnNative(false)
                return botState
            } catch (err: any) {
                botState.status = 'error'
                botState.lastError = err?.message || String(err)
                botState.lastErrorAt = Date.now()
                gwEvent({
                    level: 'ERROR',
                    scope: logScope,
                    event: 'bot_start_failed',
                    message: `Ошибка подготовки бота «${bundle.name}»: ${botState.lastError}`,
                    alert: true,
                })
                scheduleBotRevive(bundle.enterpriseId, bundle.moduleId, slug, entryOverride, 'ошибка подготовки')
                return botState
            }
        }

        // ВАРИАНТ 2: Node-Pyodide с реальными пакетами PyPI + WASM-пакетами из lockfile
        try {
            const py = await getGatewayPyodide()

            const {pyodidePackages, extraWheels} = await resolvePyodideDeps(
                bundle.dependencies,
                bundle.pyodidePackages,
                pushLog,
                {
                    pyVersion: pyodideVersionTuple,
                    lockfilePackages: pyodideLockfilePkgs,
                }
            )

            await ensurePyodideNativePackages(py, pyodidePackages, pushLog)

            const stagedArchives = stageArchivesIntoPyodideFs(
                py,
                `bot_${runId.slice(0, 8)}`,
                bundle.vendorZipBase64,
                extraWheels
            )

            const allFiles = [
                {path: mainFileName, code: bundle.code || ''},
                ...(mainFileName !== 'main.py' ? [{path: 'main.py', code: bundle.code || ''}] : []),
                ...(bundle.files || []).map(file => ({
                    path: normalizePyFileName(file.path || file.name, file.format || 'py'),
                    code: file.code || '',
                })),
            ]

            const launchFn = py.globals.get('_launch_bot_in_pyodide')
            let launchedOk = false
            try {
                launchedOk = Boolean(await launchFn(
                    key,
                    runId,
                    bundle.enterpriseId,
                    entryFile,
                    JSON.stringify(allFiles),
                    JSON.stringify(stagedArchives)
                ))
            } finally {
                launchFn?.destroy?.()
            }

            if (!launchedOk) {
                botState.status = 'error'
                botState.lastError = `Входной файл ${entryFile} не найден`
                botState.lastErrorAt = Date.now()
                return botState
            }

            botState.status = 'running'
            reviveAttempts.set(key, 0)
            gwEvent({
                level: 'INFO',
                scope: logScope,
                event: opts.isRevive ? 'bot_restarted' : 'bot_started',
                message: `Бот «${bundle.name}» запущен (node-pyodide, перезапусков: ${botState.restartCount})`,
                meta: {engine: 'node-pyodide', restartCount: botState.restartCount},
            })
            return botState
        } catch (err: any) {
            botState.status = 'error'
            botState.lastError = err?.message || String(err)
            botState.lastErrorAt = Date.now()
            gwEvent({
                level: 'ERROR',
                scope: logScope,
                event: 'bot_start_failed',
                message: `Ошибка запуска бота «${bundle.name}» в Pyodide: ${botState.lastError}`,
                alert: true,
            })
            scheduleBotRevive(bundle.enterpriseId, bundle.moduleId, slug, entryOverride, 'ошибка старта Pyodide')
            return botState
        }
    })().finally(() => {
        startingLocks.delete(key)
    })

    startingLocks.set(key, launchPromise)
    return launchPromise
}

export async function stopGatewayPythonBot(
    enterpriseId: string,
    moduleId: string,
    opts: { silent?: boolean } = {}
): Promise<boolean> {
    const key = botKey(enterpriseId, moduleId)
    clearReviveTimer(key)
    const existing = activeBots.get(key)

    if (existing) {
        existing.manuallyStopped = true
        existing.status = 'stopped'
        if (!opts.silent) {
            gwEvent({
                level: 'INFO',
                scope: `Bot:${existing.slug}`,
                event: 'bot_stopped',
                message: `Бот «${existing.name}» остановлен`,
            })
        }
        await killChildProcessGracefully(existing.process)
    }

    closeBotWebSockets(key)

    if (pyodideInstancePromise) {
        try {
            const py = await pyodideInstancePromise
            const stopFn = py.globals.get('_stop_bot_task_async')
            try {
                await stopFn?.(key)
            } finally {
                stopFn?.destroy?.()
            }
        } catch {
            // ignore
        }
    }

    botLogSinks.delete(key)
    activeBots.delete(key)
    return true
}

export async function restartGatewayPythonBot(
    enterpriseId: string,
    moduleId: string,
    reason = 'плановый перезапуск'
): Promise<boolean> {
    const key = botKey(enterpriseId, moduleId)
    const existing = activeBots.get(key)
    if (!existing || startingLocks.has(key)) {
        return false
    }

    gwEvent({
        level: 'WARN',
        scope: `Bot:${existing.slug}`,
        event: 'bot_restart_triggered',
        message: `Перезапуск бота «${existing.name}»: ${reason}`,
        alert: true,
    })

    const endpointsCol = await getEndpoints()
    const ep = await endpointsCol.findOne({enterpriseId, slug: existing.slug, enabled: true})
        ?? await endpointsCol.findOne({enterpriseId, moduleId, enabled: true})
    const fresh = await loadModuleBundleFromDb(enterpriseId, moduleId)
    const bundle = mergeBundleWithVendor(fresh, ep?.moduleBundle)
    if (!bundle) {
        return false
    }

    await startGatewayPythonBot(bundle, existing.slug, existing.entryOverride ?? ep?.file, {isRevive: true})
    return true
}

export async function stopAllGatewayBots(reason = 'shutdown'): Promise<number> {
    const entries = [...activeBots.values()]
    for (const bot of entries) {
        gwLog('INFO', `Bot:${bot.slug}`, `Остановка бота (${reason})`)
        try {
            await stopGatewayPythonBot(bot.enterpriseId, bot.moduleId, {silent: true})
        } catch {
            // ignore
        }
    }
    return entries.length
}

export function getGatewayBotStatus(enterpriseId: string, moduleId: string) {
    const bot = activeBots.get(botKey(enterpriseId, moduleId))
    if (!bot) {
        if (!isBotLeader()) {
            return {
                running: false,
                status: 'standby',
                instance: INSTANCE_ID,
                message: 'Этот инстанс Gateway в резерве, бот работает на ведущем сервере',
            }
        }
        return null
    }
    return {
        running: bot.status === 'running' || bot.status === 'starting',
        status: bot.status,
        engine: bot.engine,
        pid: bot.pid,
        memoryMb: bot.memoryMb ?? null,
        restartCount: bot.restartCount,
        name: bot.name,
        slug: bot.slug,
        startedAt: bot.startedAt,
        lastHeartbeat: bot.lastHeartbeat,
        uptimeSeconds: Math.floor((Date.now() - bot.startedAt) / 1000),
        lastError: bot.lastError || null,
        logs: bot.logs.slice(-60),
    }
}

export function getAllGatewayBotsDetails(includeLogs = false) {
    return [...activeBots.values()].map(bot => ({
        enterpriseId: bot.enterpriseId,
        moduleId: bot.moduleId,
        name: bot.name,
        slug: bot.slug,
        status: bot.status,
        engine: bot.engine,
        pid: bot.pid,
        memoryMb: bot.memoryMb ?? null,
        restartCount: bot.restartCount,
        uptimeSeconds: Math.floor((Date.now() - bot.startedAt) / 1000),
        lastActivitySecondsAgo: Math.floor((Date.now() - bot.lastHeartbeat) / 1000),
        lastError: bot.lastError || null,
        ...(includeLogs ? {logs: bot.logs.slice(-60)} : {}),
    }))
}

export function getAllGatewayBotsSummary() {
    let running = 0
    let starting = 0
    let errored = 0
    let childrenRssMb = 0
    for (const bot of activeBots.values()) {
        if (bot.status === 'running') running++
        else if (bot.status === 'starting') starting++
        else if (bot.status === 'error') errored++
        if (bot.memoryMb) childrenRssMb += bot.memoryMb
    }
    return {
        total: activeBots.size,
        running,
        starting,
        errored,
        childrenRssMb,
        items: getAllGatewayBotsDetails(false),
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

    const runKey = `once_${bundle.enterpriseId}_${bundle.moduleId}_${Date.now()}`
    botLogSinks.set(runKey, pushLog)
    try {
        const py = await getGatewayPyodide()
        const mainFileName = normalizePyFileName(bundle.fileName || 'main', 'py')
        const entryFile = entryOverride ? normalizePyFileName(entryOverride, 'py') : mainFileName

        const {pyodidePackages, extraWheels} = await resolvePyodideDeps(
            bundle.dependencies,
            bundle.pyodidePackages,
            pushLog,
            {
                pyVersion: pyodideVersionTuple,
                lockfilePackages: pyodideLockfilePkgs,
            }
        )
        await ensurePyodideNativePackages(py, pyodidePackages, pushLog)

        const stagedArchives = stageArchivesIntoPyodideFs(
            py,
            runKey,
            bundle.vendorZipBase64,
            extraWheels
        )

        const allFiles = [
            {path: mainFileName, code: bundle.code || ''},
            ...(bundle.files || []).map(file => ({
                path: normalizePyFileName(file.path || file.name, file.format || 'py'),
                code: file.code || '',
            })),
        ]

        const runFn = py.globals.get('_run_script_once_in_pyodide')
        let raw: any
        try {
            raw = await runFn(
                runKey,
                bundle.enterpriseId,
                entryFile,
                JSON.stringify(allFiles),
                JSON.stringify(context || {}),
                JSON.stringify(stagedArchives)
            )
        } finally {
            runFn?.destroy?.()
        }

        const parsed = JSON.parse(String(raw) || '{}')
        return {
            ok: !!parsed.ok,
            result: parsed.result ?? null,
            logs,
            error: parsed.error,
        }
    } catch (err: any) {
        return {ok: false, result: null, logs, error: err?.message || String(err)}
    } finally {
        botLogSinks.delete(runKey)
    }
}

function computeBundleHash(bundle: GatewayModuleBundle): string {
    const filesPart = [...(bundle.files || [])]
        .sort((a, b) => String(a.path || a.name).localeCompare(String(b.path || b.name)))
        .map(file => `${file.path || file.name}:${file.code?.length || 0}:${file.code || ''}`)
        .join('|')
    const depsPart = computeDepsHash(bundle.dependencies)
    return `${bundle.code || ''}::${filesPart}::${depsPart}`
}

/**
 * Быстрая проверка живых ботов В ПАМЯТИ (ноль запросов к БД в штатном режиме!).
 * Отслеживает тихую смерть процессов/задач Pyodide и перерасход RAM отдельными Python-ботами.
 */
export async function checkActiveBotsInMemory(): Promise<{ childrenRssMb: number; usesPyodide: boolean }> {
    if (!isBotLeader()) {
        return {childrenRssMb: 0, usesPyodide: Boolean(pyodideInstancePromise)}
    }

    let pyodideAliveSet: Set<string> | null = null
    if (pyodideInstancePromise) {
        try {
            const py = await pyodideInstancePromise
            const fn = py.globals.get('_get_alive_pyodide_bots')
            try {
                const raw = fn?.()
                if (raw) {
                    pyodideAliveSet = new Set<string>(JSON.parse(String(raw)))
                }
            } finally {
                fn?.destroy?.()
            }
        } catch {
            // ignore
        }
    }

    let childrenRssMb = 0

    for (const [key, bot] of activeBots.entries()) {
        if (bot.manuallyStopped || bot.status === 'starting' || startingLocks.has(key)) {
            continue
        }

        if (bot.status === 'running' && Date.now() - bot.startedAt > 60_000) {
            reviveAttempts.set(key, 0)
        }

        // Если бот застрял в error без запланированного таймера подъёма — планируем подъём
        if (bot.status === 'error' && !reviveTimers.has(key) && bot.lastError !== 'no_entry') {
            scheduleBotRevive(bot.enterpriseId, bot.moduleId, bot.slug, bot.entryOverride, 'восстановление из статуса error')
            continue
        }

        if (bot.engine === 'native-python') {
            const proc = bot.process
            if (!proc || proc.exitCode !== null || proc.signalCode !== null) {
                if (bot.status === 'running' && !reviveTimers.has(key)) {
                    bot.status = 'error'
                    bot.lastError = 'процесс неожиданно исчез'
                    bot.lastErrorAt = Date.now()
                    scheduleBotRevive(bot.enterpriseId, bot.moduleId, bot.slug, bot.entryOverride, 'процесс завершился')
                }
                continue
            }

            const rss = readProcessRssMb(bot.pid)
            if (rss !== null) {
                bot.memoryMb = rss
                childrenRssMb += rss

                if (env.BOT_MAX_MEMORY_MB > 0 && rss > env.BOT_MAX_MEMORY_MB) {
                    gwEvent({
                        level: 'WARN',
                        scope: `Bot:${bot.slug}`,
                        event: 'bot_memory_limit',
                        message: `Бот «${bot.name}» превысил лимит памяти (${rss} MB > ${env.BOT_MAX_MEMORY_MB} MB) — перезапускаю бота для сброса памяти`,
                        meta: {rssMb: rss, limitMb: env.BOT_MAX_MEMORY_MB},
                        alert: true,
                    })
                    void restartGatewayPythonBot(bot.enterpriseId, bot.moduleId, `превышение памяти (${rss} MB)`)
                }
            }
        } else if (bot.engine === 'node-pyodide' && bot.status === 'running' && pyodideAliveSet) {
            if (!pyodideAliveSet.has(key) && !reviveTimers.has(key)) {
                bot.status = 'error'
                bot.lastError = 'задача Pyodide завершилась'
                bot.lastErrorAt = Date.now()
                gwEvent({
                    level: 'WARN',
                    scope: `Bot:${bot.slug}`,
                    event: 'bot_task_dead',
                    message: `Обнаружена остановка фоновой задачи бота «${bot.name}» — выполняю автоподъём`,
                    alert: true,
                })
                scheduleBotRevive(bot.enterpriseId, bot.moduleId, bot.slug, bot.entryOverride, 'задача Pyodide не активна')
            }
        }
    }

    return {childrenRssMb, usesPyodide: Boolean(pyodideInstancePromise)}
}

/**
 * Перезапуск движка Pyodide внутри текущего процесса Node.js (сброс WASM-памяти без падения HTTP-шлюза).
 */
export async function recyclePyodideRuntime(reason: string): Promise<void> {
    if (!pyodideInstancePromise) {
        return
    }
    gwEvent({
        level: 'WARN',
        scope: 'Gateway',
        event: 'pyodide_recycle',
        message: `Сброс среды Pyodide для освобождения памяти (${reason})...`,
        alert: true,
    })

    const pyBots = [...activeBots.values()].filter(b => b.engine === 'node-pyodide' && !b.manuallyStopped)
    for (const bot of pyBots) {
        await stopGatewayPythonBot(bot.enterpriseId, bot.moduleId, {silent: true})
    }

    closeBotWebSockets()
    pyodideInstancePromise = null
    loadedPyodidePkgs.clear()
    pyodideLockfilePkgs.clear()
    ;(globalThis as any).gc?.()

    await ensureGatewayBotsAlive(true)
}

export async function restartHeaviestNativeBot(reason: string): Promise<boolean> {
    let heaviest: ManagedPythonBot | null = null
    for (const bot of activeBots.values()) {
        if (bot.engine === 'native-python' && bot.status === 'running' && !bot.manuallyStopped) {
            const rss = bot.memoryMb ?? readProcessRssMb(bot.pid) ?? 0
            bot.memoryMb = rss
            if (!heaviest || rss > (heaviest.memoryMb ?? 0)) {
                heaviest = bot
            }
        }
    }
    if (!heaviest) {
        return false
    }
    return await restartGatewayPythonBot(heaviest.enterpriseId, heaviest.moduleId, reason)
}

export function startBotHotReloadWatcher() {
    if (hotReloadStarted) return
    hotReloadStarted = true

    setInterval(async () => {
        if (!isBotLeader()) return
        for (const [key, bot] of activeBots.entries()) {
            if (bot.manuallyStopped || bot.status === 'starting' || startingLocks.has(key)) {
                continue
            }
            try {
                // Сначала проверяем лёгкую метку updatedAt (~50 байт), не выгружая мегабайты кода из БД
                const tenantDb = await getTenantDb(bot.enterpriseId)
                const meta: any = await tenantDb.collection('modules').findOne(
                    {_id: new ObjectId(bot.moduleId), isActive: {$ne: false}},
                    {projection: {updatedAt: 1}}
                )
                if (!meta) continue

                const updatedTs = meta.updatedAt ? new Date(meta.updatedAt).getTime() : 0
                const prevTs = moduleUpdatedAtCache.get(key)
                if (prevTs !== undefined && updatedTs > 0 && updatedTs === prevTs) {
                    continue
                }
                if (updatedTs > 0) {
                    moduleUpdatedAtCache.set(key, updatedTs)
                }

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
                    gwEvent({
                        level: 'INFO',
                        scope: `Bot:${bot.slug}`,
                        event: 'bot_hot_reload',
                        message: `Обнаружено обновление кода/зависимостей модуля «${fresh.name}» — горячий перезапуск...`,
                    })
                    void startGatewayPythonBot(fresh, bot.slug, bot.entryOverride)
                }
            } catch {
                // ignore
            }
        }
    }, 20_000).unref()
}

export async function initGatewayPythonBots() {
    if (!isBotLeader()) {
        return
    }
    try {
        await ensureGatewayBotsAlive(true)
        startBotHotReloadWatcher()
    } catch (err: any) {
        gwLog('ERROR', 'Gateway', `Ошибка первичной инициализации ботов: ${err?.message || err}`)
    }
}

export async function ensureGatewayBotsAlive(force = false): Promise<{ checked: number; revived: number }> {
    if (!isBotLeader()) {
        return {checked: 0, revived: 0}
    }
    if (aliveCheckInFlight) {
        return aliveCheckInFlight
    }
    if (!force && Date.now() - lastAliveCheckAt < 60_000) {
        return {checked: activeBots.size, revived: 0}
    }
    lastAliveCheckAt = Date.now()

    aliveCheckInFlight = (async () => {
        let checked = 0
        let revived = 0

        try {
            const endpointsCol = await getEndpoints()
            // Запрашиваем только лёгкие метаданные без тяжёлого moduleBundle (экономия RAM и трафика БД!)
            const published = await endpointsCol
                .find(
                    {enabled: true},
                    {projection: {enterpriseId: 1, slug: 1, moduleId: 1, file: 1, format: 1, isBot: 1, name: 1}}
                )
                .toArray()

            // Эндпоинт сняли с публикации — останавливаем бота
            const publishedKeys = new Set(
                published
                    .filter(ep => ep.enterpriseId && ep.moduleId)
                    .map(ep => botKey(ep.enterpriseId, String(ep.moduleId)))
            )
            for (const bot of [...activeBots.values()]) {
                if (!publishedKeys.has(bot.key) && !startingLocks.has(bot.key)) {
                    gwEvent({
                        level: 'INFO',
                        scope: `Bot:${bot.slug}`,
                        event: 'bot_unpublished',
                        message: `Эндпоинт «${bot.slug}» снят с публикации — остановка бота`,
                    })
                    await stopGatewayPythonBot(bot.enterpriseId, bot.moduleId, {silent: true})
                }
            }

            for (const ep of published) {
                if (!isBotLeader()) {
                    break
                }
                if (!ep.enterpriseId || !ep.moduleId) {
                    continue
                }
                if (ep.format && ep.format !== 'py') {
                    continue
                }

                const key = botKey(ep.enterpriseId, String(ep.moduleId))
                const existing = activeBots.get(key)

                // Бот уже работает, запускается или ждёт планового автоподъёма — не трогаем и не качаем код из БД!
                if (existing?.status === 'running') {
                    checked++
                    continue
                }
                if (
                    existing?.manuallyStopped ||
                    existing?.status === 'starting' ||
                    startingLocks.has(key) ||
                    reviveTimers.has(key) ||
                    existing?.lastError === 'no_entry'
                ) {
                    continue
                }

                // Только для отсутствующего/упавшего бота подгружаем полный бандл и запускаем
                const fullEp = await endpointsCol.findOne({enterpriseId: ep.enterpriseId, slug: ep.slug, enabled: true})
                const fresh = await loadModuleBundleFromDb(ep.enterpriseId, String(ep.moduleId))
                const bundle = mergeBundleWithVendor(fresh, fullEp?.moduleBundle)
                if (!bundle || bundle.format !== 'py') {
                    continue
                }

                if (!(ep.isBot || fullEp?.isBot || isBotPythonCode(bundle.code, bundle.files))) {
                    continue
                }

                checked++
                revived++
                bundleFingerprints.set(key, computeBundleHash(bundle))
                await startGatewayPythonBot(bundle, ep.slug, ep.file, {isRevive: Boolean(existing)})
            }
        } catch (err: any) {
            gwLog('ERROR', 'Gateway', `Ошибка сверки списка ботов: ${err?.message || err}`)
        }

        return {checked, revived}
    })().finally(() => {
        aliveCheckInFlight = null
    })

    return aliveCheckInFlight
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
                    signal: AbortSignal.timeout(10000),
                })
                if (!res.ok) {
                    gwLog('WARN', 'Gateway', `Самопинг ${cleanUrl}/health вернул HTTP ${res.status}`)
                }
            } catch (err: any) {
                gwLog('WARN', 'Gateway', `Ошибка самопинга ${cleanUrl}/health: ${err?.message || err}`)
            }
        }
    }, 4 * 60 * 1000).unref()
}