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
import {getGatewayInstanceId, isGatewayLeader} from './clusterManager.js'
import {getMemorySnapshot} from './memoryMonitor.js'

// Защита от EACCES на read-only корневых ФС контейнеров
try {
    const origPromisesWriteFile = nodeFs.promises.writeFile
    // @ts-ignore
    nodeFs.promises.writeFile = async function (file: any, data: any, options: any) {
        try {
            return await origPromisesWriteFile.call(this, file, data, options)
        } catch (err: any) {
            if (err?.code === 'EACCES' || err?.code === 'EROFS' || String(err?.message || '').includes('permission denied')) {
                return
            }
            throw err
        }
    }
} catch {
}

export type BotStatus = 'starting' | 'running' | 'stalled' | 'restarting' | 'stopped' | 'error'

export interface ManagedPythonBot {
    key: string
    runId: string
    moduleId: string
    enterpriseId: string
    slug: string
    name: string
    entryFile?: string
    engine: 'native-python' | 'node-pyodide'
    pid?: number
    status: BotStatus
    startedAt: number
    lastHeartbeat: number
    lastActivityAt: number
    restartCount: number
    restartTimestamps: number[]
    nextRestartAllowedAt: number
    logs: string[]
    lastError?: string
    process?: ChildProcessWithoutNullStreams
    manuallyStopped?: boolean
}

const MAX_LOG_LINES = 120
const WORKSPACE_ROOT_HOST = path.join(os.tmpdir(), 'moloflow_py_workspaces')
const WHEEL_CACHE_DIR = path.join(os.tmpdir(), 'moloflow_wheel_cache')
const PYODIDE_MOUNT_POINT = '/mnt_gw'

const activeBots = new Map<string, ManagedPythonBot>()
const startingLocks = new Map<string, Promise<ManagedPythonBot>>()
const bundleFingerprints = new Map<string, string>()

// Лёгкий мета-кэш PyPI с TTL и жёстким лимитом записей (никаких base64-колёс в RAM!)
const gatewayPypiMetaCache = new Map<string, { at: number; data: any }>()
const MAX_PYPI_META_ENTRIES = 120
const loadedPyodidePackages = new Set<string>()

let detectedPythonBin: string | null | undefined = undefined
let pyodideInstancePromise: Promise<any> | null = null
let supervisorTimer: ReturnType<typeof setInterval> | null = null
let hotReloadTimer: ReturnType<typeof setInterval> | null = null
let selfPingTimer: ReturnType<typeof setInterval> | null = null
let reconcileInFlight: Promise<{
    checked: number;
    revived: number;
    stalled: number;
    skippedReason?: string
}> | null = null
let initialBootCompleted = false
let isShuttingDown = false

const PYODIDE_NATIVE_PACKAGES = new Set([
    'pydantic', 'pydantic-core',
    'numpy', 'pandas', 'scipy', 'matplotlib', 'pillow', 'lxml',
    'cryptography', 'cffi', 'bcrypt', 'pynacl', 'pyyaml', 'regex',
    'orjson', 'ujson', 'markupsafe', 'msgpack', 'greenlet',
    'yarl', 'multidict', 'frozenlist', 'propcache',
])

const WASM_BRIDGED_PACKAGES = new Set(['aiohttp'])

const STDLIB_IGNORED = new Set([
    'moloflow-db', 'sys', 'os', 'asyncio', 'json', 'logging',
    'typing', 're', 'datetime', 'time', 'math', 'collections',
    'inspect', 'traceback', 'dataclasses', 'pathlib', 'urllib', 'http', 'ssl', 'socket',
])

function botKey(enterpriseId: string, moduleId: string): string {
    return `${String(enterpriseId).trim()}_${String(moduleId).trim()}`
}

function normalizePkgName(name: string): string {
    return String(name || '').trim().toLowerCase().replace(/[-_.]+/g, '-')
}

function computeDepsHash(deps: Record<string, string> | undefined | null): string {
    const entries = Object.entries(deps || {})
        .map(([k, v]) => `${normalizePkgName(k)}=${String(v || '').trim()}`)
        .sort()
    return entries.join('|')
}

function computeBundleHash(bundle: GatewayModuleBundle): string {
    const h = crypto.createHash('sha256')
    h.update(bundle.code || '')
    h.update(computeDepsHash(bundle.dependencies))
    for (const f of (bundle.files || []).slice().sort((a, b) => (a.path || a.name).localeCompare(b.path || b.name))) {
        h.update(f.path || f.name || '')
        h.update(f.code || '')
    }
    return h.digest('hex')
}

function appendBotLog(bot: ManagedPythonBot, line: string) {
    const clean = String(line || '').trim()
    if (!clean) return
    bot.logs.push(`[${new Date().toISOString()}] ${clean}`)
    if (bot.logs.length > MAX_LOG_LINES) {
        bot.logs.splice(0, bot.logs.length - MAX_LOG_LINES)
    }
    bot.lastActivityAt = Date.now()
}

export function isInitialBootCompleted(): boolean {
    return initialBootCompleted
}

export function mergeBundleWithVendor(
    fresh: GatewayModuleBundle | null | undefined,
    fallback: GatewayModuleBundle | null | undefined
): GatewayModuleBundle | null {
    if (!fresh && !fallback) return null
    if (!fresh) return fallback!
    if (!fallback) return fresh

    const sameDeps = computeDepsHash(fresh.dependencies) === computeDepsHash(fallback.dependencies)
    return {
        ...fresh,
        vendorZipBase64: fresh.vendorZipBase64 || (sameDeps ? fallback.vendorZipBase64 : undefined),
        pyodidePackages: (fresh.pyodidePackages && fresh.pyodidePackages.length)
            ? fresh.pyodidePackages
            : (sameDeps ? fallback.pyodidePackages : undefined),
        resolvedDependencies: fresh.resolvedDependencies || (sameDeps ? fallback.resolvedDependencies : undefined),
    }
}

// ---------------------------------------------------------------------------
// Распределённая блокировка бота в MongoDB (с TTL для восстановления после OOM)
// ---------------------------------------------------------------------------
async function acquireBotLock(bKey: string, runId: string): Promise<void> {
    try {
        const db = await connectDatabase()
        await db.collection('gateway_bot_locks').updateOne(
            {_id: bKey as any},
            {
                $set: {
                    runId,
                    instanceId: getGatewayInstanceId(),
                    updatedAt: new Date(),
                }
            },
            {upsert: true}
        )
    } catch {
    }
}

async function releaseBotLock(bKey: string, runId: string): Promise<void> {
    try {
        const db = await connectDatabase()
        await db.collection('gateway_bot_locks').deleteOne({_id: bKey as any, runId})
    } catch {
    }
}

async function isBotLockOwner(bKey: string, runId: string): Promise<boolean> {
    if (!isGatewayLeader() || isShuttingDown) return false
    const memBot = activeBots.get(bKey)
    if (!memBot || memBot.manuallyStopped || memBot.runId !== runId) {
        return false
    }
    if (env.GATEWAY_CLUSTER_MODE === 'single') {
        return true
    }
    try {
        const db = await connectDatabase()
        const doc: any = await db.collection('gateway_bot_locks').findOne({_id: bKey as any})
        if (doc && doc.runId && doc.runId !== runId) {
            return false
        }
        return true
    } catch {
        return true
    }
}

export function findPythonExecutable(): string | null {
    if (env.GATEWAY_PYTHON_ENGINE === 'pyodide') return null
    if (detectedPythonBin !== undefined) return detectedPythonBin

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
        }
    }
    detectedPythonBin = null
    return null
}

export function isBotPythonCode(code: string, files: Array<{ code?: string }> = []): boolean {
    const combined = [code, ...files.map(f => f.code || '')].join('\n')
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
    let p = String(rawPath || 'main.py').trim().replace(/\\/g, '/').replace(/^\.?\/+/, '')
    if (!/\.[a-z0-9]+$/i.test(p)) {
        p += `.${format || 'py'}`
    }
    return p
}

export async function loadModuleBundleFromDb(enterpriseId: string, moduleId: string): Promise<GatewayModuleBundle | null> {
    if (!enterpriseId || !moduleId || !/^[a-f0-9]{24}$/i.test(moduleId)) return null
    const tenantDb = await getTenantDb(enterpriseId)
    const mod: any = await tenantDb.collection('modules').findOne({
        _id: new ObjectId(moduleId),
        isActive: {$ne: false}
    })
    if (!mod) return null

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
        files: Array.isArray(mod.files) ? mod.files.map((f: any) => ({
            name: String(f.name || f.path || ''),
            path: String(f.path || f.name || ''),
            format: String(f.format || 'py'),
            code: String(f.code || ''),
            isServerFile: !!f.isServerFile
        })) : [],
        dependencies: deps
    }
}

// ---------------------------------------------------------------------------
// 1. MoloDB-клиент с изоляцией тенантов через contextvars.ContextVar
// ---------------------------------------------------------------------------
export const MOLOFLOW_DB_PY_SOURCE = String.raw`# moloflow_db.py
import asyncio
import contextvars
import json
import os
import sys

_CURRENT_ENTERPRISE = contextvars.ContextVar("molo_enterprise_id", default="")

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
    def _target(t):
        return {"id": t} if isinstance(t, str) else {"filter": t or {}}

    def _resolve_enterprise(self):
        return _CURRENT_ENTERPRISE.get() or self._client.enterprise or os.environ.get("MOLO_ENTERPRISE_ID", "")

    async def _acall(self, body):
        main_mod = sys.modules.get("__main__")
        bridge_fn = getattr(main_mod, "gateway_db_op", None)
        ent = self._resolve_enterprise()
        if bridge_fn:
            raw = await bridge_fn(
                ent,
                self._db,
                self._name,
                json.dumps(body, ensure_ascii=False)
            )
            res = json.loads(str(raw) or "{}")
            if not res.get("success", True):
                raise MoloDBError(res.get("message") or "MoloDB Error")
            return res

        url = (os.environ.get("MOLO_API_URL") or "http://127.0.0.1:4000").rstrip("/")
        token = os.environ.get("MOLO_DB_TOKEN", "")

        def _do_http():
            import urllib.request
            from urllib.parse import quote
            req = urllib.request.Request(
                f"{url}/api/v1/internal/molodb/{quote(str(ent), safe='')}/{quote(str(self._db), safe='')}/{quote(str(self._name), safe='')}",
                data=json.dumps(body, ensure_ascii=False).encode("utf-8"),
                headers={"Content-Type": "application/json", "x-molo-db-token": token},
                method="POST",
            )
            try:
                with urllib.request.urlopen(req, timeout=25) as res:
                    return json.loads(res.read().decode("utf-8"))
            except Exception as e:
                raise MoloDBError(f"MoloDB error: {e}") from None

        return await asyncio.to_thread(_do_http)

    def _call(self, body):
        return asyncio.run(self._acall(body))

    async def afind(self, filter=None, sort=None, limit=50, skip=0, search=None):
        body = {"op": "find", "filter": filter or {}, "limit": limit, "skip": skip, "withTotal": False}
        if sort: body["sort"] = sort
        if search: body["search"] = search
        return (await self._acall(body)).get("items", [])

    def find(self, *a, **k):
        body = {"op": "find", "filter": a[0] if a else k.get("filter", {}), "limit": k.get("limit", 50), "skip": k.get("skip", 0), "withTotal": False}
        if "sort" in k: body["sort"] = k["sort"]
        if "search" in k: body["search"] = k["search"]
        return self._call(body).get("items", [])

    async def apage(self, filter=None, sort=None, limit=50, skip=0, search=None):
        body = {"op": "find", "filter": filter or {}, "limit": limit, "skip": skip}
        if sort: body["sort"] = sort
        if search: body["search"] = search
        r = await self._acall(body)
        return {"items": r.get("items", []), "total": r.get("total"), "limit": r.get("limit"), "skip": r.get("skip")}

    def page(self, filter=None, sort=None, limit=50, skip=0, search=None):
        body = {"op": "find", "filter": filter or {}, "limit": limit, "skip": skip}
        if sort: body["sort"] = sort
        if search: body["search"] = search
        r = self._call(body)
        return {"items": r.get("items", []), "total": r.get("total"), "limit": r.get("limit"), "skip": r.get("skip")}

    async def afind_one(self, filter=None, sort=None):
        body = {"op": "findOne", "filter": filter or {}}
        if sort: body["sort"] = sort
        return (await self._acall(body)).get("item")

    def find_one(self, filter=None, sort=None):
        body = {"op": "findOne", "filter": filter or {}}
        if sort: body["sort"] = sort
        return self._call(body).get("item")

    async def aget(self, id):
        return (await self._acall({"op": "get", "id": id})).get("item")

    def get(self, id):
        return self._call({"op": "get", "id": id}).get("item")

    async def acount(self, filter=None):
        return (await self._acall({"op": "count", "filter": filter or {}})).get("count", 0)

    def count(self, filter=None):
        return self._call({"op": "count", "filter": filter or {}}).get("count", 0)

    async def ainsert(self, doc):
        return (await self._acall({"op": "insert", "doc": doc})).get("item")

    def insert(self, doc):
        return self._call({"op": "insert", "doc": doc}).get("item")

    async def ainsert_many(self, docs):
        return (await self._acall({"op": "insertMany", "docs": docs})).get("items", [])

    def insert_many(self, docs):
        return self._call({"op": "insertMany", "docs": docs}).get("items", [])

    async def aupdate(self, target, patch=None, inc=None, unset=None, many=False, upsert=False):
        body = {"op": "update", "patch": patch or {}, "many": many, "upsert": upsert, **self._target(target)}
        if inc: body["inc"] = inc
        if unset: body["unset"] = unset
        r = await self._acall(body)
        r.pop("success", None)
        return r

    def update(self, target, patch=None, inc=None, unset=None, many=False, upsert=False):
        body = {"op": "update", "patch": patch or {}, "many": many, "upsert": upsert, **self._target(target)}
        if inc: body["inc"] = inc
        if unset: body["unset"] = unset
        r = self._call(body)
        r.pop("success", None)
        return r

    async def adelete(self, target, many=False):
        r = await self._acall({"op": "delete", "many": many, **self._target(target)})
        r.pop("success", None)
        return r

    def delete(self, target, many=False):
        r = self._call({"op": "delete", "many": many, **self._target(target)})
        r.pop("success", None)
        return r

    async def aclear(self):
        r = await self._acall({"op": "delete", "filter": {}, "many": True, "all": True})
        r.pop("success", None)
        return r

    def clear(self):
        r = self._call({"op": "delete", "filter": {}, "many": True, "all": True})
        r.pop("success", None)
        return r

class Database:
    def __init__(self, client, name):
        self._client = client
        self._name = name
    def collection(self, name):
        return Collection(self._client, self._name, name)
    __getitem__ = collection
    def __getattr__(self, name):
        if name.startswith("_"): raise AttributeError(name)
        return self.collection(name)

class MoloDB:
    def __init__(self, url=None, token=None, enterprise=None):
        self.url = (url or os.environ.get("MOLO_API_URL") or "http://127.0.0.1:4000").rstrip("/")
        self.token = token or os.environ.get("MOLO_DB_TOKEN", "")
        self.enterprise = enterprise or os.environ.get("MOLO_ENTERPRISE_ID", "")

    def configure(self, ent_id):
        val = str(ent_id or "")
        self.enterprise = val
        _CURRENT_ENTERPRISE.set(val)

    def __call__(self, name):
        return Database(self, name)

db = MoloDB()
`

// ---------------------------------------------------------------------------
// 2. WASM-транспорт aiohttp с безопасным WS timeout и трекингом активности бота
// ---------------------------------------------------------------------------
const AIOHTTP_WASM_TRANSPORT_PY = String.raw`# aiohttp WASM transport bridge over Node.js fetch + WebSocket
import asyncio
import base64
import contextvars
import inspect
import json
import sys
from enum import IntEnum
from urllib.parse import urlencode, urljoin, urlsplit, urlunsplit, parse_qsl

__version__ = "3.10.11"
USER_AGENT = "User-Agent"
SERVER_SOFTWARE = f"Python/3.12 aiohttp/{__version__}"
_CURRENT_BOT_KEY = contextvars.ContextVar("molo_bot_key", default="")


class WSMsgType(IntEnum):
    CONTINUATION = 0x0
    TEXT = 0x1
    BINARY = 0x2
    PING = 0x9
    PONG = 0xA
    CLOSE = 0x8
    CLOSING = 0x100
    CLOSED = 0x101
    ERROR = 0x102


class WSCloseCode(IntEnum):
    OK = 1000
    GOING_AWAY = 1001
    PROTOCOL_ERROR = 1002
    UNSUPPORTED_DATA = 1003
    ABNORMAL_CLOSURE = 1006
    INVALID_TEXT = 1007
    POLICY_VIOLATION = 1008
    MESSAGE_TOO_BIG = 1009
    MANDATORY_EXTENSION = 1010
    INTERNAL_ERROR = 1011
    SERVICE_RESTART = 1012
    TRY_AGAIN_LATER = 1013
    BAD_GATEWAY = 1014


class WSMessage:
    def __init__(self, type, data, extra=None):
        self.type = type
        self.data = data
        self.extra = extra

    def json(self, *, loads=json.loads):
        return loads(self.data)


class ClientError(Exception): pass
class ClientOSError(ClientError, OSError): pass
class ClientConnectorError(ClientOSError):
    def __init__(self, connection_key=None, os_error=None):
        self.connection_key = connection_key
        self.os_error = os_error
        super().__init__(str(os_error or connection_key or "Connection error"))
class ClientPayloadError(ClientError): pass
class ServerDisconnectedError(ClientError): pass
class ServerTimeoutError(ClientError, asyncio.TimeoutError): pass
class InvalidURL(ClientError, ValueError): pass
class TooManyRedirects(ClientError): pass
class ClientResponseError(ClientError):
    def __init__(self, request_info=None, history=(), *, code=None, status=None, message="", headers=None):
        self.request_info = request_info
        self.history = history
        self.status = status if status is not None else (code or 0)
        self.code = self.status
        self.message = message
        self.headers = headers
        super().__init__(f"{self.status}, message={message!r}")
class ContentTypeError(ClientResponseError): pass
class WSServerHandshakeError(ClientResponseError): pass


class BasicAuth:
    def __init__(self, login, password="", encoding="latin1"):
        if login is None: raise ValueError("None is not allowed as login value")
        if password is None: raise ValueError("None is not allowed as password value")
        self.login = str(login)
        self.password = str(password)
        self.encoding = encoding

    def encode(self):
        creds = f"{self.login}:{self.password}".encode(self.encoding)
        return "Basic " + base64.b64encode(creds).decode("ascii")


class ClientTimeout:
    def __init__(self, total=300, connect=None, sock_connect=None, sock_read=None, ceil_threshold=5):
        self.total = total
        self.connect = connect
        self.sock_connect = sock_connect
        self.sock_read = sock_read
        self.ceil_threshold = ceil_threshold


class BaseConnector:
    def __init__(self, *args, **kwargs):
        self._closed = False
    @property
    def closed(self): return self._closed
    async def close(self): self._closed = True

class TCPConnector(BaseConnector): pass
class AbstractCookieJar: pass
class CookieJar(AbstractCookieJar):
    def __init__(self, *args, **kwargs): pass
class DummyCookieJar(AbstractCookieJar):
    def __init__(self, *args, **kwargs): pass
class AbstractResolver: pass

class Payload:
    def __init__(self, value, content_type=None, filename=None, encoding="utf-8", **kwargs):
        self._value = value
        self.content_type = content_type
        self.filename = filename
        self.encoding = encoding
class BytesIOPayload(Payload): pass
class StringPayload(Payload): pass
class AsyncIterablePayload(Payload): pass


class FormData:
    def __init__(self, fields=(), quote_fields=True, charset=None, default_to_multipart=False):
        self._fields = []
        self._quote_fields = quote_fields
        self._charset = charset or "utf-8"
        self._is_multipart = default_to_multipart
        if fields: self.add_fields(fields)

    @property
    def is_multipart(self): return self._is_multipart

    def add_field(self, name, value, *, content_type=None, filename=None, content_transfer_encoding=None):
        if filename is not None or isinstance(value, (bytes, bytearray)) or hasattr(value, "__aiter__") or hasattr(value, "read"):
            self._is_multipart = True
        self._fields.append({"name": str(name), "value": value, "filename": filename, "content_type": content_type})

    def add_fields(self, *fields):
        for field in fields:
            if isinstance(field, dict):
                for k, v in field.items(): self.add_field(k, v)
            elif isinstance(field, (list, tuple)):
                if len(field) == 2 and not isinstance(field[0], (list, tuple, dict)):
                    self.add_field(field[0], field[1])
                else:
                    for item in field:
                        if isinstance(item, (list, tuple)) and len(item) >= 2:
                            self.add_field(item[0], item[1])


class _CaseInsensitiveDict(dict):
    def __init__(self, data=None):
        super().__init__()
        self._lower = {}
        if data:
            for k, v in dict(data).items(): self[k] = v
    def __setitem__(self, k, v):
        super().__setitem__(k, v)
        self._lower[str(k).lower()] = (k, v)
    def __getitem__(self, k):
        lk = str(k).lower()
        if lk in self._lower: return self._lower[lk][1]
        raise KeyError(k)
    def get(self, k, default=None):
        lk = str(k).lower()
        return self._lower[lk][1] if lk in self._lower else default
    def getall(self, k, default=None):
        lk = str(k).lower()
        if lk in self._lower: return [self._lower[lk][1]]
        if default is not None: return default
        raise KeyError(k)
    def __contains__(self, k): return str(k).lower() in self._lower


class _StreamReader:
    def __init__(self, data: bytes):
        self._data = data
        self._pos = 0
    async def read(self, n=-1):
        if n is None or n < 0:
            chunk = self._data[self._pos:]
            self._pos = len(self._data)
            return chunk
        chunk = self._data[self._pos:self._pos + n]
        self._pos += len(chunk)
        return chunk
    async def iter_chunked(self, n=1024):
        step = max(1, int(n))
        for i in range(0, len(self._data), step):
            yield self._data[i:i + step]
    async def iter_any(self):
        if self._data: yield self._data
    async def iter_chunks(self):
        if self._data: yield (self._data, True)
    async def readline(self):
        idx = self._data.find(b"\n", self._pos)
        if idx == -1: return await self.read(-1)
        line = self._data[self._pos:idx + 1]
        self._pos = idx + 1
        return line


class ClientResponse:
    def __init__(self, method, url, status, reason, headers, body_bytes):
        self.method = method
        self.url = url
        self.status = int(status)
        self.reason = reason or ""
        self.headers = _CaseInsensitiveDict(headers or {})
        self.raw_headers = tuple((k.encode("latin1"), str(v).encode("latin1")) for k, v in self.headers.items())
        self._body = body_bytes
        self.content = _StreamReader(body_bytes)
        self.content_type = (self.headers.get("content-type", "") or "").split(";")[0].strip().lower()
        self.history = ()
        self.request_info = None
        self._closed = False
    @property
    def ok(self): return self.status < 400
    async def read(self): return self._body
    async def text(self, encoding=None, errors="strict"):
        return self._body.decode(encoding or "utf-8", errors=errors)
    async def json(self, *, encoding=None, loads=json.loads, content_type="application/json"):
        return loads(await self.text(encoding=encoding))
    def raise_for_status(self):
        if self.status >= 400:
            raise ClientResponseError(self.request_info, self.history, status=self.status, message=self.reason, headers=self.headers)
    def release(self): self._closed = True
    def close(self): self._closed = True
    async def __aenter__(self): return self
    async def __aexit__(self, exc_type, exc, tb): self.release()


class ClientWebSocketResponse:
    def __init__(self, ws_id):
        self._ws_id = ws_id
        self._closed = False
        self._close_code = None

    @property
    def closed(self): return self._closed
    @property
    def close_code(self): return self._close_code

    async def send_str(self, data, compress=None):
        fn = getattr(sys.modules.get("__main__"), "gateway_ws_send", None)
        if not fn: raise ClientError("gateway_ws_send bridge missing")
        await fn(self._ws_id, "text", str(data), _CURRENT_BOT_KEY.get())

    async def send_bytes(self, data, compress=None):
        fn = getattr(sys.modules.get("__main__"), "gateway_ws_send", None)
        if not fn: raise ClientError("gateway_ws_send bridge missing")
        await fn(self._ws_id, "binary", base64.b64encode(bytes(data)).decode("ascii"), _CURRENT_BOT_KEY.get())

    async def send_json(self, data, compress=None, *, dumps=json.dumps):
        await self.send_str(dumps(data), compress=compress)

    async def ping(self, message=b""):
        fn = getattr(sys.modules.get("__main__"), "gateway_ws_ping", None)
        if fn:
            await fn(self._ws_id)

    async def receive(self, timeout=None):
        fn = getattr(sys.modules.get("__main__"), "gateway_ws_recv", None)
        if not fn: raise ClientError("gateway_ws_recv bridge missing")
        timeout_ms = int(float(timeout) * 1000) if timeout is not None else 0
        raw = await fn(self._ws_id, timeout_ms, _CURRENT_BOT_KEY.get())
        ev = json.loads(str(raw) or "{}")
        ev_type = ev.get("type")
        if ev_type == "timeout":
            raise asyncio.TimeoutError("WebSocket receive timed out")
        if ev_type == "text":
            return WSMessage(WSMsgType.TEXT, ev.get("data", ""))
        if ev_type == "binary":
            return WSMessage(WSMsgType.BINARY, base64.b64decode(ev.get("data", "")))
        if ev_type == "close":
            self._closed = True
            self._close_code = ev.get("closeCode", 1000)
            return WSMessage(WSMsgType.CLOSE, self._close_code, ev.get("reason", ""))
        self._closed = True
        return WSMessage(WSMsgType.ERROR, ev.get("error", "WebSocket error"))

    async def receive_str(self, *, timeout=None):
        msg = await self.receive(timeout=timeout)
        if msg.type != WSMsgType.TEXT: raise TypeError(f"Received message {msg.type} is not str")
        return msg.data

    async def receive_bytes(self, *, timeout=None):
        msg = await self.receive(timeout=timeout)
        if msg.type != WSMsgType.BINARY: raise TypeError(f"Received message {msg.type} is not bytes")
        return msg.data

    async def receive_json(self, *, loads=json.loads, timeout=None):
        return loads(await self.receive_str(timeout=timeout))

    async def close(self, *, code=1000, message=b""):
        if self._closed: return True
        self._closed = True
        self._close_code = code
        fn = getattr(sys.modules.get("__main__"), "gateway_ws_close", None)
        if fn: await fn(self._ws_id, int(code))
        return True

    def __aiter__(self): return self
    async def __anext__(self):
        msg = await self.receive()
        if msg.type in (WSMsgType.CLOSE, WSMsgType.CLOSING, WSMsgType.CLOSED):
            raise StopAsyncIteration
        return msg
    async def __aenter__(self): return self
    async def __aexit__(self, exc_type, exc, tb): await self.close()


class _AsyncContextAndAwaitable:
    def __init__(self, coro):
        self._coro = coro
        self._obj = None
    def __await__(self): return self._coro.__await__()
    async def __aenter__(self):
        self._obj = await self._coro
        return self._obj
    async def __aexit__(self, exc_type, exc, tb):
        if self._obj is not None:
            if hasattr(self._obj, "close") and inspect.iscoroutinefunction(self._obj.close):
                await self._obj.close()
            elif hasattr(self._obj, "release"):
                self._obj.release()


def _append_params(url: str, params):
    if not params: return url
    parts = urlsplit(url)
    existing = parse_qsl(parts.query, keep_blank_values=True)
    extra = [(str(k), str(v)) for k, v in (params.items() if isinstance(params, dict) else params) if v is not None]
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(existing + extra), parts.fragment))


async def _serialize_form(form: FormData):
    parts = []
    for f in form._fields:
        val, filename, content_type = f["value"], f["filename"], f["content_type"]
        if hasattr(val, "__aiter__"):
            chunks = [c if isinstance(c, (bytes, bytearray)) else str(c).encode("utf-8") async for c in val]
            parts.append({"name": f["name"], "isFile": True, "filename": filename or f["name"], "contentType": content_type or "application/octet-stream", "base64": base64.b64encode(b"".join(chunks)).decode("ascii")})
        elif hasattr(val, "read"):
            raw = val.read()
            if inspect.isawaitable(raw): raw = await raw
            if isinstance(raw, str): raw = raw.encode("utf-8")
            parts.append({"name": f["name"], "isFile": True, "filename": filename or getattr(val, "name", None) or f["name"], "contentType": content_type or "application/octet-stream", "base64": base64.b64encode(raw).decode("ascii")})
        elif isinstance(val, (bytes, bytearray)) or filename is not None:
            raw = bytes(val) if isinstance(val, (bytes, bytearray)) else str(val).encode("utf-8")
            parts.append({"name": f["name"], "isFile": True, "filename": filename or f["name"], "contentType": content_type or "application/octet-stream", "base64": base64.b64encode(raw).decode("ascii")})
        else:
            parts.append({"name": f["name"], "isFile": False, "value": str(val), "contentType": content_type})
    return parts


class ClientSession:
    def __init__(self, base_url=None, *, connector=None, headers=None, timeout=None, json_serialize=json.dumps, cookies=None, auth=None, raise_for_status=False, trust_env=False, **kwargs):
        self._base_url = str(base_url) if base_url else None
        self.connector = connector or TCPConnector()
        self._default_headers = _CaseInsensitiveDict(headers or {})
        self._timeout = timeout if isinstance(timeout, ClientTimeout) else ClientTimeout(total=timeout if timeout is not None else 60)
        self._json_serialize = json_serialize
        self._default_auth = auth
        self._raise_for_status = raise_for_status
        self._closed = False

    @property
    def closed(self): return self._closed
    @property
    def headers(self): return self._default_headers
    async def close(self):
        self._closed = True
        if self.connector: await self.connector.close()
    async def __aenter__(self): return self
    async def __aexit__(self, exc_type, exc, tb): await self.close()

    def _resolve_timeout_ms(self, timeout):
        t = self._timeout.total if timeout is None else (timeout.total or timeout.sock_read or timeout.connect if isinstance(timeout, ClientTimeout) else timeout)
        try: sec = float(t) if t is not None else 60.0
        except Exception: sec = 60.0
        return int(max(5.0, min(sec, 120.0)) * 1000)

    async def _do_request(self, method, url, *, params=None, data=None, json=None, headers=None, auth=None, allow_redirects=True, timeout=None, raise_for_status=None, **kwargs):
        full_url = _append_params(urljoin(self._base_url, str(url)) if self._base_url else str(url), params)
        merged_headers = {str(k): str(v) for k, v in self._default_headers.items()}
        if headers:
            for k, v in dict(headers).items():
                if v is not None: merged_headers[str(k)] = str(v)

        effective_auth = auth or self._default_auth
        if isinstance(effective_auth, BasicAuth) and "authorization" not in {k.lower() for k in merged_headers}:
            merged_headers["Authorization"] = effective_auth.encode()

        req_payload = {
            "botKey": _CURRENT_BOT_KEY.get(),
            "method": str(method).upper(),
            "url": full_url,
            "headers": merged_headers,
            "allowRedirects": bool(allow_redirects),
            "timeoutMs": self._resolve_timeout_ms(timeout),
        }

        if json is not None:
            req_payload["bodyText"] = self._json_serialize(json)
            if "content-type" not in {k.lower() for k in merged_headers}:
                merged_headers["Content-Type"] = "application/json"
        elif isinstance(data, FormData):
            req_payload["multipartFields"] = await _serialize_form(data)
        elif isinstance(data, dict):
            req_payload["bodyText"] = urlencode([(str(k), str(v)) for k, v in data.items() if v is not None])
            if "content-type" not in {k.lower() for k in merged_headers}:
                merged_headers["Content-Type"] = "application/x-www-form-urlencoded"
        elif isinstance(data, (bytes, bytearray)):
            req_payload["bodyBase64"] = base64.b64encode(bytes(data)).decode("ascii")
        elif isinstance(data, str):
            req_payload["bodyText"] = data
        elif data is not None and hasattr(data, "read"):
            raw = data.read()
            if inspect.isawaitable(raw): raw = await raw
            if isinstance(raw, str): req_payload["bodyText"] = raw
            else: req_payload["bodyBase64"] = base64.b64encode(bytes(raw)).decode("ascii")

        http_fn = getattr(sys.modules.get("__main__"), "gateway_http_request", None)
        if not http_fn: raise ClientError("gateway_http_request bridge not found")

        raw_res = await http_fn(json_dumps_safe(req_payload))
        res_data = json_loads_safe(str(raw_res) or "{}")

        if not res_data.get("ok"):
            if res_data.get("timeout"):
                raise ServerTimeoutError(res_data.get("error") or "Request timed out")
            raise ClientConnectorError(full_url, OSError(res_data.get("error") or "Network request failed"))

        body_bytes = base64.b64decode(res_data.get("bodyBase64") or "")
        resp = ClientResponse(
            method=str(method).upper(),
            url=res_data.get("url") or full_url,
            status=res_data.get("status", 200),
            reason=res_data.get("statusText", ""),
            headers=res_data.get("headers") or {},
            body_bytes=body_bytes,
        )
        if self._raise_for_status if raise_for_status is None else raise_for_status:
            resp.raise_for_status()
        return resp

    def request(self, method, url, **kwargs): return _AsyncContextAndAwaitable(self._do_request(method, url, **kwargs))
    def get(self, url, **kwargs): return self.request("GET", url, **kwargs)
    def post(self, url, **kwargs): return self.request("POST", url, **kwargs)
    def put(self, url, **kwargs): return self.request("PUT", url, **kwargs)
    def patch(self, url, **kwargs): return self.request("PATCH", url, **kwargs)
    def delete(self, url, **kwargs): return self.request("DELETE", url, **kwargs)
    def head(self, url, **kwargs): return self.request("HEAD", url, **kwargs)
    def options(self, url, **kwargs): return self.request("OPTIONS", url, **kwargs)

    async def _do_ws_connect(self, url, *, headers=None, protocols=(), timeout=None, **kwargs):
        full_url = urljoin(self._base_url, str(url)) if self._base_url else str(url)
        merged_headers = dict(self._default_headers)
        if headers: merged_headers.update(headers)
        fn = getattr(sys.modules.get("__main__"), "gateway_ws_connect", None)
        if not fn: raise ClientError("gateway_ws_connect bridge not found")
        raw = await fn(json_dumps_safe({"botKey": _CURRENT_BOT_KEY.get(), "url": full_url, "headers": merged_headers, "protocols": list(protocols or [])}))
        res = json_loads_safe(str(raw) or "{}")
        if not res.get("ok"):
            raise ClientConnectorError(full_url, OSError(res.get("error") or "WebSocket connect failed"))
        return ClientWebSocketResponse(res["wsId"])

    def ws_connect(self, url, **kwargs): return _AsyncContextAndAwaitable(self._do_ws_connect(url, **kwargs))

def request(method, url, **kwargs):
    async def _one_shot():
        async with ClientSession() as s:
            return await s._do_request(method, url, **kwargs)
    return _AsyncContextAndAwaitable(_one_shot())

json_dumps_safe = json.dumps
json_loads_safe = json.loads
`

// ---------------------------------------------------------------------------
// 3. Bootstrap Pyodide: файлы на NODEFS (диск /tmp), изоляция ContextVar, честный статус
// ---------------------------------------------------------------------------
const GATEWAY_PYODIDE_BOOTSTRAP = String.raw`
import asyncio, base64, contextvars, gc, importlib, inspect, io, json, linecache, logging, os, shutil, socket, sys, traceback, types, zipfile

if hasattr(socket, "getaddrinfo"):
    _orig_getaddrinfo = socket.getaddrinfo
    def _patched_getaddrinfo(host, port, family=0, type=0, proto=0, flags=0):
        if hasattr(socket, "AI_ADDRCONFIG"):
            flags = flags & ~socket.AI_ADDRCONFIG
        return _orig_getaddrinfo(host, port, family, type, proto, flags)
    socket.getaddrinfo = _patched_getaddrinfo

try:
    import ssl as _ssl_test
    _ssl_test.create_default_context()
except Exception:
    _ssl_mod = sys.modules.get("ssl") or types.ModuleType("ssl")
    class _WasmSSLContext:
        def load_verify_locations(self, *a, **k): pass
        def set_ciphers(self, *a, **k): pass
        def set_alpn_protocols(self, *a, **k): pass
    _ssl_mod.SSLContext = getattr(_ssl_mod, "SSLContext", _WasmSSLContext)
    _ssl_mod.create_default_context = lambda *a, **k: _WasmSSLContext()
    sys.modules["ssl"] = _ssl_mod

_BOT_TASKS = {}
_BOT_WATCHDOGS = {}
_ACTIVE_RUN_IDS = {}
_LOG_BOT_KEY = contextvars.ContextVar("molo_log_bot_key", default="")
_BASE_STORAGE_DIR = "/home/pyodide"

def _emit_log(bot_key, text):
    fn = getattr(sys.modules.get("__main__"), "gateway_bot_log", None)
    if fn and text:
        try:
            fn(str(bot_key), str(text))
        except Exception:
            pass

def _report_state(bot_key, run_id, state, detail=""):
    fn = getattr(sys.modules.get("__main__"), "gateway_bot_state", None)
    if fn:
        try:
            fn(str(bot_key), str(run_id), str(state), str(detail or ""))
        except Exception:
            pass

class _ScopedBotLogHandler(logging.Handler):
    def emit(self, record):
        msg = self.format(record)
        bk = _LOG_BOT_KEY.get()
        if bk:
            _emit_log(bk, msg)
        elif len(_ACTIVE_RUN_IDS) == 1:
            only_key = next(iter(_ACTIVE_RUN_IDS.keys()))
            _emit_log(only_key, msg)

def _setup_gateway_base(base_dir, molodb_code, aiohttp_code):
    global _BASE_STORAGE_DIR
    _BASE_STORAGE_DIR = base_dir
    site_dir = os.path.join(base_dir, "gateway_site")
    aiohttp_dir = os.path.join(site_dir, "aiohttp")
    os.makedirs(aiohttp_dir, exist_ok=True)

    with open(os.path.join(site_dir, "moloflow_db.py"), "w", encoding="utf-8") as f:
        f.write(molodb_code)

    with open(os.path.join(aiohttp_dir, "__init__.py"), "w", encoding="utf-8") as f:
        f.write(aiohttp_code)
    with open(os.path.join(aiohttp_dir, "hdrs.py"), "w", encoding="utf-8") as f:
        f.write("from aiohttp import USER_AGENT\nAUTHORIZATION = 'Authorization'\nCONTENT_TYPE = 'Content-Type'\n")
    with open(os.path.join(aiohttp_dir, "http.py"), "w", encoding="utf-8") as f:
        f.write("from aiohttp import SERVER_SOFTWARE, WSMsgType, WSMessage, WSCloseCode\n")
    with open(os.path.join(aiohttp_dir, "http_websocket.py"), "w", encoding="utf-8") as f:
        f.write("from aiohttp import WSMsgType, WSMessage, WSCloseCode\n")
    with open(os.path.join(aiohttp_dir, "client_exceptions.py"), "w", encoding="utf-8") as f:
        f.write(
            "from aiohttp import (\n"
            "    ClientError, ClientOSError, ClientConnectorError, ClientPayloadError,\n"
            "    ServerDisconnectedError, ServerTimeoutError, ClientResponseError,\n"
            "    ContentTypeError, WSServerHandshakeError, InvalidURL, TooManyRedirects,\n"
            ")\n"
        )
    with open(os.path.join(aiohttp_dir, "formdata.py"), "w", encoding="utf-8") as f:
        f.write("from aiohttp import FormData\n")
    with open(os.path.join(aiohttp_dir, "helpers.py"), "w", encoding="utf-8") as f:
        f.write("from aiohttp import BasicAuth\n")
    with open(os.path.join(aiohttp_dir, "client.py"), "w", encoding="utf-8") as f:
        f.write("from aiohttp import ClientSession, ClientResponse, ClientTimeout, ClientWebSocketResponse, request\n")
    with open(os.path.join(aiohttp_dir, "connector.py"), "w", encoding="utf-8") as f:
        f.write("from aiohttp import BaseConnector, TCPConnector\n")
    with open(os.path.join(aiohttp_dir, "abc.py"), "w", encoding="utf-8") as f:
        f.write("from aiohttp import AbstractCookieJar, AbstractResolver\nclass Application: pass\n")
    with open(os.path.join(aiohttp_dir, "cookiejar.py"), "w", encoding="utf-8") as f:
        f.write("from aiohttp import CookieJar, DummyCookieJar\n")
    with open(os.path.join(aiohttp_dir, "payload.py"), "w", encoding="utf-8") as f:
        f.write("from aiohttp import Payload, BytesIOPayload, StringPayload, AsyncIterablePayload\n")
    with open(os.path.join(aiohttp_dir, "web.py"), "w", encoding="utf-8") as f:
        f.write("class Application: pass\nclass Request: pass\nclass Response: pass\nclass StreamResponse: pass\n")

    if site_dir not in sys.path:
        sys.path.insert(0, site_dir)

    root_logger = logging.getLogger()
    root_logger.setLevel(logging.INFO)
    if not any(isinstance(h, _ScopedBotLogHandler) for h in root_logger.handlers):
        handler = _ScopedBotLogHandler()
        handler.setFormatter(logging.Formatter("%(asctime)s | %(levelname)s | %(message)s"))
        root_logger.addHandler(handler)

async def _stop_bot_task_async(bot_key):
    _ACTIVE_RUN_IDS.pop(bot_key, None)
    wd = _BOT_WATCHDOGS.pop(bot_key, None)
    if wd and not wd.done():
        wd.cancel()
        try: await wd
        except BaseException: pass
    t = _BOT_TASKS.pop(bot_key, None)
    if t and not t.done():
        t.cancel()
        try: await t
        except BaseException: pass
        gc.collect()
        return True
    gc.collect()
    return False

def _is_bot_task_alive(bot_key, run_id):
    if _ACTIVE_RUN_IDS.get(bot_key) != run_id:
        return False
    t = _BOT_TASKS.get(bot_key)
    return bool(t and not t.done())

def _extract_zip_file_to_dir(zip_path, target_dir):
    os.makedirs(target_dir, exist_ok=True)
    with zipfile.ZipFile(zip_path, "r") as zf:
        zf.extractall(target_dir)

def _prepare_bot_workspace(bot_key, files_json, vendor_zip_path="", wheel_paths_json="[]"):
    # Уходим из каталога перед очисткой (предотвращает OSError Errno 10 Resource busy!)
    os.chdir(_BASE_STORAGE_DIR)
    bot_dir = os.path.join(_BASE_STORAGE_DIR, "bots", bot_key)
    if os.path.isdir(bot_dir):
        shutil.rmtree(bot_dir, ignore_errors=True)
    os.makedirs(bot_dir, exist_ok=True)

    site_packages_dir = os.path.join(bot_dir, "site-packages")
    os.makedirs(site_packages_dir, exist_ok=True)

    if vendor_zip_path and os.path.isfile(vendor_zip_path):
        try:
            _extract_zip_file_to_dir(vendor_zip_path, site_packages_dir)
            _emit_log(bot_key, "Распакован vendor.zip на NODEFS")
        except Exception as e:
            _emit_log(bot_key, f"Ошибка распаковки vendor.zip: {e}")

    for whl_path in json.loads(wheel_paths_json or "[]"):
        if os.path.isfile(whl_path):
            try:
                _extract_zip_file_to_dir(whl_path, site_packages_dir)
            except Exception as e:
                _emit_log(bot_key, f"Ошибка распаковки wheel {os.path.basename(whl_path)}: {e}")

    local_mod_names = set()
    for f in json.loads(files_json):
        rel = os.path.normpath(f["path"]).lstrip(os.sep)
        if rel.startswith(".."):
            continue
        p = os.path.join(bot_dir, rel)
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p, "w", encoding="utf-8") as fh:
            fh.write(f["code"])
        if rel.endswith(".py"):
            local_mod_names.add(os.path.splitext(os.path.basename(rel))[0])

    # Удаляем модули только этого bot_dir
    for mod_name, mod_obj in list(sys.modules.items()):
        mod_file = str(getattr(mod_obj, "__file__", "") or "")
        if mod_file.startswith(bot_dir):
            del sys.modules[mod_name]

    for p in (site_packages_dir, bot_dir):
        while p in sys.path:
            sys.path.remove(p)
    sys.path.insert(0, site_packages_dir)
    sys.path.insert(0, bot_dir)
    linecache.clearcache()
    importlib.invalidate_caches()
    return bot_dir

async def _launch_bot_in_pyodide(bot_key, run_id, enterprise_id, entry_file, files_json, vendor_zip_path="", wheel_paths_json="[]"):
    await _stop_bot_task_async(bot_key)
    _ACTIVE_RUN_IDS[bot_key] = run_id

    bot_dir = _prepare_bot_workspace(bot_key, files_json, vendor_zip_path, wheel_paths_json)
    target_path = os.path.join(bot_dir, entry_file)
    with open(target_path, "r", encoding="utf-8") as fh:
        source = fh.read()

    import moloflow_db
    import aiohttp as _aiohttp_mod

    async def _runner():
        _LOG_BOT_KEY.set(bot_key)
        _aiohttp_mod._CURRENT_BOT_KEY.set(bot_key)
        moloflow_db._CURRENT_ENTERPRISE.set(str(enterprise_id))
        _report_state(bot_key, run_id, "running", "Python task started")
        try:
            ns = {"__name__": "__molo_bot__", "__file__": target_path, "db": moloflow_db.db}
            exec(compile(source, target_path, "exec"), ns)
            fn = ns.get("main") or ns.get("handler") or ns.get("run")
            if not fn:
                _report_state(bot_key, run_id, "error", f"Entry function not found in {entry_file}")
                return
            sig = inspect.signature(fn)
            res = fn({}) if len(sig.parameters) > 0 else fn()
            if inspect.isawaitable(res):
                await res
            # ВАЖНО: нормальный выход из polling-демона — это остановка, а НЕ running!
            if _ACTIVE_RUN_IDS.get(bot_key) == run_id:
                _report_state(bot_key, run_id, "error", "Bot polling coroutine exited unexpectedly")
        except asyncio.CancelledError:
            _report_state(bot_key, run_id, "stopped", "Cancelled")
            raise
        except Exception as e:
            err_txt = f"{e}\n{traceback.format_exc()}"
            _emit_log(bot_key, f"ERROR: {err_txt}")
            if _ACTIVE_RUN_IDS.get(bot_key) == run_id:
                _report_state(bot_key, run_id, "error", str(e))
        finally:
            if _ACTIVE_RUN_IDS.get(bot_key) == run_id:
                _ACTIVE_RUN_IDS.pop(bot_key, None)
            gc.collect()

    task = asyncio.create_task(_runner())
    _BOT_TASKS[bot_key] = task

    async def _lock_watchdog():
        check_lock_fn = getattr(sys.modules.get("__main__"), "gateway_check_lock", None)
        hb_fn = getattr(sys.modules.get("__main__"), "gateway_bot_heartbeat", None)
        while _ACTIVE_RUN_IDS.get(bot_key) == run_id and not task.done():
            await asyncio.sleep(10)
            if task.done():
                break
            if hb_fn:
                try: hb_fn(bot_key, run_id)
                except Exception: pass
            if check_lock_fn:
                try:
                    still_owner = await check_lock_fn(bot_key, run_id)
                    if not still_owner:
                        _emit_log(bot_key, "Остановка устаревшего экземпляра бота (потеря lock/leader)")
                        task.cancel()
                        break
                except Exception:
                    pass

    _BOT_WATCHDOGS[bot_key] = asyncio.create_task(_lock_watchdog())
    return True

async def _run_script_once_in_pyodide(run_key, enterprise_id, entry_file, files_json, context_json, vendor_zip_path="", wheel_paths_json="[]"):
    _LOG_BOT_KEY.set(run_key)
    try:
        bot_dir = _prepare_bot_workspace(run_key, files_json, vendor_zip_path, wheel_paths_json)
        target_path = os.path.join(bot_dir, entry_file)
        with open(target_path, "r", encoding="utf-8") as fh:
            source = fh.read()
        ctx = json.loads(context_json or "{}")
        import moloflow_db
        moloflow_db._CURRENT_ENTERPRISE.set(str(enterprise_id))
        ns = {"__name__": "__molo_once__", "__file__": target_path, "context": ctx, "db": moloflow_db.db}
        exec(compile(source, target_path, "exec"), ns)
        fn = ns.get("main") or ns.get("handler") or ns.get("run")
        result = None
        if fn and callable(fn):
            sig = inspect.signature(fn)
            res = fn(ctx) if len(sig.parameters) > 0 else fn()
            if inspect.isawaitable(res):
                res = await res
            result = res
        return json.dumps({"ok": True, "result": result}, ensure_ascii=False, default=str)
    except Exception as e:
        return json.dumps({"ok": False, "error": f"{e}\n{traceback.format_exc()}"}, ensure_ascii=False)
    finally:
        os.chdir(_BASE_STORAGE_DIR)
        shutil.rmtree(os.path.join(_BASE_STORAGE_DIR, "bots", run_key), ignore_errors=True)
        gc.collect()
`

// ---------------------------------------------------------------------------
// 4. PyPI-резолвер с дисковым кэшем колёс (/tmp вместо RAM)
// ---------------------------------------------------------------------------
function parseVersionTuple(ver: string): number[] | null {
    const clean = ver.trim().replace(/^v/i, '')
    if (/(?:a|b|rc|dev|alpha|beta)\d*/i.test(clean)) return null
    const base = clean.split(/[+-]/)[0] || ''
    const parts = base.split('.').map(p => Number(p))
    if (!parts.length || parts.some(n => !Number.isFinite(n))) return null
    return parts
}

function compareVersions(a: number[], b: number[]): number {
    const len = Math.max(a.length, b.length)
    for (let i = 0; i < len; i++) {
        const av = a[i] ?? 0
        const bv = b[i] ?? 0
        if (av !== bv) return av > bv ? 1 : -1
    }
    return 0
}

function satisfiesSpec(verStr: string, spec: string): boolean {
    const cleanSpec = String(spec || '').trim()
    if (!cleanSpec || cleanSpec === 'latest' || cleanSpec === '*') return true
    const ver = parseVersionTuple(verStr)
    if (!ver) return false
    return cleanSpec.split(',').map(c => c.trim()).filter(Boolean).every(clause => {
        const m = clause.match(/^(===|==|!=|<=|>=|~=|~|\^|<|>)\s*(.+)$/)
        if (!m) {
            const exact = parseVersionTuple(clause)
            return exact ? compareVersions(ver, exact) === 0 : true
        }
        const op = m[1]
        const target = parseVersionTuple(m[2].replace(/\.\*$/, '').trim())
        if (!target) return true
        const cmp = compareVersions(ver, target)
        if (op === '==' || op === '===') return m[2].includes('*') ? target.every((n, i) => (ver[i] ?? 0) === n) : cmp === 0
        if (op === '!=') return cmp !== 0
        if (op === '>=') return cmp >= 0
        if (op === '<=') return cmp <= 0
        if (op === '>') return cmp > 0
        if (op === '<') return cmp < 0
        if (op === '^') return cmp >= 0 && compareVersions(ver, [target[0] + 1, 0, 0]) < 0
        if (op === '~=' || op === '~') {
            const prefixLen = Math.max(1, target.length - 1)
            const upper = [...target.slice(0, prefixLen)]
            upper[prefixLen - 1] = (upper[prefixLen - 1] ?? 0) + 1
            return cmp >= 0 && compareVersions(ver, upper) < 0
        }
        return true
    })
}

function shouldSkipMarker(markerRaw: string): boolean {
    const m = markerRaw.toLowerCase()
    if (!m) return false
    if (/\bextra\s*(==|in)\b/.test(m)) return true
    if (/(?:sys_platform|platform_system|os_name)\s*==\s*['"](?:win32|cygwin|windows|nt|darwin)['"]/.test(m)) return true
    if (/implementation_name\s*==\s*['"]pypy['"]/.test(m)) return true
    const pyLt = m.match(/python_version\s*<\s*['"](\d+\.\d+)['"]/)
    if (pyLt) {
        const req = parseVersionTuple(pyLt[1])
        if (req && compareVersions([3, 12], req) >= 0) return true
    }
    return false
}

function parseReqDist(raw: string): { name: string; spec: string } | null {
    const [depPart, markerPart] = String(raw || '').split(';')
    if (markerPart && shouldSkipMarker(markerPart)) return null
    const m = (depPart || '').trim().match(/^([A-Za-z0-9][A-Za-z0-9._-]*)(?:\[[^\]]*\])?\s*(?:\(([^)]*)\)|(.*))?$/)
    if (!m) return null
    const name = normalizePkgName(m[1])
    if (!name || STDLIB_IGNORED.has(name)) return null
    return {name, spec: String(m[2] ?? m[3] ?? '').trim()}
}

async function fetchPypiMeta(pkgName: string, exactVersion?: string): Promise<any | null> {
    const clean = normalizePkgName(pkgName)
    const key = exactVersion ? `${clean}@${exactVersion}` : clean
    const cached = gatewayPypiMetaCache.get(key)
    if (cached && Date.now() - cached.at < 10 * 60 * 1000) return cached.data

    const url = exactVersion
        ? `https://pypi.org/pypi/${encodeURIComponent(clean)}/${encodeURIComponent(exactVersion)}/json`
        : `https://pypi.org/pypi/${encodeURIComponent(clean)}/json`
    try {
        const res = await fetch(url, {
            headers: {'User-Agent': 'MoloFlow-Gateway/2.1'},
            signal: AbortSignal.timeout(12_000)
        })
        if (!res.ok) return null
        const data = await res.json()
        if (gatewayPypiMetaCache.size >= MAX_PYPI_META_ENTRIES) {
            const oldestKey = gatewayPypiMetaCache.keys().next().value
            if (oldestKey) gatewayPypiMetaCache.delete(oldestKey)
        }
        gatewayPypiMetaCache.set(key, {at: Date.now(), data})
        return data
    } catch {
        return null
    }
}

function pickPureWheelFile(files: any[]): any | null {
    if (!Array.isArray(files)) return null
    const valid = files.filter((f: any) => !f?.yanked && f?.packagetype === 'bdist_wheel' && f?.url && f?.filename)
    return (
        valid.find((f: any) => /py3-none-any\.whl$/i.test(f.filename)) ||
        valid.find((f: any) => /none-any\.whl$/i.test(f.filename)) ||
        null
    )
}

async function resolveGatewayPyodideDepsToDisk(
    deps: Record<string, string> | undefined | null,
    hasVendorZip: boolean,
    preResolvedPyodidePkgs: string[] | undefined,
    pushLog: (msg: string) => void
): Promise<{ pyodidePackages: string[]; wheelPyodidePaths: string[] }> {
    const pyodidePkgs = new Set<string>(preResolvedPyodidePkgs || [])
    const wheelPyodidePaths: string[] = []

    if (hasVendorZip && preResolvedPyodidePkgs) {
        return {pyodidePackages: Array.from(pyodidePkgs), wheelPyodidePaths}
    }

    await fs.mkdir(WHEEL_CACHE_DIR, {recursive: true})
    const queue: Array<{ name: string; spec: string }> = []
    for (const [k, v] of Object.entries(deps || {})) {
        const name = normalizePkgName(k)
        if (!name || STDLIB_IGNORED.has(name)) continue
        queue.push({name, spec: String(v || 'latest').trim()})
    }
    if (!queue.length) return {pyodidePackages: Array.from(pyodidePkgs), wheelPyodidePaths}

    const visited = new Set<string>()
    while (queue.length > 0 && visited.size < 80) {
        const cur = queue.shift()!
        if (visited.has(cur.name)) continue
        visited.add(cur.name)

        if (WASM_BRIDGED_PACKAGES.has(cur.name)) continue
        if (PYODIDE_NATIVE_PACKAGES.has(cur.name)) {
            pyodidePkgs.add(cur.name)
            continue
        }

        const rootData = await fetchPypiMeta(cur.name)
        if (!rootData) continue

        const releases = rootData.releases || {}
        const latestVer = String(rootData.info?.version || '')
        let targetVer = latestVer
        let targetFiles: any[] = rootData.urls || releases[latestVer] || []
        let requiresDist: string[] = Array.isArray(rootData.info?.requires_dist) ? rootData.info.requires_dist : []

        if (cur.spec && cur.spec !== 'latest' && cur.spec !== '*') {
            const candidates = Object.keys(releases)
                .filter(v => satisfiesSpec(v, cur.spec))
                .map(v => ({v, tuple: parseVersionTuple(v)!}))
                .filter(x => x.tuple !== null)
                .sort((a, b) => compareVersions(b.tuple, a.tuple))

            const picked = candidates.find(c => pickPureWheelFile(releases[c.v])) || candidates[0]
            if (picked && picked.v !== latestVer) {
                targetVer = picked.v
                targetFiles = releases[targetVer] || []
                const verMeta = await fetchPypiMeta(cur.name, targetVer)
                requiresDist = Array.isArray(verMeta?.info?.requires_dist) ? verMeta.info.requires_dist : []
            }
        }

        const wheel = pickPureWheelFile(targetFiles)
        if (!wheel) {
            pyodidePkgs.add(cur.name)
            continue
        }

        for (const reqRaw of requiresDist) {
            const parsed = parseReqDist(reqRaw)
            if (parsed && !visited.has(parsed.name)) queue.push(parsed)
        }

        if (hasVendorZip) continue

        const safeFile = wheel.filename.replace(/[^a-zA-Z0-9._-]/g, '_')
        const hostPath = path.join(WHEEL_CACHE_DIR, safeFile)
        if (!nodeFs.existsSync(hostPath)) {
            try {
                const res = await fetch(wheel.url, {
                    headers: {'User-Agent': 'MoloFlow-Gateway/2.1'},
                    signal: AbortSignal.timeout(30_000)
                })
                if (res.ok) {
                    const buf = Buffer.from(await res.arrayBuffer())
                    await fs.writeFile(hostPath, buf)
                }
            } catch (e: any) {
                pushLog(`[Gateway] Не удалось скачать ${wheel.filename}: ${e?.message || e}`)
            }
        }

        if (nodeFs.existsSync(hostPath)) {
            wheelPyodidePaths.push(`${PYODIDE_MOUNT_POINT}/wheels/${safeFile}`)
        }
    }

    return {pyodidePackages: Array.from(pyodidePkgs), wheelPyodidePaths}
}

// ---------------------------------------------------------------------------
// 5. WebSocket-менеджер с безопасным удалением waiters по таймауту и лимитом очереди
// ---------------------------------------------------------------------------
interface ManagedWs {
    socket: any
    queue: any[]
    waiters: Array<{ resolve: (val: any) => void; timer?: ReturnType<typeof setTimeout> }>
    closed: boolean
}

const activeWsMap = new Map<string, ManagedWs>()
const MAX_WS_QUEUE_SIZE = 200

function pushWsEvent(entry: ManagedWs, ev: any) {
    const waiter = entry.waiters.shift()
    if (waiter) {
        if (waiter.timer) clearTimeout(waiter.timer)
        waiter.resolve(ev)
    } else {
        if (entry.queue.length >= MAX_WS_QUEUE_SIZE) {
            entry.queue.shift()
        }
        entry.queue.push(ev)
    }
}

async function resolveWebSocketCtor(): Promise<any> {
    try {
        const wsMod: any = await import('ws')
        return wsMod.WebSocket || wsMod.default
    } catch {
        if (typeof (globalThis as any).WebSocket === 'function') {
            return (globalThis as any).WebSocket
        }
        return null
    }
}

// ---------------------------------------------------------------------------
// 6. Инициализация Pyodide с NODEFS-монтированием диска и контролем PyProxy
// ---------------------------------------------------------------------------
async function getGatewayPyodide() {
    if (!pyodideInstancePromise) {
        pyodideInstancePromise = (async () => {
            await fs.mkdir(WORKSPACE_ROOT_HOST, {recursive: true})
            await fs.mkdir(WHEEL_CACHE_DIR, {recursive: true})
            const cacheDir = path.join(os.tmpdir(), 'pyodide_cache')
            await fs.mkdir(cacheDir, {recursive: true})

            // @ts-ignore
            const {loadPyodide} = await import('pyodide')
            const py = await loadPyodide({packageCacheDir: cacheDir})

            // Монтируем /tmp через NODEFS, чтобы site-packages и vendor.zip не съедали WASM RAM
            let pyBaseDir = '/home/pyodide'
            try {
                py.FS.mkdirTree(`${PYODIDE_MOUNT_POINT}/workspaces`)
                py.FS.mkdirTree(`${PYODIDE_MOUNT_POINT}/wheels`)
                py.FS.mount(py.FS.filesystems.NODEFS, {root: WORKSPACE_ROOT_HOST}, `${PYODIDE_MOUNT_POINT}/workspaces`)
                py.FS.mount(py.FS.filesystems.NODEFS, {root: WHEEL_CACHE_DIR}, `${PYODIDE_MOUNT_POINT}/wheels`)
                pyBaseDir = `${PYODIDE_MOUNT_POINT}/workspaces`
                console.log('[Pyodide] Mounted NODEFS workspaces on host /tmp to save WASM RAM')
            } catch (e: any) {
                console.warn('[Pyodide] NODEFS mount unavailable, falling back to MEMFS:', e?.message || e)
            }

            py.globals.set('gateway_bot_log', (bKey: string, text: string) => {
                const bot = activeBots.get(String(bKey))
                if (bot) appendBotLog(bot, String(text))
            })

            py.globals.set('gateway_bot_heartbeat', (bKey: string, rId: string) => {
                const bot = activeBots.get(String(bKey))
                if (bot && bot.runId === String(rId)) {
                    bot.lastHeartbeat = Date.now()
                }
            })

            py.globals.set('gateway_bot_state', (bKey: string, rId: string, state: string, detail: string) => {
                const bot = activeBots.get(String(bKey))
                if (!bot || bot.runId !== String(rId)) return
                if (state === 'running') {
                    bot.status = 'running'
                    bot.lastHeartbeat = Date.now()
                    bot.lastActivityAt = Date.now()
                } else if (state === 'stopped') {
                    bot.status = 'stopped'
                } else if (state === 'error') {
                    bot.status = 'error'
                    bot.lastError = String(detail || 'Python task exited')
                    appendBotLog(bot, `[State] ${bot.lastError}`)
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
                } catch (e: any) {
                    return JSON.stringify({success: false, message: e?.message || String(e)})
                }
            })

            py.globals.set('gateway_http_request', async (reqJson: string) => {
                const req = JSON.parse(String(reqJson || '{}'))
                const bKey = String(req.botKey || '')
                const bot = bKey ? activeBots.get(bKey) : undefined
                if (bot) bot.lastActivityAt = Date.now()

                const method = String(req.method || 'GET').toUpperCase()
                const url = String(req.url || '')
                const headers: Record<string, string> = {}
                for (const [k, v] of Object.entries(req.headers || {})) {
                    if (v !== undefined && v !== null) headers[k] = String(v)
                }

                let body: any = undefined
                if (Array.isArray(req.multipartFields)) {
                    for (const k of Object.keys(headers)) {
                        if (k.toLowerCase() === 'content-type') delete headers[k]
                    }
                    const fd = new FormData()
                    for (const f of req.multipartFields) {
                        if (f.isFile) {
                            const buf = Buffer.from(String(f.base64 || ''), 'base64')
                            const blob = new Blob([buf], {type: f.contentType || 'application/octet-stream'})
                            fd.append(String(f.name), blob, String(f.filename || f.name))
                        } else {
                            fd.append(String(f.name), String(f.value ?? ''))
                        }
                    }
                    body = fd
                } else if (req.bodyBase64) {
                    body = Buffer.from(String(req.bodyBase64), 'base64')
                } else if (req.bodyText !== undefined && req.bodyText !== null) {
                    body = String(req.bodyText)
                }

                const timeoutMs = Math.max(5_000, Math.min(Number(req.timeoutMs) || 60_000, 120_000))
                try {
                    const res = await fetch(url, {
                        method,
                        headers,
                        body: ['GET', 'HEAD'].includes(method) ? undefined : body,
                        redirect: req.allowRedirects === false ? 'manual' : 'follow',
                        signal: AbortSignal.timeout(timeoutMs)
                    })
                    const arrBuf = await res.arrayBuffer()
                    const resHeaders: Record<string, string> = {}
                    res.headers.forEach((v, k) => {
                        resHeaders[k] = v
                    })
                    if (bot) {
                        bot.lastActivityAt = Date.now()
                        bot.lastHeartbeat = Date.now()
                    }
                    return JSON.stringify({
                        ok: true,
                        status: res.status,
                        statusText: res.statusText || '',
                        url: res.url || url,
                        headers: resHeaders,
                        bodyBase64: Buffer.from(arrBuf).toString('base64')
                    })
                } catch (err: any) {
                    return JSON.stringify({
                        ok: false,
                        timeout: err?.name === 'TimeoutError' || err?.name === 'AbortError',
                        error: err?.message || String(err)
                    })
                }
            })

            py.globals.set('gateway_ws_connect', async (cfgJson: string) => {
                const cfg = JSON.parse(String(cfgJson || '{}'))
                const WsCtor = await resolveWebSocketCtor()
                if (!WsCtor) {
                    return JSON.stringify({ok: false, error: 'WebSocket constructor unavailable'})
                }
                const wsId = crypto.randomUUID()
                return await new Promise<string>((resolve) => {
                    try {
                        const opts = cfg.headers && Object.keys(cfg.headers).length ? {headers: cfg.headers} : undefined
                        const sock = cfg.protocols?.length
                            ? new WsCtor(String(cfg.url), cfg.protocols, opts)
                            : new WsCtor(String(cfg.url), opts)
                        const entry: ManagedWs = {socket: sock, queue: [], waiters: [], closed: false}
                        activeWsMap.set(wsId, entry)
                        let settled = false

                        const openTimer = setTimeout(() => {
                            if (!settled) {
                                settled = true
                                activeWsMap.delete(wsId)
                                try {
                                    sock.close()
                                } catch {
                                }
                                resolve(JSON.stringify({ok: false, error: 'WebSocket connect timeout'}))
                            }
                        }, 20_000)

                        const onOpen = () => {
                            clearTimeout(openTimer)
                            if (!settled) {
                                settled = true
                                resolve(JSON.stringify({ok: true, wsId}))
                            }
                        }
                        const onMessage = async (ev: any) => {
                            const data = ev?.data !== undefined ? ev.data : ev
                            if (typeof data === 'string') {
                                pushWsEvent(entry, {type: 'text', data})
                            } else if (Buffer.isBuffer(data)) {
                                pushWsEvent(entry, {type: 'binary', data: data.toString('base64')})
                            } else if (data instanceof ArrayBuffer) {
                                pushWsEvent(entry, {type: 'binary', data: Buffer.from(data).toString('base64')})
                            } else if (data && typeof data.arrayBuffer === 'function') {
                                const ab = await data.arrayBuffer()
                                pushWsEvent(entry, {type: 'binary', data: Buffer.from(ab).toString('base64')})
                            } else {
                                pushWsEvent(entry, {type: 'text', data: String(data)})
                            }
                        }
                        const onClose = (ev: any) => {
                            clearTimeout(openTimer)
                            entry.closed = true
                            activeWsMap.delete(wsId)
                            pushWsEvent(entry, {type: 'close', closeCode: ev?.code || 1000, reason: ev?.reason || ''})
                        }
                        const onError = (err: any) => {
                            clearTimeout(openTimer)
                            const msg = err?.message || 'WebSocket error'
                            if (!settled) {
                                settled = true
                                activeWsMap.delete(wsId)
                                resolve(JSON.stringify({ok: false, error: msg}))
                            } else {
                                entry.closed = true
                                pushWsEvent(entry, {type: 'error', error: msg})
                            }
                        }

                        if (typeof sock.on === 'function') {
                            sock.on('open', onOpen)
                            sock.on('message', onMessage)
                            sock.on('close', (code: number, reason: Buffer) => onClose({
                                code,
                                reason: reason?.toString()
                            }))
                            sock.on('error', onError)
                        } else if (typeof sock.addEventListener === 'function') {
                            sock.addEventListener('open', onOpen)
                            sock.addEventListener('message', onMessage)
                            sock.addEventListener('close', onClose)
                            sock.addEventListener('error', onError)
                        }
                    } catch (e: any) {
                        resolve(JSON.stringify({ok: false, error: e?.message || String(e)}))
                    }
                })
            })

            py.globals.set('gateway_ws_send', async (wsId: string, kind: string, payload: string, bKey?: string) => {
                const entry = activeWsMap.get(String(wsId))
                if (!entry || entry.closed) return
                const bot = bKey ? activeBots.get(String(bKey)) : undefined
                if (bot) bot.lastActivityAt = Date.now()
                if (kind === 'binary') {
                    entry.socket.send(Buffer.from(String(payload), 'base64'))
                } else {
                    entry.socket.send(String(payload))
                }
            })

            py.globals.set('gateway_ws_ping', async (wsId: string) => {
                const entry = activeWsMap.get(String(wsId))
                if (!entry || entry.closed) return
                if (typeof entry.socket.ping === 'function') {
                    try {
                        entry.socket.ping()
                    } catch {
                    }
                }
            })

            py.globals.set('gateway_ws_recv', async (wsId: string, timeoutMs: number, bKey?: string) => {
                const entry = activeWsMap.get(String(wsId))
                if (!entry) return JSON.stringify({type: 'close', closeCode: 1000})
                const bot = bKey ? activeBots.get(String(bKey)) : undefined
                if (entry.queue.length > 0) {
                    if (bot) bot.lastActivityAt = Date.now()
                    return JSON.stringify(entry.queue.shift())
                }
                const ev = await new Promise<any>((resolve) => {
                    const waiter: { resolve: (val: any) => void; timer?: ReturnType<typeof setTimeout> } = {resolve}
                    if (timeoutMs && timeoutMs > 0) {
                        waiter.timer = setTimeout(() => {
                            const idx = entry.waiters.indexOf(waiter)
                            if (idx !== -1) entry.waiters.splice(idx, 1)
                            resolve({type: 'timeout'})
                        }, timeoutMs)
                    }
                    entry.waiters.push(waiter)
                })
                if (bot && ev.type !== 'timeout') {
                    bot.lastActivityAt = Date.now()
                    bot.lastHeartbeat = Date.now()
                }
                return JSON.stringify(ev)
            })

            py.globals.set('gateway_ws_close', async (wsId: string, code: number) => {
                const entry = activeWsMap.get(String(wsId))
                if (!entry) return
                entry.closed = true
                activeWsMap.delete(String(wsId))
                while (entry.waiters.length) {
                    const w = entry.waiters.shift()!
                    if (w.timer) clearTimeout(w.timer)
                    w.resolve({type: 'close', closeCode: code || 1000})
                }
                try {
                    entry.socket.close(code || 1000)
                } catch {
                }
            })

            py.globals.set('gateway_check_lock', async (bKey: string, rId: string) => {
                return await isBotLockOwner(String(bKey), String(rId))
            })

            await py.runPythonAsync(GATEWAY_PYODIDE_BOOTSTRAP)
            const setupFn = py.globals.get('_setup_gateway_base')
            try {
                setupFn(pyBaseDir, MOLOFLOW_DB_PY_SOURCE, AIOHTTP_WASM_TRANSPORT_PY)
            } finally {
                setupFn?.destroy?.()
            }

            return {py, pyBaseDir}
        })().catch((err) => {
            pyodideInstancePromise = null
            throw err
        })
    }
    return pyodideInstancePromise
}

async function ensurePyodideNativePackages(py: any, packages: string[], pushLog: (m: string) => void): Promise<void> {
    const missing = packages
        .map(normalizePkgName)
        .filter(p => p && !loadedPyodidePackages.has(p))
    if (!missing.length) return

    pushLog(`[Pyodide] Загрузка WASM-пакетов: ${missing.join(', ')}`)
    for (const pkg of missing) {
        try {
            await py.loadPackage(pkg)
            loadedPyodidePackages.add(pkg)
        } catch (err: any) {
            pushLog(`[Pyodide] Не удалось загрузить пакет ${pkg}: ${err?.message || err}`)
        }
    }
}

function buildFilesPayload(bundle: GatewayModuleBundle, entryFileOverride?: string) {
    const entryFile = normalizePyFileName(entryFileOverride || bundle.fileName || 'main.py', 'py')
    const filesMap = new Map<string, string>()

    for (const f of bundle.files || []) {
        const p = normalizePyFileName(f.path || f.name, f.format || 'py')
        filesMap.set(p, String(f.code || ''))
    }
    if (!filesMap.has(entryFile) && bundle.code) {
        filesMap.set(entryFile, String(bundle.code))
    }

    const files = Array.from(filesMap.entries()).map(([p, code]) => ({path: p, code}))
    return {entryFile, files}
}

async function writeVendorZipToDisk(bKey: string, b64?: string): Promise<string> {
    if (!b64 || !b64.trim()) return ''
    await fs.mkdir(WHEEL_CACHE_DIR, {recursive: true})
    const fileName = `vendor_${bKey}.zip`
    const hostPath = path.join(WHEEL_CACHE_DIR, fileName)
    await fs.writeFile(hostPath, Buffer.from(b64, 'base64'))
    return `${PYODIDE_MOUNT_POINT}/wheels/${fileName}`
}

// ---------------------------------------------------------------------------
// 7. Запуск нативного Python-процесса (оптимально для 512 МБ RAM!)
// ---------------------------------------------------------------------------
async function installNativePythonDeps(pythonBin: string, deps: Record<string, string>, targetDir: string, pushLog: (m: string) => void) {
    const specs = Object.entries(deps || {})
        .map(([k, v]) => {
            const name = normalizePkgName(k)
            if (!name || STDLIB_IGNORED.has(name)) return null
            const ver = String(v || '').trim()
            return !ver || ver === 'latest' || ver === '*' ? name : `${name}${/^[<>=!~]/.test(ver) ? ver : `==${ver}`}`
        })
        .filter(Boolean) as string[]
    if (!specs.length) return

    const hash = crypto.createHash('sha1').update(specs.sort().join('|')).digest('hex').slice(0, 12)
    const marker = path.join(targetDir, `.installed_${hash}`)
    if (nodeFs.existsSync(marker)) return

    await fs.mkdir(targetDir, {recursive: true})
    pushLog(`[Native Python] Установка зависимостей: ${specs.join(', ')}`)
    await new Promise<void>((resolve, reject) => {
        const proc = spawn(pythonBin, ['-m', 'pip', 'install', '--no-cache-dir', '--disable-pip-version-check', '--target', targetDir, ...specs], {
            stdio: ['ignore', 'pipe', 'pipe'],
        })
        let errOut = ''
        proc.stderr.on('data', d => {
            errOut += d.toString()
        })
        proc.on('close', code => {
            if (code === 0) {
                nodeFs.writeFileSync(marker, 'ok')
                resolve()
            } else {
                reject(new Error(`pip install exited with ${code}: ${errOut.slice(-400)}`))
            }
        })
    })
}

async function launchNativeBot(bot: ManagedPythonBot, bundle: GatewayModuleBundle, entryFile: string, files: Array<{
    path: string;
    code: string
}>, pythonBin: string) {
    const botDir = path.join(WORKSPACE_ROOT_HOST, 'native_bots', bot.key)
    const depsDir = path.join(WORKSPACE_ROOT_HOST, 'native_deps', bot.key)
    await fs.rm(botDir, {recursive: true, force: true})
    await fs.mkdir(botDir, {recursive: true})

    await fs.writeFile(path.join(botDir, 'moloflow_db.py'), MOLOFLOW_DB_PY_SOURCE, 'utf8')
    for (const f of files) {
        const full = path.join(botDir, f.path)
        await fs.mkdir(path.dirname(full), {recursive: true})
        await fs.writeFile(full, f.code, 'utf8')
    }

    await installNativePythonDeps(pythonBin, bundle.dependencies || {}, depsDir, m => appendBotLog(bot, m))

    const runnerCode = `
import asyncio, inspect, os, sys
sys.path.insert(0, ${JSON.stringify(botDir)})
sys.path.insert(0, ${JSON.stringify(depsDir)})
os.chdir(${JSON.stringify(botDir)})
import moloflow_db
moloflow_db.db.configure(${JSON.stringify(bundle.enterpriseId)})
with open(${JSON.stringify(path.join(botDir, entryFile))}, "r", encoding="utf-8") as fh:
    src = fh.read()
ns = {"__name__": "__molo_bot__", "__file__": ${JSON.stringify(path.join(botDir, entryFile))}, "db": moloflow_db.db}
exec(compile(src, ${JSON.stringify(entryFile)}, "exec"), ns)
fn = ns.get("main") or ns.get("handler") or ns.get("run")
if not fn:
    raise RuntimeError("Entry function main/handler/run not found")
sig = inspect.signature(fn)
res = fn({}) if len(sig.parameters) > 0 else fn()
if inspect.isawaitable(res):
    asyncio.run(res)
`
    const runnerPath = path.join(botDir, '__molo_native_runner__.py')
    await fs.writeFile(runnerPath, runnerCode, 'utf8')

    const dbToken = createInternalDbToken(bundle.enterpriseId)
    const child = spawn(pythonBin, ['-u', runnerPath], {
        cwd: botDir,
        env: {
            ...process.env,
            PYTHONUNBUFFERED: '1',
            MOLO_API_URL: `http://127.0.0.1:${env.PORT}`,
            MOLO_DB_TOKEN: dbToken,
            MOLO_ENTERPRISE_ID: bundle.enterpriseId,
        },
        stdio: ['pipe', 'pipe', 'pipe'],
    })

    bot.process = child
    bot.pid = child.pid
    bot.status = 'running'
    bot.lastHeartbeat = Date.now()
    bot.lastActivityAt = Date.now()

    child.stdout.on('data', (chunk) => {
        for (const line of chunk.toString().split(/\r?\n/)) {
            if (line.trim()) appendBotLog(bot, line)
        }
        bot.lastHeartbeat = Date.now()
    })
    child.stderr.on('data', (chunk) => {
        for (const line of chunk.toString().split(/\r?\n/)) {
            if (line.trim()) appendBotLog(bot, line)
        }
        bot.lastHeartbeat = Date.now()
    })
    child.on('exit', (code, signal) => {
        if (bot.runId && activeBots.get(bot.key)?.runId === bot.runId) {
            if (bot.manuallyStopped || isShuttingDown) {
                bot.status = 'stopped'
            } else {
                bot.status = 'error'
                bot.lastError = `Process exited (code=${code}, signal=${signal})`
                appendBotLog(bot, `[Exit] ${bot.lastError}`)
            }
        }
    })
}

// ---------------------------------------------------------------------------
// 8. Публичный API менеджера ботов
// ---------------------------------------------------------------------------
export async function startGatewayPythonBot(
    bundle: GatewayModuleBundle,
    slug: string,
    entryFileOverride?: string,
    opts?: { isRestart?: boolean }
): Promise<ManagedPythonBot> {
    const key = botKey(bundle.enterpriseId, bundle.moduleId)

    if (startingLocks.has(key)) {
        return startingLocks.get(key)!
    }

    const startPromise = (async () => {
        const mem = getMemorySnapshot()
        const prev = activeBots.get(key)
        const pythonBin = findPythonExecutable()
        const engine: 'native-python' | 'node-pyodide' = pythonBin ? 'native-python' : 'node-pyodide'

        if (engine === 'node-pyodide' && mem.pressure === 'critical' && !prev) {
            throw new Error(`Memory pressure critical (${mem.effectiveUsedMb}/${mem.cgroupLimitMb} MB): refusing to start new Pyodide bot`)
        }

        if (prev) {
            await stopGatewayPythonBot(bundle.enterpriseId, bundle.moduleId, {
                keepManualFlag: false,
                preserveStats: true
            })
        }

        const runId = crypto.randomUUID()
        const now = Date.now()
        const restartCount = opts?.isRestart ? (prev?.restartCount ?? 0) + 1 : (prev?.restartCount ?? 0)
        const restartTimestamps = (prev?.restartTimestamps || []).filter(t => now - t < 10 * 60 * 1000)
        if (opts?.isRestart) restartTimestamps.push(now)

        const {entryFile, files} = buildFilesPayload(bundle, entryFileOverride)

        const bot: ManagedPythonBot = {
            key,
            runId,
            moduleId: bundle.moduleId,
            enterpriseId: bundle.enterpriseId,
            slug,
            name: bundle.name,
            entryFile,
            engine,
            status: 'starting',
            startedAt: now,
            lastHeartbeat: now,
            lastActivityAt: now,
            restartCount,
            restartTimestamps,
            nextRestartAllowedAt: 0,
            logs: prev?.logs ? prev.logs.slice(-30) : [],
            manuallyStopped: false,
        }

        activeBots.set(key, bot)
        bundleFingerprints.set(key, computeBundleHash(bundle))
        await acquireBotLock(key, runId)

        try {
            if (engine === 'native-python' && pythonBin) {
                await launchNativeBot(bot, bundle, entryFile, files, pythonBin)
            } else {
                const {py} = await getGatewayPyodide()
                const vendorZipPath = await writeVendorZipToDisk(key, bundle.vendorZipBase64)
                const {pyodidePackages, wheelPyodidePaths} = await resolveGatewayPyodideDepsToDisk(
                    bundle.dependencies,
                    Boolean(vendorZipPath),
                    bundle.pyodidePackages,
                    m => appendBotLog(bot, m)
                )
                await ensurePyodideNativePackages(py, pyodidePackages, m => appendBotLog(bot, m))

                const launchFn = py.globals.get('_launch_bot_in_pyodide')
                try {
                    await launchFn(
                        key,
                        runId,
                        bundle.enterpriseId,
                        entryFile,
                        JSON.stringify(files),
                        vendorZipPath,
                        JSON.stringify(wheelPyodidePaths)
                    )
                } finally {
                    launchFn?.destroy?.()
                }
            }
            return bot
        } catch (err: any) {
            bot.status = 'error'
            bot.lastError = err?.message || String(err)
            appendBotLog(bot, `[Start Error] ${bot.lastError}`)
            const backoffSec = Math.min(300, 10 * Math.pow(2, Math.min(restartTimestamps.length, 5)))
            bot.nextRestartAllowedAt = Date.now() + backoffSec * 1000
            return bot
        }
    })().finally(() => {
        startingLocks.delete(key)
    })

    startingLocks.set(key, startPromise)
    return startPromise
}

export async function stopGatewayPythonBot(
    enterpriseId: string,
    moduleId: string,
    opts?: { keepManualFlag?: boolean; preserveStats?: boolean }
): Promise<boolean> {
    const key = botKey(enterpriseId, moduleId)
    const bot = activeBots.get(key)
    if (!bot) return false

    if (opts?.keepManualFlag !== false) {
        bot.manuallyStopped = true
    }

    await releaseBotLock(key, bot.runId)

    if (bot.engine === 'native-python' && bot.process) {
        try {
            bot.process.kill('SIGTERM')
            setTimeout(() => {
                try {
                    if (bot.process && !bot.process.killed) bot.process.kill('SIGKILL')
                } catch {
                }
            }, 4000).unref?.()
        } catch {
        }
    } else if (pyodideInstancePromise) {
        try {
            const {py} = await pyodideInstancePromise
            const stopFn = py.globals.get('_stop_bot_task_async')
            try {
                await stopFn(key)
            } finally {
                stopFn?.destroy?.()
            }
        } catch {
        }
    }

    bot.status = 'stopped'
    if (!opts?.preserveStats && opts?.keepManualFlag === false) {
        activeBots.delete(key)
    }
    return true
}

export async function shutdownAllBots(): Promise<void> {
    isShuttingDown = true
    if (supervisorTimer) {
        clearInterval(supervisorTimer);
        supervisorTimer = null
    }
    if (hotReloadTimer) {
        clearInterval(hotReloadTimer);
        hotReloadTimer = null
    }
    if (selfPingTimer) {
        clearInterval(selfPingTimer);
        selfPingTimer = null
    }

    for (const bot of Array.from(activeBots.values())) {
        await stopGatewayPythonBot(bot.enterpriseId, bot.moduleId, {keepManualFlag: false})
    }
    for (const [wsId, entry] of Array.from(activeWsMap.entries())) {
        entry.closed = true
        try {
            entry.socket.close(1001)
        } catch {
        }
        activeWsMap.delete(wsId)
    }
}

export async function runPythonScriptOnce(
    bundle: GatewayModuleBundle,
    context: Record<string, any>,
    entryFileOverride?: string
): Promise<{ ok: boolean; result?: any; error?: string; logs: string[] }> {
    const runKey = `once_${crypto.randomBytes(6).toString('hex')}`
    const logs: string[] = []
    const {entryFile, files} = buildFilesPayload(bundle, entryFileOverride)

    const {py} = await getGatewayPyodide()
    const vendorZipPath = await writeVendorZipToDisk(runKey, bundle.vendorZipBase64)
    const {pyodidePackages, wheelPyodidePaths} = await resolveGatewayPyodideDepsToDisk(
        bundle.dependencies,
        Boolean(vendorZipPath),
        bundle.pyodidePackages,
        m => logs.push(m)
    )
    await ensurePyodideNativePackages(py, pyodidePackages, m => logs.push(m))

    const runFn = py.globals.get('_run_script_once_in_pyodide')
    try {
        const raw = await runFn(
            runKey,
            bundle.enterpriseId,
            entryFile,
            JSON.stringify(files),
            JSON.stringify(context || {}),
            vendorZipPath,
            JSON.stringify(wheelPyodidePaths)
        )
        const parsed = JSON.parse(String(raw || '{}'))
        return {ok: !!parsed.ok, result: parsed.result, error: parsed.error, logs}
    } finally {
        runFn?.destroy?.()
        if (vendorZipPath) {
            await fs.rm(path.join(WHEEL_CACHE_DIR, `vendor_${runKey}.zip`), {force: true}).catch(() => {
            })
        }
    }
}

async function verifyPyodideTaskAlive(bot: ManagedPythonBot): Promise<boolean> {
    if (bot.engine === 'native-python') {
        return Boolean(bot.process && bot.process.exitCode === null && !bot.process.killed)
    }
    if (!pyodideInstancePromise) return false
    try {
        const {py} = await pyodideInstancePromise
        const fn = py.globals.get('_is_bot_task_alive')
        try {
            return Boolean(fn(bot.key, bot.runId))
        } finally {
            fn?.destroy?.()
        }
    } catch {
        return false
    }
}

export function getGatewayBotStatus(enterpriseId: string, moduleId: string) {
    const bot = activeBots.get(botKey(enterpriseId, moduleId))
    if (!bot) return null
    return {
        key: bot.key,
        name: bot.name,
        slug: bot.slug,
        engine: bot.engine,
        status: bot.status,
        running: bot.status === 'running',
        pid: bot.pid,
        startedAt: bot.startedAt,
        lastHeartbeat: bot.lastHeartbeat,
        lastActivityAt: bot.lastActivityAt,
        idleSec: Math.floor((Date.now() - bot.lastActivityAt) / 1000),
        restartCount: bot.restartCount,
        lastError: bot.lastError,
        logs: bot.logs.slice(-30),
    }
}

export function listGatewayBotsSummary() {
    const items = Array.from(activeBots.values()).map(b => ({
        key: b.key,
        name: b.name,
        slug: b.slug,
        engine: b.engine,
        status: b.status,
        restartCount: b.restartCount,
        startedAt: b.startedAt,
        idleSec: Math.floor((Date.now() - b.lastActivityAt) / 1000),
        lastError: b.lastError,
    }))
    return {
        total: items.length,
        running: items.filter(i => i.status === 'running').length,
        error: items.filter(i => i.status === 'error' || i.status === 'stalled').length,
        items,
    }
}

// ---------------------------------------------------------------------------
// 9. Supervisor & Reconcile (единый мьютекс, честный watchdog, без гонок)
// ---------------------------------------------------------------------------
export async function ensureGatewayBotsAlive(): Promise<{
    checked: number;
    revived: number;
    stalled: number;
    skippedReason?: string
}> {
    if (isShuttingDown) return {checked: 0, revived: 0, stalled: 0, skippedReason: 'shutting_down'}
    if (!isGatewayLeader()) return {checked: 0, revived: 0, stalled: 0, skippedReason: 'standby'}

    if (reconcileInFlight) {
        return reconcileInFlight
    }

    reconcileInFlight = (async () => {
        let checked = 0
        let revived = 0
        let stalled = 0

        try {
            const endpointsCol = await getEndpoints()
            const published = await endpointsCol.find({enabled: true}).toArray()
            const now = Date.now()
            const stallMs = env.GATEWAY_BOT_STALL_TIMEOUT_SEC * 1000

            for (const ep of published) {
                if (!ep.enterpriseId || !ep.moduleId) continue
                const key = botKey(ep.enterpriseId, String(ep.moduleId))
                const existing = activeBots.get(key)

                if (existing?.manuallyStopped || startingLocks.has(key)) continue

                const freshBundle = await loadModuleBundleFromDb(ep.enterpriseId, String(ep.moduleId))
                const bundle = mergeBundleWithVendor(freshBundle, ep.moduleBundle)
                if (!bundle || bundle.format !== 'py') continue

                const isBot = ep.isBot || isBotPythonCode(bundle.code, bundle.files)
                if (!isBot) continue

                checked++

                if (existing && existing.status === 'running') {
                    const actuallyAlive = await verifyPyodideTaskAlive(existing)
                    const isStalled = (now - existing.lastActivityAt) > stallMs
                    if (!actuallyAlive) {
                        existing.status = 'error'
                        existing.lastError = 'Runtime task died silently'
                        appendBotLog(existing, '[Supervisor] Обнаружена мёртвая задача — требуется перезапуск')
                    } else if (isStalled) {
                        stalled++
                        existing.status = 'stalled'
                        existing.lastError = `No polling/WS activity for ${Math.floor((now - existing.lastActivityAt) / 1000)}s`
                        appendBotLog(existing, `[Supervisor] Бот завис: ${existing.lastError}`)
                    } else {
                        continue
                    }
                }

                if (existing && existing.nextRestartAllowedAt > now) {
                    continue
                }

                // Circuit breaker: защита от бесконечного цикла рестартов при сломанном токене/коде
                const recentRestarts = (existing?.restartTimestamps || []).filter(t => now - t < 10 * 60 * 1000)
                if (recentRestarts.length >= env.GATEWAY_BOT_MAX_RESTARTS_WINDOW) {
                    if (existing) {
                        existing.status = 'error'
                        existing.lastError = `Restart limit reached (${recentRestarts.length} in 10m), cooling down`
                        existing.nextRestartAllowedAt = now + 5 * 60 * 1000
                    }
                    continue
                }

                revived++
                await startGatewayPythonBot(bundle, ep.slug, ep.file, {isRestart: Boolean(existing)})
            }
        } catch (err: any) {
            console.error('[Supervisor] Reconcile error:', err?.message || err)
            return {checked, revived, stalled, skippedReason: err?.message || 'db_error'}
        } finally {
            initialBootCompleted = true
        }

        return {checked, revived, stalled}
    })().finally(() => {
        reconcileInFlight = null
    })

    return reconcileInFlight
}

export function triggerBackgroundReconcile(): void {
    if (!reconcileInFlight && isGatewayLeader() && !isShuttingDown) {
        void ensureGatewayBotsAlive()
    }
}

async function checkHotReload(): Promise<void> {
    if (!isGatewayLeader() || isShuttingDown) return
    try {
        for (const bot of Array.from(activeBots.values())) {
            if (bot.manuallyStopped || startingLocks.has(bot.key)) continue
            const fresh = await loadModuleBundleFromDb(bot.enterpriseId, bot.moduleId)
            if (!fresh) continue
            const newHash = computeBundleHash(fresh)
            const oldHash = bundleFingerprints.get(bot.key)
            if (oldHash && oldHash !== newHash) {
                console.log(`[HotReload] Code/deps changed for ${bot.slug}, restarting...`)
                const ep = await (await getEndpoints()).findOne({
                    enterpriseId: bot.enterpriseId,
                    moduleId: bot.moduleId,
                    enabled: true
                })
                const merged = mergeBundleWithVendor(fresh, ep?.moduleBundle)
                if (merged) {
                    await startGatewayPythonBot(merged, bot.slug, bot.entryFile, {isRestart: true})
                }
            }
        }
    } catch (err: any) {
        console.warn('[HotReload] Check failed:', err?.message || err)
    }
}

export async function initGatewayPythonBots(): Promise<void> {
    await ensureGatewayBotsAlive()

    if (!supervisorTimer) {
        supervisorTimer = setInterval(() => {
            void ensureGatewayBotsAlive()
        }, env.GATEWAY_SUPERVISOR_INTERVAL_MS)
        supervisorTimer.unref?.()
    }

    if (!hotReloadTimer) {
        hotReloadTimer = setInterval(() => {
            void checkHotReload()
        }, env.GATEWAY_HOT_RELOAD_INTERVAL_MS)
        hotReloadTimer.unref?.()
    }
}

export function startGatewayKeepAlive(publicUrl?: string): void {
    // Самопинг выключен по умолчанию (надёжность обеспечивает внешний Cron + Supervisor)
    if (!env.GATEWAY_ENABLE_SELF_PING || !publicUrl || selfPingTimer) return
    const cleanUrl = publicUrl.trim().replace(/\/+$/, '')
    selfPingTimer = setInterval(async () => {
        try {
            await fetch(`${cleanUrl}/health`, {
                headers: {'User-Agent': 'MoloFlow-KeepAlive/2.0'},
                signal: AbortSignal.timeout(10_000),
            })
        } catch {
        }
    }, 4 * 60 * 1000)
    selfPingTimer.unref?.()
}