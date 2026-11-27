// src/plugins/pyodideTransport.ts
import crypto from 'node:crypto'

export const PYODIDE_NATIVE_PACKAGES = new Set([
    'pydantic',
    'pydantic-core',
    'numpy',
    'pandas',
    'scipy',
    'matplotlib',
    'pillow',
    'lxml',
    'cryptography',
    'cffi',
    'bcrypt',
    'pynacl',
    'pyyaml',
    'regex',
    'orjson',
    'ujson',
    'markupsafe',
    'msgpack',
    'greenlet',
    'yarl',
    'multidict',
    'frozenlist',
    'propcache',
])

export const WASM_BRIDGED_PACKAGES = new Set(['aiohttp'])

export const STDLIB_IGNORED = new Set([
    'moloflow-db',
    'sys',
    'os',
    'asyncio',
    'json',
    'logging',
    'typing',
    're',
    'datetime',
    'time',
    'math',
    'collections',
    'inspect',
    'traceback',
    'dataclasses',
    'pathlib',
    'urllib',
    'http',
    'ssl',
    'socket',
])

export function normalizePkgName(name: string): string {
    return String(name || '')
        .trim()
        .toLowerCase()
        .replace(/[-_.]+/g, '-')
}

export function computeDepsHash(deps: Record<string, string> | undefined | null): string {
    return Object.entries(deps || {})
        .map(([key, val]) => `${normalizePkgName(key)}=${String(val || '').trim()}`)
        .sort()
        .join('|')
}

// ---------------------------------------------------------------------------
// Резолвер pure-Python пакетов с PyPI (фоллбэк, если vendorZipBase64 не передан)
// ---------------------------------------------------------------------------
const metaCache = new Map<string, { at: number; data: any }>()
const wheelB64Cache = new Map<string, string>()

function parseVersion(ver: string): number[] | null {
    const clean = ver.trim().replace(/^v/i, '')
    if (/(?:a|b|rc|dev|alpha|beta)\d*/i.test(clean)) {
        return null
    }

    const parts = (clean.split(/[+-]/)[0] || '').split('.').map(Number)
    if (!parts.length || parts.some(part => !Number.isFinite(part))) {
        return null
    }
    return parts
}

function compareVersions(a: number[], b: number[]): number {
    const len = Math.max(a.length, b.length)
    for (let i = 0; i < len; i++) {
        const diff = (a[i] ?? 0) - (b[i] ?? 0)
        if (diff !== 0) {
            return diff > 0 ? 1 : -1
        }
    }
    return 0
}

function satisfiesClause(ver: number[], clause: string): boolean {
    const match = clause.match(/^(===|==|!=|<=|>=|~=|~|\^|<|>)\s*(.+)$/)
    if (!match) {
        const exact = parseVersion(clause)
        return exact ? compareVersions(ver, exact) === 0 : true
    }

    const operator = match[1]
    const target = parseVersion(match[2].replace(/\.\*$/, '').trim())
    if (!target) {
        return true
    }

    const cmp = compareVersions(ver, target)

    switch (operator) {
        case '==':
        case '===':
            if (match[2].includes('*')) {
                return target.every((num, idx) => (ver[idx] ?? 0) === num)
            }
            return cmp === 0
        case '!=':
            return cmp !== 0
        case '>=':
            return cmp >= 0
        case '<=':
            return cmp <= 0
        case '>':
            return cmp > 0
        case '<':
            return cmp < 0
        case '^': {
            const upper = [target[0] + 1, 0, 0]
            return cmp >= 0 && compareVersions(ver, upper) < 0
        }
        case '~=':
        case '~': {
            const prefixLen = Math.max(1, target.length - 1)
            const upper = [...target.slice(0, prefixLen)]
            upper[prefixLen - 1] = (upper[prefixLen - 1] ?? 0) + 1
            return cmp >= 0 && compareVersions(ver, upper) < 0
        }
        default:
            return true
    }
}

function satisfiesSpec(verStr: string, spec: string): boolean {
    const clean = String(spec || '').trim()
    if (!clean || clean === 'latest' || clean === '*') {
        return true
    }

    const ver = parseVersion(verStr)
    if (!ver) {
        return false
    }

    return clean
        .split(',')
        .map(item => item.trim())
        .filter(Boolean)
        .every(clause => satisfiesClause(ver, clause))
}

function shouldSkipMarker(markerRaw: string): boolean {
    const marker = markerRaw.toLowerCase()
    if (!marker) {
        return false
    }
    if (/\bextra\s*(?:==|in\b)/.test(marker)) {
        return true
    }
    if (/(?:sys_platform|platform_system|os_name)\s*==\s*['"](?:win32|cygwin|windows|nt|darwin)['"]/.test(marker)) {
        return true
    }
    if (/implementation_name\s*==\s*['"]pypy['"]/.test(marker)) {
        return true
    }

    const pyLt = marker.match(/python_version\s*<\s*['"](\d+\.\d+)['"]/)
    if (pyLt) {
        const req = parseVersion(pyLt[1])
        if (req && compareVersions([3, 12], req) >= 0) {
            return true
        }
    }

    return false
}

function parseRequiresDist(raw: string): { name: string; spec: string } | null {
    const [depPart, markerPart] = String(raw || '').split(';')
    if (markerPart && shouldSkipMarker(markerPart)) {
        return null
    }

    const match = (depPart || '')
        .trim()
        .match(/^([A-Za-z0-9][A-Za-z0-9._-]*)(?:\[[^\]]*\])?\s*(?:\(([^)]*)\)|(.*))?$/)

    if (!match) {
        return null
    }

    const name = normalizePkgName(match[1])
    if (!name || STDLIB_IGNORED.has(name)) {
        return null
    }

    return {
        name,
        spec: String(match[2] ?? match[3] ?? '').trim(),
    }
}

async function fetchPypiMeta(pkgName: string, exactVersion?: string): Promise<any | null> {
    const clean = normalizePkgName(pkgName)
    const cacheKey = exactVersion ? `${clean}@${exactVersion}` : clean
    const cached = metaCache.get(cacheKey)

    if (cached && Date.now() - cached.at < 10 * 60 * 1000) {
        return cached.data
    }

    const url = exactVersion
        ? `https://pypi.org/pypi/${encodeURIComponent(clean)}/${encodeURIComponent(exactVersion)}/json`
        : `https://pypi.org/pypi/${encodeURIComponent(clean)}/json`

    try {
        const res = await fetch(url, {
            headers: {'User-Agent': 'MoloFlow-Gateway/2.0'},
            signal: AbortSignal.timeout(12000),
        })
        if (!res.ok) {
            return null
        }

        const data = await res.json()
        metaCache.set(cacheKey, {at: Date.now(), data})
        return data
    } catch {
        return null
    }
}

function pickPureWheel(files: any[]): any | null {
    if (!Array.isArray(files)) {
        return null
    }

    const valid = files.filter(
        (file: any) => !file?.yanked && file?.packagetype === 'bdist_wheel' && file?.url && file?.filename
    )

    return (
        valid.find((file: any) => /py3-none-any\.whl$/i.test(file.filename)) ||
        valid.find((file: any) => /none-any\.whl$/i.test(file.filename)) ||
        null
    )
}

export async function resolvePyodideDeps(
    deps: Record<string, string> | undefined | null,
    hasVendorZip: boolean,
    preResolvedPyodidePkgs: string[] | undefined,
    pushLog: (msg: string) => void
): Promise<{
    pyodidePackages: string[]
    extraWheels: Array<{ name: string; version: string; base64: string }>
}> {
    const pyodidePkgs = new Set<string>(preResolvedPyodidePkgs || [])
    const extraWheels: Array<{ name: string; version: string; base64: string }> = []

    if (hasVendorZip && preResolvedPyodidePkgs) {
        return {
            pyodidePackages: Array.from(pyodidePkgs),
            extraWheels,
        }
    }

    const queue = Object.entries(deps || {})
        .map(([key, val]) => ({
            name: normalizePkgName(key),
            spec: String(val || 'latest').trim(),
        }))
        .filter(item => item.name && !STDLIB_IGNORED.has(item.name))

    if (!queue.length) {
        return {
            pyodidePackages: Array.from(pyodidePkgs),
            extraWheels,
        }
    }

    pushLog(`[Gateway] Подгрузка зависимостей из PyPI: ${queue.map(item => item.name).join(', ')}...`)

    const visited = new Set<string>()

    while (queue.length > 0 && visited.size < 80) {
        const current = queue.shift()!
        if (visited.has(current.name)) {
            continue
        }
        visited.add(current.name)

        if (WASM_BRIDGED_PACKAGES.has(current.name)) {
            // Don't install the bridged package itself, but DO resolve its
            // transitive dependencies (e.g. aiohttp → multidict, yarl, frozenlist)
            // so that libraries like aiogram that import them directly still work.
            const bridgedMeta = await fetchPypiMeta(current.name)
            if (bridgedMeta) {
                const bridgedDist: string[] = Array.isArray(bridgedMeta.info?.requires_dist)
                    ? bridgedMeta.info.requires_dist : []
                for (const reqRaw of bridgedDist) {
                    const parsed = parseRequiresDist(reqRaw)
                    if (parsed && !visited.has(parsed.name)) {
                        queue.push(parsed)
                    }
                }
            }
            continue
        }

        if (PYODIDE_NATIVE_PACKAGES.has(current.name)) {
            pyodidePkgs.add(current.name)
            continue
        }

        const root = await fetchPypiMeta(current.name)
        if (!root) {
            pushLog(`[Gateway] Пакет «${current.name}» не найден в PyPI`)
            continue
        }

        const releases = root.releases || {}
        const latest = String(root.info?.version || '')
        let targetVersion = latest
        let targetFiles: any[] = root.urls || releases[latest] || []
        let requiresDist: string[] = Array.isArray(root.info?.requires_dist) ? root.info.requires_dist : []

        if (current.spec && current.spec !== 'latest' && current.spec !== '*') {
            const candidates = Object.keys(releases)
                .filter(ver => satisfiesSpec(ver, current.spec))
                .map(ver => ({ver, tuple: parseVersion(ver)!}))
                .filter(item => item.tuple !== null)
                .sort((a, b) => compareVersions(b.tuple, a.tuple))

            const picked = candidates.find(item => pickPureWheel(releases[item.ver])) || candidates[0]
            if (picked && picked.ver !== latest) {
                targetVersion = picked.ver
                targetFiles = releases[targetVersion] || []
                const meta = await fetchPypiMeta(current.name, targetVersion)
                requiresDist = Array.isArray(meta?.info?.requires_dist) ? meta.info.requires_dist : []
            }
        }

        const wheel = pickPureWheel(targetFiles)
        if (!wheel) {
            pyodidePkgs.add(current.name)
            continue
        }

        for (const reqRaw of requiresDist) {
            const parsed = parseRequiresDist(reqRaw)
            if (parsed && !visited.has(parsed.name)) {
                queue.push(parsed)
            }
        }

        if (hasVendorZip) {
            continue
        }

        const cacheKey = `${wheel.filename}@${targetVersion}`
        let base64 = wheelB64Cache.get(cacheKey)

        if (!base64) {
            try {
                const res = await fetch(wheel.url, {
                    headers: {'User-Agent': 'MoloFlow-Gateway/2.0'},
                    signal: AbortSignal.timeout(30000),
                })
                if (res.ok) {
                    base64 = Buffer.from(await res.arrayBuffer()).toString('base64')
                    wheelB64Cache.set(cacheKey, base64)
                }
            } catch (err: any) {
                pushLog(`[Gateway] Не удалось скачать ${wheel.filename}: ${err?.message || err}`)
            }
        }

        if (base64) {
            extraWheels.push({
                name: current.name,
                version: targetVersion,
                base64,
            })
        }
    }

    return {
        pyodidePackages: Array.from(pyodidePkgs),
        extraWheels,
    }
}

// ---------------------------------------------------------------------------
// Node.js сетевые мосты для Pyodide (HTTP fetch + WebSocket)
// ---------------------------------------------------------------------------
interface ManagedWs {
    socket: any
    queue: any[]
    waiters: Array<(val: any) => void>
    closed: boolean
}

const activeWsMap = new Map<string, ManagedWs>()

function pushWsEvent(entry: ManagedWs, event: any) {
    const waiter = entry.waiters.shift()
    if (waiter) {
        waiter(event)
    } else {
        entry.queue.push(event)
    }
}

async function resolveWebSocketCtor(): Promise<any> {
    if (typeof (globalThis as any).WebSocket === 'function') {
        return (globalThis as any).WebSocket
    }
    try {
        const wsMod: any = await import('ws')
        return wsMod.WebSocket || wsMod.default
    } catch {
        return null
    }
}

export function attachNodeNetworkBridges(py: any) {
    py.globals.set('gateway_http_request', async (reqJson: string) => {
        const req = JSON.parse(String(reqJson || '{}'))
        const method = String(req.method || 'GET').toUpperCase()
        const url = String(req.url || '')

        const headers: Record<string, string> = {}
        for (const [key, val] of Object.entries(req.headers || {})) {
            if (val !== undefined && val !== null) {
                headers[key] = String(val)
            }
        }

        let body: any = undefined

        if (Array.isArray(req.multipartFields)) {
            for (const key of Object.keys(headers)) {
                if (key.toLowerCase() === 'content-type') {
                    delete headers[key]
                }
            }
            const formData = new FormData()
            for (const field of req.multipartFields) {
                if (field.isFile) {
                    const buf = Buffer.from(String(field.base64 || ''), 'base64')
                    const blob = new Blob([buf], {
                        type: field.contentType || 'application/octet-stream',
                    })
                    formData.append(String(field.name), blob, String(field.filename || field.name))
                } else {
                    formData.append(String(field.name), String(field.value ?? ''))
                }
            }
            body = formData
        } else if (req.bodyBase64) {
            body = Buffer.from(String(req.bodyBase64), 'base64')
        } else if (req.bodyText !== undefined && req.bodyText !== null) {
            body = String(req.bodyText)
        }

        const timeoutMs = Math.max(5000, Math.min(Number(req.timeoutMs) || 60000, 120000))

        try {
            const res = await fetch(url, {
                method,
                headers,
                body: ['GET', 'HEAD'].includes(method) ? undefined : body,
                redirect: req.allowRedirects === false ? 'manual' : 'follow',
                signal: AbortSignal.timeout(timeoutMs),
            })

            const arrBuf = await res.arrayBuffer()
            const resHeaders: Record<string, string> = {}
            res.headers.forEach((value, key) => {
                resHeaders[key] = value
            })

            return JSON.stringify({
                ok: true,
                status: res.status,
                statusText: res.statusText || '',
                url: res.url || url,
                headers: resHeaders,
                bodyBase64: Buffer.from(arrBuf).toString('base64'),
            })
        } catch (err: any) {
            return JSON.stringify({
                ok: false,
                timeout: err?.name === 'TimeoutError' || err?.name === 'AbortError',
                error: err?.message || String(err),
            })
        }
    })

    py.globals.set('gateway_ws_connect', async (cfgJson: string) => {
        const cfg = JSON.parse(String(cfgJson || '{}'))
        const WsCtor = await resolveWebSocketCtor()
        if (!WsCtor) {
            return JSON.stringify({ok: false, error: 'WebSocket недоступен'})
        }

        const wsId = crypto.randomUUID()

        return await new Promise<string>((resolve) => {
            try {
                const socket = cfg.protocols?.length
                    ? new WsCtor(String(cfg.url), cfg.protocols)
                    : new WsCtor(String(cfg.url))

                const entry: ManagedWs = {
                    socket,
                    queue: [],
                    waiters: [],
                    closed: false,
                }
                activeWsMap.set(wsId, entry)
                let settled = false

                const onOpen = () => {
                    if (!settled) {
                        settled = true
                        resolve(JSON.stringify({ok: true, wsId}))
                    }
                }

                const onMessage = async (event: any) => {
                    const data = event?.data !== undefined ? event.data : event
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

                const onClose = (event: any) => {
                    entry.closed = true
                    activeWsMap.delete(wsId)
                    pushWsEvent(entry, {
                        type: 'close',
                        closeCode: event?.code || 1000,
                        reason: event?.reason || '',
                    })
                }

                const onError = (err: any) => {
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

                if (typeof socket.addEventListener === 'function') {
                    socket.addEventListener('open', onOpen)
                    socket.addEventListener('message', onMessage)
                    socket.addEventListener('close', onClose)
                    socket.addEventListener('error', onError)
                } else if (typeof socket.on === 'function') {
                    socket.on('open', onOpen)
                    socket.on('message', onMessage)
                    socket.on('close', (code: number, reason: Buffer) => {
                        onClose({code, reason: reason?.toString()})
                    })
                    socket.on('error', onError)
                }
            } catch (err: any) {
                resolve(JSON.stringify({ok: false, error: err?.message || String(err)}))
            }
        })
    })

    py.globals.set('gateway_ws_send', async (wsId: string, kind: string, payload: string) => {
        const entry = activeWsMap.get(String(wsId))
        if (!entry || entry.closed) {
            return
        }
        if (kind === 'binary') {
            entry.socket.send(Buffer.from(String(payload), 'base64'))
        } else {
            entry.socket.send(String(payload))
        }
    })

    py.globals.set('gateway_ws_recv', async (wsId: string) => {
        const entry = activeWsMap.get(String(wsId))
        if (!entry) {
            return JSON.stringify({type: 'close', closeCode: 1000})
        }
        if (entry.queue.length > 0) {
            return JSON.stringify(entry.queue.shift())
        }
        const event = await new Promise<any>((resolve) => {
            entry.waiters.push(resolve)
        })
        return JSON.stringify(event)
    })

    py.globals.set('gateway_ws_close', async (wsId: string, code: number) => {
        const entry = activeWsMap.get(String(wsId))
        if (!entry) {
            return
        }
        entry.closed = true
        activeWsMap.delete(wsId)
        try {
            entry.socket.close(code || 1000)
        } catch {
            // ignore
        }
    })
}

// ---------------------------------------------------------------------------
// Низкоуровневый aiohttp-транспорт для Pyodide (НЕ подменяет aiogram / discord)
// ---------------------------------------------------------------------------
export const AIOHTTP_WASM_TRANSPORT_PY = String.raw`# aiohttp WASM transport bridge
import asyncio
import base64
import inspect
import json
import sys
from enum import IntEnum
from urllib.parse import parse_qsl, urlencode, urljoin, urlsplit, urlunsplit

__version__ = "3.10.11"
USER_AGENT = "User-Agent"
SERVER_SOFTWARE = f"Python/3.12 aiohttp/{__version__}"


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


class ClientError(Exception):
    pass


class ClientOSError(ClientError, OSError):
    pass


class ClientConnectorError(ClientOSError):
    def __init__(self, connection_key=None, os_error=None):
        self.connection_key = connection_key
        self.os_error = os_error
        super().__init__(str(os_error or connection_key or "Connection error"))


class ClientPayloadError(ClientError):
    pass


class ServerDisconnectedError(ClientError):
    pass


class ServerTimeoutError(ClientError, asyncio.TimeoutError):
    pass


class InvalidURL(ClientError, ValueError):
    pass


class TooManyRedirects(ClientError):
    pass


class RequestInfo:
    __slots__ = ("url", "method", "headers", "real_url")
    _fields = ("url", "method", "headers", "real_url")

    def __init__(self, url="", method="GET", headers=None, real_url=None):
        self.url = url
        self.method = method
        self.headers = headers if headers is not None else {}
        self.real_url = real_url if real_url is not None else url

    def _replace(self, **kwargs):
        return RequestInfo(
            url=kwargs.get("url", self.url),
            method=kwargs.get("method", self.method),
            headers=kwargs.get("headers", self.headers),
            real_url=kwargs.get("real_url", self.real_url),
        )

    def __repr__(self):
        return f"RequestInfo(url={self.url!r}, method={self.method!r})"


class Fingerprint:
    def __init__(self, fingerprint):
        self._fingerprint = fingerprint


StrOrURL = str


class ClientResponseError(ClientError):
    def __init__(self, request_info=None, history=(), *, code=None, status=None, message="", headers=None):
        self.request_info = request_info
        self.history = history
        self.status = status if status is not None else (code or 0)
        self.code = self.status
        self.message = message
        self.headers = headers
        super().__init__(f"{self.status}, message={message!r}")


class ContentTypeError(ClientResponseError):
    pass


class WSServerHandshakeError(ClientResponseError):
    pass


class BasicAuth:
    def __init__(self, login, password="", encoding="latin1"):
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
    def closed(self):
        return self._closed

    async def close(self):
        self._closed = True


class TCPConnector(BaseConnector):
    pass


class AbstractCookieJar:
    pass


class CookieJar(AbstractCookieJar):
    def __init__(self, *args, **kwargs):
        pass


class DummyCookieJar(AbstractCookieJar):
    def __init__(self, *args, **kwargs):
        pass


class AbstractResolver:
    pass


class Payload:
    def __init__(self, value, content_type=None, filename=None, encoding="utf-8", **kwargs):
        self._value = value
        self.content_type = content_type
        self.filename = filename
        self.encoding = encoding


class BytesIOPayload(Payload):
    pass


class StringPayload(Payload):
    pass


class AsyncIterablePayload(Payload):
    pass


class FormData:
    def __init__(self, fields=(), quote_fields=True, charset=None, default_to_multipart=False):
        self._fields = []
        self._quote_fields = quote_fields
        self._charset = charset or "utf-8"
        self._is_multipart = default_to_multipart
        if fields:
            self.add_fields(fields)

    @property
    def is_multipart(self):
        return self._is_multipart

    def add_field(self, name, value, *, content_type=None, filename=None, content_transfer_encoding=None):
        is_binary = (
            filename is not None
            or isinstance(value, (bytes, bytearray))
            or hasattr(value, "__aiter__")
            or hasattr(value, "read")
        )
        if is_binary:
            self._is_multipart = True

        self._fields.append({
            "name": str(name),
            "value": value,
            "filename": filename,
            "content_type": content_type,
        })

    def add_fields(self, *fields):
        for field in fields:
            if isinstance(field, dict):
                for key, val in field.items():
                    self.add_field(key, val)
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
            for key, val in dict(data).items():
                self[key] = val

    def __setitem__(self, key, val):
        super().__setitem__(key, val)
        self._lower[str(key).lower()] = val

    def __getitem__(self, key):
        lower_key = str(key).lower()
        if lower_key in self._lower:
            return self._lower[lower_key]
        raise KeyError(key)

    def get(self, key, default=None):
        return self._lower.get(str(key).lower(), default)

    def getall(self, key, default=None):
        lower_key = str(key).lower()
        if lower_key in self._lower:
            return [self._lower[lower_key]]
        if default is not None:
            return default
        raise KeyError(key)

    def __contains__(self, key):
        return str(key).lower() in self._lower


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
        for offset in range(0, len(self._data), step):
            yield self._data[offset:offset + step]

    async def iter_any(self):
        if self._data:
            yield self._data

    async def iter_chunks(self):
        if self._data:
            yield (self._data, True)

    async def readline(self):
        idx = self._data.find(b"\n", self._pos)
        if idx == -1:
            return await self.read(-1)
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
        self.raw_headers = tuple(
            (key.encode("latin1"), str(val).encode("latin1"))
            for key, val in self.headers.items()
        )
        self._body = body_bytes
        self.content = _StreamReader(body_bytes)
        content_type_header = self.headers.get("content-type", "") or ""
        self.content_type = content_type_header.split(";")[0].strip().lower()
        self.history = ()
        self.request_info = None
        self._closed = False

    @property
    def ok(self):
        return self.status < 400

    async def read(self):
        return self._body

    async def text(self, encoding=None, errors="strict"):
        return self._body.decode(encoding or "utf-8", errors=errors)

    async def json(self, *, encoding=None, loads=json.loads, content_type="application/json"):
        raw_text = await self.text(encoding=encoding)
        return loads(raw_text)

    def raise_for_status(self):
        if self.status >= 400:
            raise ClientResponseError(
                self.request_info,
                self.history,
                status=self.status,
                message=self.reason,
                headers=self.headers,
            )

    def release(self):
        self._closed = True

    def close(self):
        self._closed = True

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        self.release()


class ClientWebSocketResponse:
    def __init__(self, ws_id):
        self._ws_id = ws_id
        self._closed = False
        self._close_code = None

    @property
    def closed(self):
        return self._closed

    @property
    def close_code(self):
        return self._close_code

    async def send_str(self, data, compress=None):
        send_fn = getattr(sys.modules["__main__"], "gateway_ws_send")
        await send_fn(self._ws_id, "text", str(data))

    async def send_bytes(self, data, compress=None):
        send_fn = getattr(sys.modules["__main__"], "gateway_ws_send")
        encoded = base64.b64encode(bytes(data)).decode("ascii")
        await send_fn(self._ws_id, "binary", encoded)

    async def send_json(self, data, compress=None, *, dumps=json.dumps):
        await self.send_str(dumps(data), compress=compress)

    async def ping(self, message=b""):
        pass

    async def receive(self, timeout=None):
        recv_fn = getattr(sys.modules["__main__"], "gateway_ws_recv")
        coro = recv_fn(self._ws_id)
        raw = await (asyncio.wait_for(coro, timeout=timeout) if timeout else coro)
        event = json.loads(str(raw) or "{}")
        event_type = event.get("type")

        if event_type == "text":
            return WSMessage(WSMsgType.TEXT, event.get("data", ""))
        if event_type == "binary":
            return WSMessage(WSMsgType.BINARY, base64.b64decode(event.get("data", "")))

        self._closed = True
        if event_type == "close":
            self._close_code = event.get("closeCode", 1000)
            return WSMessage(WSMsgType.CLOSE, self._close_code, event.get("reason", ""))
        return WSMessage(WSMsgType.ERROR, event.get("error", "WebSocket error"))

    async def receive_str(self, *, timeout=None):
        msg = await self.receive(timeout=timeout)
        return msg.data

    async def receive_bytes(self, *, timeout=None):
        msg = await self.receive(timeout=timeout)
        return msg.data

    async def receive_json(self, *, loads=json.loads, timeout=None):
        return loads(await self.receive_str(timeout=timeout))

    async def close(self, *, code=1000, message=b""):
        if self._closed:
            return True
        self._closed = True
        self._close_code = code
        close_fn = getattr(sys.modules.get("__main__"), "gateway_ws_close", None)
        if close_fn:
            await close_fn(self._ws_id, int(code))
        return True

    def __aiter__(self):
        return self

    async def __anext__(self):
        msg = await self.receive()
        if msg.type in (WSMsgType.CLOSE, WSMsgType.CLOSING, WSMsgType.CLOSED):
            raise StopAsyncIteration
        return msg

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        await self.close()


class _RequestContext:
    def __init__(self, coro):
        self._coro = coro
        self._obj = None

    def __await__(self):
        return self._coro.__await__()

    async def __aenter__(self):
        self._obj = await self._coro
        return self._obj

    async def __aexit__(self, exc_type, exc, tb):
        if self._obj is None:
            return
        close_fn = getattr(self._obj, "close", None)
        if inspect.iscoroutinefunction(close_fn):
            await close_fn()
        elif hasattr(self._obj, "release"):
            self._obj.release()


def _append_params(url: str, params):
    if not params:
        return url
    parts = urlsplit(url)
    existing = parse_qsl(parts.query, keep_blank_values=True)
    pairs = params.items() if isinstance(params, dict) else params
    extra = [(str(key), str(val)) for key, val in pairs if val is not None]
    query = urlencode(existing + extra)
    return urlunsplit((parts.scheme, parts.netloc, parts.path, query, parts.fragment))


async def _serialize_form(form: FormData):
    parts = []
    for field in form._fields:
        val = field["value"]
        filename = field["filename"]
        content_type = field["content_type"]

        if hasattr(val, "__aiter__"):
            chunks = []
            async for chunk in val:
                if isinstance(chunk, (bytes, bytearray)):
                    chunks.append(chunk)
                else:
                    chunks.append(str(chunk).encode("utf-8"))
            raw = b"".join(chunks)
            parts.append({
                "name": field["name"],
                "isFile": True,
                "filename": filename or field["name"],
                "contentType": content_type or "application/octet-stream",
                "base64": base64.b64encode(raw).decode("ascii"),
            })
        elif hasattr(val, "read"):
            raw = val.read()
            if inspect.isawaitable(raw):
                raw = await raw
            if isinstance(raw, str):
                raw = raw.encode("utf-8")
            parts.append({
                "name": field["name"],
                "isFile": True,
                "filename": filename or getattr(val, "name", None) or field["name"],
                "contentType": content_type or "application/octet-stream",
                "base64": base64.b64encode(raw).decode("ascii"),
            })
        elif isinstance(val, (bytes, bytearray)) or filename is not None:
            raw = bytes(val) if isinstance(val, (bytes, bytearray)) else str(val).encode("utf-8")
            parts.append({
                "name": field["name"],
                "isFile": True,
                "filename": filename or field["name"],
                "contentType": content_type or "application/octet-stream",
                "base64": base64.b64encode(raw).decode("ascii"),
            })
        else:
            parts.append({
                "name": field["name"],
                "isFile": False,
                "value": str(val),
                "contentType": content_type,
            })

    return parts


class ClientSession:
    def __init__(
        self,
        base_url=None,
        *,
        connector=None,
        headers=None,
        timeout=None,
        json_serialize=json.dumps,
        cookies=None,
        auth=None,
        raise_for_status=False,
        trust_env=False,
        **kwargs,
    ):
        self._base_url = str(base_url) if base_url else None
        self.connector = connector or TCPConnector()
        self._default_headers = _CaseInsensitiveDict(headers or {})
        if isinstance(timeout, ClientTimeout):
            self._timeout = timeout
        else:
            self._timeout = ClientTimeout(total=timeout if timeout is not None else 60)
        self._json_serialize = json_serialize
        self._default_auth = auth
        self._raise_for_status = raise_for_status
        self._closed = False

    @property
    def closed(self):
        return self._closed

    @property
    def headers(self):
        return self._default_headers

    async def close(self):
        self._closed = True
        if self.connector:
            await self.connector.close()

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        await self.close()

    def _timeout_ms(self, timeout):
        if timeout is None:
            value = self._timeout.total
        elif isinstance(timeout, ClientTimeout):
            value = timeout.total or timeout.sock_read or timeout.connect
        else:
            value = timeout

        try:
            seconds = float(value) if value is not None else 60.0
        except Exception:
            seconds = 60.0
        return int(max(5.0, min(seconds, 120.0)) * 1000)

    async def _do_request(
        self,
        method,
        url,
        *,
        params=None,
        data=None,
        json=None,
        headers=None,
        auth=None,
        allow_redirects=True,
        timeout=None,
        raise_for_status=None,
        **kwargs,
    ):
        base_joined = urljoin(self._base_url, str(url)) if self._base_url else str(url)
        full_url = _append_params(base_joined, params)

        merged_headers = {str(k): str(v) for k, v in self._default_headers.items()}
        if headers:
            for key, val in dict(headers).items():
                if val is not None:
                    merged_headers[str(key)] = str(val)

        effective_auth = auth or self._default_auth
        lower_keys = {k.lower() for k in merged_headers}
        if isinstance(effective_auth, BasicAuth) and "authorization" not in lower_keys:
            merged_headers["Authorization"] = effective_auth.encode()

        payload = {
            "method": str(method).upper(),
            "url": full_url,
            "headers": merged_headers,
            "allowRedirects": bool(allow_redirects),
            "timeoutMs": self._timeout_ms(timeout),
        }

        if json is not None:
            payload["bodyText"] = self._json_serialize(json)
            if "content-type" not in lower_keys:
                merged_headers["Content-Type"] = "application/json"
        elif isinstance(data, FormData):
            payload["multipartFields"] = await _serialize_form(data)
        elif isinstance(data, dict):
            payload["bodyText"] = urlencode(
                [(str(k), str(v)) for k, v in data.items() if v is not None]
            )
            if "content-type" not in lower_keys:
                merged_headers["Content-Type"] = "application/x-www-form-urlencoded"
        elif isinstance(data, (bytes, bytearray)):
            payload["bodyBase64"] = base64.b64encode(bytes(data)).decode("ascii")
        elif isinstance(data, str):
            payload["bodyText"] = data

        http_fn = getattr(sys.modules["__main__"], "gateway_http_request")
        raw_res = await http_fn(json_dumps_safe(payload))
        res_data = json_loads_safe(str(raw_res) or "{}")

        if not res_data.get("ok"):
            if res_data.get("timeout"):
                raise ServerTimeoutError(res_data.get("error") or "Timeout")
            raise ClientConnectorError(full_url, OSError(res_data.get("error") or "Network error"))

        body_bytes = base64.b64decode(res_data.get("bodyBase64") or "")
        resp = ClientResponse(
            method=str(method).upper(),
            url=res_data.get("url") or full_url,
            status=res_data.get("status", 200),
            reason=res_data.get("statusText", ""),
            headers=res_data.get("headers") or {},
            body_bytes=body_bytes,
        )

        should_raise = self._raise_for_status if raise_for_status is None else raise_for_status
        if should_raise:
            resp.raise_for_status()
        return resp

    def request(self, method, url, **kwargs):
        return _RequestContext(self._do_request(method, url, **kwargs))

    def get(self, url, **kwargs):
        return self.request("GET", url, **kwargs)

    def post(self, url, **kwargs):
        return self.request("POST", url, **kwargs)

    def put(self, url, **kwargs):
        return self.request("PUT", url, **kwargs)

    def patch(self, url, **kwargs):
        return self.request("PATCH", url, **kwargs)

    def delete(self, url, **kwargs):
        return self.request("DELETE", url, **kwargs)

    def head(self, url, **kwargs):
        return self.request("HEAD", url, **kwargs)

    def options(self, url, **kwargs):
        return self.request("OPTIONS", url, **kwargs)

    async def _do_ws(self, url, *, headers=None, protocols=(), **kwargs):
        full_url = urljoin(self._base_url, str(url)) if self._base_url else str(url)
        ws_fn = getattr(sys.modules["__main__"], "gateway_ws_connect")
        cfg = {
            "url": full_url,
            "headers": dict(headers or {}),
            "protocols": list(protocols or []),
        }
        raw = await ws_fn(json_dumps_safe(cfg))
        res = json_loads_safe(str(raw) or "{}")
        if not res.get("ok"):
            raise ClientConnectorError(full_url, OSError(res.get("error") or "WS connect failed"))
        return ClientWebSocketResponse(res["wsId"])

    def ws_connect(self, url, **kwargs):
        return _RequestContext(self._do_ws(url, **kwargs))


def request(method, url, **kwargs):
    async def _one_shot():
        async with ClientSession() as session:
            return await session._do_request(method, url, **kwargs)

    return _RequestContext(_one_shot())


json_dumps_safe = json.dumps
json_loads_safe = json.loads
`