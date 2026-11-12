// src/plugins/pythonManager.ts
import {type ChildProcessWithoutNullStreams, spawn, spawnSync} from 'node:child_process'
import fs from 'node:fs/promises'
import path from 'node:path'
import os from 'node:os'
import {ObjectId} from 'mongodb'
import {env} from '../config/env.js'
import {type GatewayModuleBundle, getEndpoints, getTenantDb} from '../database/mongo.js'
import {createInternalDbToken} from '../routes/molodb.js'

export interface ManagedPythonBot {
    key: string
    moduleId: string
    enterpriseId: string
    slug: string
    name: string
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
let detectedPythonBin: string | null = null

export function findPythonExecutable(): string | null {
    if (detectedPythonBin) return detectedPythonBin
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
    return null
}

export function isBotPythonCode(code: string, files: Array<{ code?: string }> = []): boolean {
    const combined = [code, ...files.map(f => f.code || '')].join('\n')
    return (
        combined.includes('start_polling') ||
        combined.includes('Dispatcher(') ||
        combined.includes('aiogram') ||
        combined.includes('infinity_polling') ||
        combined.includes('while True:')
    )
}

export const MOLOFLOW_DB_PY_SOURCE = `# moloflow_db.py
import asyncio
import json
import os
import urllib.error
import urllib.request
from urllib.parse import quote

class MoloDBError(Exception):
    def __init__(self, message, status=None):
        super().__init__(message)
        self.status = status

class Collection:
    def __init__(self, client, db_name, name):
        self._client = client
        self._db = db_name
        self._name = name

    def _call(self, body):
        return self._client._request(self._db, self._name, body)

    @staticmethod
    def _target(t):
        return {"id": t} if isinstance(t, str) else {"filter": t or {}}

    def find(self, filter=None, sort=None, limit=50, skip=0, search=None):
        body = {"op": "find", "filter": filter or {}, "limit": limit, "skip": skip, "withTotal": False}
        if sort: body["sort"] = sort
        if search: body["search"] = search
        return self._call(body).get("items", [])

    def page(self, filter=None, sort=None, limit=50, skip=0, search=None):
        body = {"op": "find", "filter": filter or {}, "limit": limit, "skip": skip}
        if sort: body["sort"] = sort
        if search: body["search"] = search
        r = self._call(body)
        return {"items": r.get("items", []), "total": r.get("total"), "limit": r.get("limit"), "skip": r.get("skip")}

    def find_one(self, filter=None, sort=None):
        body = {"op": "findOne", "filter": filter or {}}
        if sort: body["sort"] = sort
        return self._call(body).get("item")

    def get(self, id):
        return self._call({"op": "get", "id": id}).get("item")

    def count(self, filter=None):
        return self._call({"op": "count", "filter": filter or {}}).get("count", 0)

    def insert(self, doc):
        return self._call({"op": "insert", "doc": doc}).get("item")

    def insert_many(self, docs):
        return self._call({"op": "insertMany", "docs": docs}).get("items", [])

    def update(self, target, patch=None, inc=None, unset=None, many=False, upsert=False):
        body = {"op": "update", "patch": patch or {}, "many": many, "upsert": upsert, **self._target(target)}
        if inc: body["inc"] = inc
        if unset: body["unset"] = unset
        r = self._call(body)
        r.pop("success", None)
        return r

    def delete(self, target, many=False):
        r = self._call({"op": "delete", "many": many, **self._target(target)})
        r.pop("success", None)
        return r

    def clear(self):
        r = self._call({"op": "delete", "filter": {}, "many": True, "all": True})
        r.pop("success", None)
        return r

    async def afind(self, *a, **k): return await asyncio.to_thread(self.find, *a, **k)
    async def apage(self, *a, **k): return await asyncio.to_thread(self.page, *a, **k)
    async def afind_one(self, *a, **k): return await asyncio.to_thread(self.find_one, *a, **k)
    async def aget(self, *a, **k): return await asyncio.to_thread(self.get, *a, **k)
    async def acount(self, *a, **k): return await asyncio.to_thread(self.count, *a, **k)
    async def ainsert(self, *a, **k): return await asyncio.to_thread(self.insert, *a, **k)
    async def ainsert_many(self, *a, **k): return await asyncio.to_thread(self.insert_many, *a, **k)
    async def aupdate(self, *a, **k): return await asyncio.to_thread(self.update, *a, **k)
    async def adelete(self, *a, **k): return await asyncio.to_thread(self.delete, *a, **k)
    async def aclear(self, *a, **k): return await asyncio.to_thread(self.clear, *a, **k)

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

    def __call__(self, name):
        return Database(self, name)

    def _request(self, db_name, col, body):
        req = urllib.request.Request(
            f"{self.url}/api/enterprises/{quote(str(self.enterprise), safe='')}/moloDb/{quote(str(db_name), safe='')}/{quote(str(col), safe='')}",
            data=json.dumps(body, ensure_ascii=False).encode("utf-8"),
            headers={"Content-Type": "application/json", "x-molo-db-token": self.token},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=20) as res:
                return json.loads(res.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            try:
                data = json.loads(e.read().decode("utf-8"))
                msg = data.get("message") or data.get("statusMessage") or str(e)
            except Exception:
                msg = str(e)
            raise MoloDBError(msg, e.code) from None
        except Exception as e:
            raise MoloDBError(f"Ошибка связи с MoloDB: {e}") from None

db = MoloDB()
`

// Встроенная чистая реализация aiogram 3.x на стандартной библиотеке Python (работает без pip install aiogram)
export const AIOGRAM_FALLBACK_SOURCE = `# aiogram/__init__.py
import asyncio
import inspect
import json
import logging
import ssl
import urllib.error
import urllib.request

logger = logging.getLogger("aiogram")

class _AttrDict:
    def __init__(self, data=None):
        data = data or {}
        for k, v in data.items():
            if isinstance(v, dict): setattr(self, k, _AttrDict(v))
            elif isinstance(v, list): setattr(self, k, [_AttrDict(x) if isinstance(x, dict) else x for x in v])
            else: setattr(self, k, v)
        self._raw = data
    def __getattr__(self, item): return None

class User(_AttrDict):
    @property
    def full_name(self):
        first = getattr(self, "first_name", "") or ""
        last = getattr(self, "last_name", "") or ""
        return f"{first} {last}".strip() or getattr(self, "username", "") or "Пользователь"

class Chat(_AttrDict):
    pass

class Message:
    def __init__(self, raw, bot=None):
        raw = raw or {}
        self._raw = raw
        self.bot = bot
        self.message_id = raw.get("message_id", 0)
        self.date = raw.get("date", 0)
        self.text = raw.get("text")
        self.caption = raw.get("caption")
        self.from_user = User(raw["from"]) if raw.get("from") else None
        self.chat = Chat(raw.get("chat") or {})
        self.reply_to_message = Message(raw["reply_to_message"], bot=bot) if raw.get("reply_to_message") else None
        self.message_thread_id = raw.get("message_thread_id")

    async def answer(self, text, parse_mode=None, **kwargs):
        if not self.bot: return None
        return await self.bot.send_message(chat_id=self.chat.id, text=text, parse_mode=parse_mode, **kwargs)

    async def reply(self, text, parse_mode=None, **kwargs):
        if not self.bot: return None
        return await self.bot.send_message(
            chat_id=self.chat.id, text=text, parse_mode=parse_mode, reply_to_message_id=self.message_id, **kwargs
        )

class TelegramAPIServer:
    def __init__(self, base="https://api.telegram.org/bot{token}/{method}", file="https://api.telegram.org/file/bot{token}/{path}"):
        self.base = base
        self.file = file

class AiohttpSession:
    def __init__(self, api=None):
        self.api = api or TelegramAPIServer()
    async def close(self):
        pass

class Bot:
    def __init__(self, token, session=None, parse_mode=None):
        self.token = str(token or "").strip()
        self.session = session or AiohttpSession()
        self.parse_mode = parse_mode
        self._ssl_ctx = ssl.create_default_context()

    def _build_url(self, method):
        base_tpl = getattr(self.session.api, "base", "https://api.telegram.org/bot{token}/{method}")
        return base_tpl.format(token=self.token, method=method)

    def _sync_call(self, method, payload=None, http_timeout=25):
        url = self._build_url(method)
        body_bytes = json.dumps(payload or {}, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=body_bytes,
            headers={
                "Content-Type": "application/json",
                "Accept": "application/json",
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) MoloFlowBot/1.0"
            },
            method="POST"
        )
        try:
            with urllib.request.urlopen(req, timeout=http_timeout, context=self._ssl_ctx) as res:
                raw_text = res.read().decode("utf-8")
        except urllib.error.HTTPError as e:
            err_body = e.read().decode("utf-8", errors="ignore")
            raise RuntimeError(f"Telegram HTTP {e.code}: {err_body[:200]}") from None

        data = json.loads(raw_text or "{}")
        if not data.get("ok"):
            raise RuntimeError(data.get("description") or f"Telegram API error in {method}")
        return data.get("result")

    async def _call(self, method, payload=None, http_timeout=25):
        return await asyncio.to_thread(self._sync_call, method, payload, http_timeout)

    async def get_me(self):
        return User(await self._call("getMe"))

    async def send_message(self, chat_id, text, parse_mode=None, **kwargs):
        payload = {"chat_id": chat_id, "text": text}
        if parse_mode or self.parse_mode:
            payload["parse_mode"] = parse_mode or self.parse_mode
        for k, v in kwargs.items():
            if v is not None: payload[k] = v
        return Message(await self._call("sendMessage", payload), bot=self)

    async def delete_webhook(self, drop_pending_updates=False):
        return await self._call("deleteWebhook", {"drop_pending_updates": bool(drop_pending_updates)})

    async def get_updates(self, offset=None, timeout=10, allowed_updates=None):
        payload = {"timeout": timeout}
        if offset is not None: payload["offset"] = offset
        if allowed_updates is not None: payload["allowed_updates"] = allowed_updates
        return await self._call("getUpdates", payload, http_timeout=timeout + 10)

class Command:
    def __init__(self, *commands):
        self.commands = [str(c).lstrip("/").lower() for c in commands]
    def check(self, message: Message) -> bool:
        text = (message.text or message.caption or "").strip()
        if not text.startswith("/"): return False
        cmd = text.split()[0].lstrip("/").split("@")[0].lower()
        return cmd in self.commands

class CommandStart(Command):
    def __init__(self):
        super().__init__("start")

class _LifecycleHook:
    def __init__(self):
        self.callbacks = []
    def register(self, fn):
        self.callbacks.append(fn)
        return fn
    def __call__(self, fn):
        return self.register(fn)

class Dispatcher:
    def __init__(self):
        self.startup = _LifecycleHook()
        self.shutdown = _LifecycleHook()
        self._message_handlers = []

    def message(self, *filters):
        def decorator(fn):
            self._message_handlers.append((filters, fn))
            return fn
        return decorator

    async def _call_hook(self, cb, bot):
        sig = inspect.signature(cb)
        res = cb(bot) if len(sig.parameters) > 0 else cb()
        if inspect.isawaitable(res):
            await res

    async def _dispatch_message(self, msg: Message):
        for filters, handler in self._message_handlers:
            matched = True
            for flt in filters:
                if hasattr(flt, "check"):
                    if not flt.check(msg):
                        matched = False
                        break
                elif callable(flt):
                    r = flt(msg)
                    if inspect.isawaitable(r): r = await r
                    if not r:
                        matched = False
                        break
            if matched:
                try:
                    res = handler(msg)
                    if inspect.isawaitable(res): await res
                except Exception as e:
                    logger.error(f"Ошибка в обработчике сообщения: {e}")
                break

    async def start_polling(self, bot: Bot, drop_pending_updates=False, **kwargs):
        try:
            await bot.delete_webhook(drop_pending_updates=drop_pending_updates)
        except Exception as e:
            logger.warning(f"delete_webhook warning: {e}")

        for cb in self.startup.callbacks:
            await self._call_hook(cb, bot)

        offset = None
        errors = 0
        try:
            while True:
                try:
                    updates = await bot.get_updates(offset=offset, timeout=10)
                    errors = 0
                    for upd in updates or []:
                        upd_id = upd.get("update_id")
                        if upd_id is not None:
                            offset = upd_id + 1
                        if upd.get("message"):
                            await self._dispatch_message(Message(upd["message"], bot=bot))
                except asyncio.CancelledError:
                    break
                except Exception as e:
                    errors += 1
                    delay = min(15, 2 * errors)
                    logger.error(f"Polling error: {e}. Retry in {delay}s...")
                    await asyncio.sleep(delay)
        finally:
            for cb in self.shutdown.callbacks:
                try:
                    await self._call_hook(cb, bot)
                except Exception:
                    pass
`

const PY_RUNNER_WRAPPER = `
import asyncio, inspect, json, os, sys, traceback

work_dir = os.path.abspath(os.path.dirname(__file__))
fallback_dir = os.path.join(work_dir, "_fallback_site")
if work_dir not in sys.path:
    sys.path.insert(0, work_dir)
if fallback_dir not in sys.path:
    sys.path.append(fallback_dir)

entry_file = os.environ.get("MOLO_ENTRY_FILE", "main.py")
context_raw = os.environ.get("MOLO_CONTEXT_JSON", "{}")
is_ daemon = os.environ.get("MOLO_IS_DAEMON", "0") == "1"

async def _run():
    ctx = json.loads(context_raw or "{}")
    target = os.path.join(work_dir, entry_file)
    with open(target, "r", encoding="utf-8") as f:
        source = f.read()

    import moloflow_db
    ns = {"__name__": "__molo_runner__", "__file__": target, "context": ctx, "db": moloflow_db.db}
    code = compile(source, target, "exec")
    exec(code, ns)

    for fn_name in ("main", "handler", "run"):
        fn = ns.get(fn_name)
        if inspect.isfunction(fn):
            sig = inspect.signature(fn)
            res = fn(ctx) if len(sig.parameters) > 0 else fn()
            if inspect.isawaitable(res):
                res = await res
            if not is_daemon:
                print("\\n__MOLO_RESULT__:" + json.dumps({"ok": True, "result": res}, ensure_ascii=False, default=str), flush=True)
            return

    if not is_daemon:
        print("\\n__MOLO_RESULT__:" + json.dumps({"ok": True, "result": None}, ensure_ascii=False), flush=True)

if __name__ == "__main__":
    try:
        asyncio.run(_run())
    except KeyboardInterrupt:
        pass
    except Exception as e:
        tb = traceback.format_exc()
        sys.stderr.write(tb + "\\n")
        if not is_daemon:
            print("\\n__MOLO_RESULT__:" + json.dumps({"ok": False, "error": str(e), "traceback": tb}, ensure_ascii=False), flush=True)
        sys.exit(1)
`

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

async function prepareWorkspace(bundle: GatewayModuleBundle, entryOverride?: string): Promise<{
    workDir: string;
    entryFile: string
}> {
    const baseDir = path.join(os.tmpdir(), 'moloflow_gateway_py', `${bundle.enterpriseId}_${bundle.moduleId}`)
    await fs.mkdir(baseDir, {recursive: true})

    const mainFileName = normalizePyFileName(bundle.fileName || 'main', 'py')
    await fs.writeFile(path.join(baseDir, mainFileName), bundle.code || '', 'utf8')

    // Если код импортирует или запускает main.py, дублируем точку входа как main.py
    if (mainFileName !== 'main.py') {
        await fs.writeFile(path.join(baseDir, 'main.py'), bundle.code || '', 'utf8')
    }

    for (const f of bundle.files || []) {
        const rel = normalizePyFileName(f.path || f.name, f.format || 'py')
        if (rel.includes('..')) continue
        const fullPath = path.join(baseDir, rel)
        await fs.mkdir(path.dirname(fullPath), {recursive: true})
        await fs.writeFile(fullPath, f.code || '', 'utf8')
    }

    // Записываем moloflow_db.py и раннер
    await fs.writeFile(path.join(baseDir, 'moloflow_db.py'), MOLOFLOW_DB_PY_SOURCE, 'utf8')
    await fs.writeFile(path.join(baseDir, '_molo_runner.py'), PY_RUNNER_WRAPPER.replace('is_ daemon', 'is_daemon'), 'utf8')

    // Записываем встроенный пакет aiogram в _fallback_site
    const aiogramDir = path.join(baseDir, '_fallback_site', 'aiogram')
    await fs.mkdir(path.join(aiogramDir, 'client', 'session'), {recursive: true})
    await fs.writeFile(path.join(aiogramDir, '__init__.py'), AIOGRAM_FALLBACK_SOURCE, 'utf8')
    await fs.writeFile(path.join(aiogramDir, 'filters.py'), 'from aiogram import Command, CommandStart\n', 'utf8')
    await fs.writeFile(path.join(aiogramDir, 'types.py'), 'from aiogram import Message, User, Chat\n', 'utf8')
    await fs.writeFile(path.join(aiogramDir, 'client', '__init__.py'), '', 'utf8')
    await fs.writeFile(path.join(aiogramDir, 'client', 'telegram.py'), 'from aiogram import TelegramAPIServer\n', 'utf8')
    await fs.writeFile(path.join(aiogramDir, 'client', 'session', '__init__.py'), '', 'utf8')
    await fs.writeFile(path.join(aiogramDir, 'client', 'session', 'aiohttp.py'), 'from aiogram import AiohttpSession\n', 'utf8')

    const entryFile = entryOverride
        ? normalizePyFileName(entryOverride, 'py')
        : mainFileName

    return {workDir: baseDir, entryFile}
}

function botKey(enterpriseId: string, moduleId: string) {
    return `${enterpriseId}_${moduleId}`
}

export async function startGatewayPythonBot(
    bundle: GatewayModuleBundle,
    slug: string,
    entryOverride?: string
): Promise<ManagedPythonBot> {
    const key = botKey(bundle.enterpriseId, bundle.moduleId)
    await stopGatewayPythonBot(bundle.enterpriseId, bundle.moduleId)

    const pyBin = findPythonExecutable()
    const {workDir, entryFile} = await prepareWorkspace(bundle, entryOverride)
    const dbToken = createInternalDbToken(bundle.enterpriseId, bundle.moduleId)
    const gatewayApiUrl = `http://127.0.0.1:${env.PORT}`

    const botState: ManagedPythonBot = {
        key,
        moduleId: bundle.moduleId,
        enterpriseId: bundle.enterpriseId,
        slug,
        name: bundle.name,
        status: 'running',
        startedAt: Date.now(),
        lastHeartbeat: Date.now(),
        logs: [],
        manuallyStopped: false
    }

    const pushLog = (line: string) => {
        const clean = line.trimEnd()
        if (!clean) return
        botState.lastHeartbeat = Date.now()
        botState.logs.push(`[${new Date().toLocaleTimeString('ru-RU')}] ${clean}`)
        if (botState.logs.length > 300) botState.logs.shift()
    }

    if (!pyBin) {
        botState.status = 'error'
        botState.lastError = 'Python 3 не найден на сервере Gateway'
        pushLog('ERROR: Python 3 не установлен в системе сервера Gateway')
        activeBots.set(key, botState)
        return botState
    }

    const spawnBotProcess = () => {
        if (botState.manuallyStopped) return

        const child = spawn(pyBin, ['-u', path.join(workDir, '_molo_runner.py')], {
            cwd: workDir,
            env: {
                ...process.env,
                PYTHONIOENCODING: 'utf-8',
                PYTHONUNBUFFERED: '1',
                MOLO_API_URL: gatewayApiUrl,
                MOLO_DB_TOKEN: dbToken,
                MOLO_ENTERPRISE_ID: bundle.enterpriseId,
                MOLO_ENTRY_FILE: entryFile,
                MOLO_IS_DAEMON: '1'
            }
        })

        botState.process = child
        botState.pid = child.pid
        botState.status = 'running'
        pushLog(`Запущен Python-бот «${bundle.name}» (PID: ${child.pid})`)

        child.stdout.on('data', (chunk) => {
            String(chunk).split('\n').forEach(pushLog)
        })

        child.stderr.on('data', (chunk) => {
            String(chunk).split('\n').forEach(pushLog)
        })

        child.on('exit', (code, signal) => {
            if (botState.manuallyStopped) {
                botState.status = 'stopped'
                pushLog(`Бот остановлен пользователем`)
                return
            }
            botState.status = 'error'
            pushLog(`Процесс завершился (код: ${code}, сигнал: ${signal}). Перезапуск через 4 сек...`)
            setTimeout(() => {
                if (!botState.manuallyStopped && activeBots.get(key) === botState) {
                    spawnBotProcess()
                }
            }, 4000)
        })
    }

    activeBots.set(key, botState)
    spawnBotProcess()
    return botState
}

export async function stopGatewayPythonBot(enterpriseId: string, moduleId: string): Promise<boolean> {
    const key = botKey(enterpriseId, moduleId)
    const existing = activeBots.get(key)
    if (!existing) return false

    existing.manuallyStopped = true
    existing.status = 'stopped'
    if (existing.process && !existing.process.killed) {
        try {
            existing.process.kill('SIGTERM')
        } catch {
        }
    }
    activeBots.delete(key)
    return true
}

export function getGatewayBotStatus(enterpriseId: string, moduleId: string) {
    const bot = activeBots.get(botKey(enterpriseId, moduleId))
    if (!bot) return null
    return {
        running: bot.status === 'running',
        status: bot.status,
        pid: bot.pid,
        name: bot.name,
        slug: bot.slug,
        startedAt: bot.startedAt,
        lastHeartbeat: bot.lastHeartbeat,
        uptimeSeconds: Math.floor((Date.now() - bot.startedAt) / 1000),
        logs: bot.logs.slice(-50)
    }
}

export async function runPythonScriptOnce(
    bundle: GatewayModuleBundle,
    context: Record<string, any>,
    entryOverride?: string,
    timeoutMs = 25000
): Promise<{ ok: boolean; result: any; logs: string[]; error?: string }> {
    const pyBin = findPythonExecutable()
    if (!pyBin) {
        return {ok: false, result: null, logs: [], error: 'Python 3 не установлен на сервере'}
    }

    const {workDir, entryFile} = await prepareWorkspace(bundle, entryOverride)
    const dbToken = createInternalDbToken(bundle.enterpriseId, bundle.moduleId)
    const gatewayApiUrl = `http://127.0.0.1:${env.PORT}`

    return new Promise((resolve) => {
        const logs: string[] = []
        let stdoutBuf = ''

        const child = spawn(pyBin, ['-u', path.join(workDir, '_molo_runner.py')], {
            cwd: workDir,
            env: {
                ...process.env,
                PYTHONIOENCODING: 'utf-8',
                PYTHONUNBUFFERED: '1',
                MOLO_API_URL: gatewayApiUrl,
                MOLO_DB_TOKEN: dbToken,
                MOLO_ENTERPRISE_ID: bundle.enterpriseId,
                MOLO_ENTRY_FILE: entryFile,
                MOLO_CONTEXT_JSON: JSON.stringify(context || {}),
                MOLO_IS_DAEMON: '0'
            }
        })

        const timer = setTimeout(() => {
            try {
                child.kill('SIGKILL')
            } catch {
            }
            resolve({ok: false, result: null, logs, error: 'Превышено время ожидания ответа скрипта'})
        }, timeoutMs)

        child.stdout.on('data', (chunk) => {
            const text = String(chunk)
            stdoutBuf += text
            text.split('\n')
                .filter(l => !l.startsWith('__MOLO_RESULT__:'))
                .forEach(l => {
                    if (l.trim()) logs.push(l.trimEnd())
                })
        })

        child.stderr.on('data', (chunk) => {
            String(chunk).split('\n').forEach(l => {
                if (l.trim()) logs.push(l.trimEnd())
            })
        })

        child.on('close', () => {
            clearTimeout(timer)
            const markerIdx = stdoutBuf.lastIndexOf('__MOLO_RESULT__:')
            if (markerIdx !== -1) {
                const jsonPart = stdoutBuf.slice(markerIdx + '__MOLO_RESULT__:'.length).trim()
                try {
                    const parsed = JSON.parse(jsonPart)
                    resolve({
                        ok: !!parsed.ok,
                        result: parsed.result ?? null,
                        logs,
                        error: parsed.error
                    })
                    return
                } catch {
                }
            }
            resolve({ok: true, result: null, logs})
        })
    })
}

/** Автозапуск всех опубликованных Python-ботов при старте MoloFlow Gateway */
export async function initGatewayPythonBots() {
    try {
        const endpointsCol = await getEndpoints()
        const published = await endpointsCol.find({enabled: true}).toArray()

        for (const ep of published) {
            if (!ep.enterpriseId || !ep.moduleId) continue
            const bundle = ep.moduleBundle || await loadModuleBundleFromDb(ep.enterpriseId, ep.moduleId)
            if (!bundle || bundle.format !== 'py') continue

            if (ep.isBot || isBotPythonCode(bundle.code, bundle.files)) {
                await startGatewayPythonBot(bundle, ep.slug, ep.file)
            }
        }
    } catch (err) {
        console.error('[Gateway Python Init Error]:', err)
    }
}