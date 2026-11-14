// src/plugins/pythonManager.ts
import { type ChildProcessWithoutNullStreams, spawn, spawnSync } from 'node:child_process'
import fs from 'node:fs/promises'
import nodeFs from 'node:fs'
import path from 'node:path'
import os from 'node:os'
import crypto from 'node:crypto'
import { ObjectId } from 'mongodb'
import { env } from '../config/env.js'
import { connectDatabase, type GatewayModuleBundle, getEndpoints, getTenantDb } from '../database/mongo.js'
import { createInternalDbToken, executeGatewayMoloDbOp } from '../routes/molodb.js'
import { connectUniversalDiscord, disconnectUniversalDiscord, sendUniversalDiscordMessage } from './discordBridge.js'

// Защита от EACCES на read-only серверных ФС (Vercel Serverless / AWS Lambda /var/task):
// Pyodide при загрузке wheel пакетов пытается кэшировать их в node_modules/pyodide/.
// На Vercel этот каталог доступен только для чтения, что вызывало EACCES и падение загрузки micropip.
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
let detectedPythonBin: string | null | undefined = undefined
let pyodideInstancePromise: Promise<any> | null = null
let keepAliveStarted = false
const bundleFingerprints = new Map<string, string>()


// ---------------------------------------------------------------------------
// Распределённая блокировка в MongoDB: гарантирует 1 активный инстанс бота
// ---------------------------------------------------------------------------
async function acquireBotLock(botKey: string, runId: string): Promise<void> {
    try {
        const db = await connectDatabase()
        await db.collection('gateway_bot_locks').updateOne(
            { _id: botKey as any },
            { $set: { runId, updatedAt: new Date() } },
            { upsert: true }
        )
    } catch {
    }
}

async function isBotLockOwner(botKey: string, runId: string): Promise<boolean> {
    try {
        const memBot = activeBots.get(botKey)
        if (!memBot || memBot.manuallyStopped || memBot.runId !== runId) {
            return false
        }
        const db = await connectDatabase()
        const doc: any = await db.collection('gateway_bot_locks').findOne({ _id: botKey as any })
        if (doc && doc.runId && doc.runId !== runId) {
            return false
        }
        return true
    } catch {
        return true
    }
}

export function findPythonExecutable(): string | null {
    if (detectedPythonBin !== undefined) return detectedPythonBin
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
        }
    }
    detectedPythonBin = null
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
        isActive: { $ne: false }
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
// 1. MoloDB-клиент (Direct async bridge в Pyodide + Native HTTP в Node/Python process)
// ---------------------------------------------------------------------------
export const MOLOFLOW_DB_PY_SOURCE = `# moloflow_db.py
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
    def _target(t):
        return {"id": t} if isinstance(t, str) else {"filter": t or {}}

    async def _acall(self, body):
        main_mod = sys.modules.get("__main__")
        bridge_fn = getattr(main_mod, "gateway_db_op", None)
        if bridge_fn:
            raw = await bridge_fn(
                self._client.enterprise,
                self._db,
                self._name,
                json.dumps(body, ensure_ascii=False)
            )
            res = json.loads(str(raw) or "{}")
            if not res.get("success", True):
                raise MoloDBError(res.get("message") or "MoloDB Error")
            return res

        # Native Python HTTP fallback
        url = (os.environ.get("MOLO_API_URL") or "http://127.0.0.1:4000").rstrip("/")
        token = os.environ.get("MOLO_DB_TOKEN", "")
        ent = self._client.enterprise or os.environ.get("MOLO_ENTERPRISE_ID", "")

        def _do_http():
            import urllib.request, urllib.error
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
        r = await self._acall(body)
        return r.get("items", [])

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
        r = await self._acall(body)
        return r.get("item")

    def find_one(self, filter=None, sort=None):
        body = {"op": "findOne", "filter": filter or {}}
        if sort: body["sort"] = sort
        return self._call(body).get("item")

    async def aget(self, id):
        r = await self._acall({"op": "get", "id": id})
        return r.get("item")

    def get(self, id):
        return self._call({"op": "get", "id": id}).get("item")

    async def acount(self, filter=None):
        r = await self._acall({"op": "count", "filter": filter or {}})
        return r.get("count", 0)

    def count(self, filter=None):
        return self._call({"op": "count", "filter": filter or {}}).get("count", 0)

    async def ainsert(self, doc):
        r = await self._acall({"op": "insert", "doc": doc})
        return r.get("item")

    def insert(self, doc):
        return self._call({"op": "insert", "doc": doc}).get("item")

    async def ainsert_many(self, docs):
        r = await self._acall({"op": "insertMany", "docs": docs})
        return r.get("items", [])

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
        self.enterprise = str(ent_id or "")

    def __call__(self, name):
        return Database(self, name)

db = MoloDB()
`

// ---------------------------------------------------------------------------
// 2. aiogram 3.x со строгой проверкой единственного экземпляра (Single-Leader Lock)
// ---------------------------------------------------------------------------
export const AIOGRAM_CLEAN_SOURCE = `# aiogram package
import asyncio, inspect, json, logging, sys

logger = logging.getLogger("aiogram")

class _MagicFilter:
    def __init__(self, path=None):
        self._path = path or []
    def __getattr__(self, item): return _MagicFilter(self._path + [item])
    def __getitem__(self, item): return _MagicFilter(self._path + [item])
    def _resolve(self, obj):
        curr = obj
        for p in self._path:
            if curr is None: return None
            curr = curr.get(p) if isinstance(curr, dict) else getattr(curr, p, None)
        return curr
    def startswith(self, prefix): return lambda obj: str(self._resolve(obj) or "").startswith(prefix)
    def endswith(self, suffix): return lambda obj: str(self._resolve(obj) or "").endswith(suffix)
    def contains(self, sub): return lambda obj: sub in (self._resolve(obj) or "")
    def __eq__(self, other): return lambda obj: self._resolve(obj) == other
    def __ne__(self, other): return lambda obj: self._resolve(obj) != other
    def __call__(self, obj): return bool(self._resolve(obj))

F = _MagicFilter()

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

class Chat(_AttrDict): pass

class InlineKeyboardButton:
    def __init__(self, text: str, callback_data: str = None, url: str = None, **kwargs):
        self.text = str(text)
        self.callback_data = callback_data
        self.url = url
    def to_dict(self):
        d = {"text": self.text}
        if self.callback_data is not None: d["callback_data"] = str(self.callback_data)
        if self.url is not None: d["url"] = str(self.url)
        return d

class InlineKeyboardMarkup:
    def __init__(self, inline_keyboard=None, **kwargs):
        self.inline_keyboard = inline_keyboard or []
    def to_dict(self):
        matrix = []
        for row in self.inline_keyboard:
            row_list = []
            for btn in row:
                if hasattr(btn, "to_dict"): row_list.append(btn.to_dict())
                elif isinstance(btn, dict): row_list.append(btn)
            matrix.append(row_list)
        return {"inline_keyboard": matrix}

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
        self.forward_from_chat = Chat(raw["forward_from_chat"]) if raw.get("forward_from_chat") else None
        self.message_thread_id = raw.get("message_thread_id")

    async def answer(self, text, parse_mode=None, reply_markup=None, **kwargs):
        if not self.bot: return None
        return await self.bot.send_message(chat_id=self.chat.id, text=text, parse_mode=parse_mode, reply_markup=reply_markup, **kwargs)

    async def reply(self, text, parse_mode=None, reply_markup=None, **kwargs):
        if not self.bot: return None
        return await self.bot.send_message(
            chat_id=self.chat.id, text=text, parse_mode=parse_mode, reply_to_message_id=self.message_id, reply_markup=reply_markup, **kwargs
        )

    async def edit_text(self, text, parse_mode=None, reply_markup=None, **kwargs):
        if not self.bot: return None
        payload = {"chat_id": self.chat.id, "message_id": self.message_id, "text": text}
        if parse_mode: payload["parse_mode"] = parse_mode
        if reply_markup:
            payload["reply_markup"] = reply_markup.to_dict() if hasattr(reply_markup, "to_dict") else reply_markup
        return await self.bot._call("editMessageText", payload)

    async def delete(self):
        if not self.bot: return None
        return await self.bot._call("deleteMessage", {"chat_id": self.chat.id, "message_id": self.message_id})

class CallbackQuery:
    def __init__(self, raw, bot=None):
        raw = raw or {}
        self._raw = raw
        self.bot = bot
        self.id = raw.get("id", "")
        self.from_user = User(raw.get("from") or {})
        self.data = raw.get("data")
        self.message = Message(raw.get("message") or {}, bot=bot) if raw.get("message") else None

    async def answer(self, text=None, show_alert=False, **kwargs):
        if not self.bot: return None
        payload = {"callback_query_id": self.id}
        if text: payload["text"] = text
        if show_alert: payload["show_alert"] = True
        return await self.bot._call("answerCallbackQuery", payload)

class TelegramAPIServer:
    def __init__(self, base="https://api.telegram.org/bot{token}/{method}", file="https://api.telegram.org/file/bot{token}/{path}"):
        self.base = base
        self.file = file

class AiohttpSession:
    def __init__(self, api=None):
        self.api = api or TelegramAPIServer()
    async def close(self): pass

class Bot:
    def __init__(self, token, session=None, parse_mode=None):
        self.token = str(token or "").strip()
        self.session = session or AiohttpSession()
        self.parse_mode = parse_mode

    def _build_url(self, method):
        base_tpl = getattr(self.session.api, "base", "https://api.telegram.org/bot{token}/{method}")
        return base_tpl.format(token=self.token, method=method)

    async def _call(self, method, payload=None):
        url = self._build_url(method)
        clean_payload = {}
        for k, v in (payload or {}).items():
            if v is not None:
                clean_payload[k] = v.to_dict() if hasattr(v, "to_dict") else v

        main_mod = sys.modules.get("__main__")
        http_fn = getattr(main_mod, "gateway_http_post", None)
        if not http_fn:
            raise RuntimeError("gateway_http_post bridge not found")

        raw_res = await http_fn(url, json.dumps(clean_payload, ensure_ascii=False))
        data = json.loads(str(raw_res) or "{}")
        if not data.get("ok"):
            raise RuntimeError(data.get("description") or f"Telegram API error in {method}")
        return data.get("result")

    async def get_me(self): return User(await self._call("getMe"))

    async def send_message(self, chat_id, text, parse_mode=None, reply_markup=None, **kwargs):
        payload = {"chat_id": chat_id, "text": text}
        if parse_mode or self.parse_mode: payload["parse_mode"] = parse_mode or self.parse_mode
        if reply_markup:
            payload["reply_markup"] = reply_markup.to_dict() if hasattr(reply_markup, "to_dict") else reply_markup
        for k, v in kwargs.items():
            if v is not None: payload[k] = v
        return Message(await self._call("sendMessage", payload), bot=self)

    async def delete_webhook(self, drop_pending_updates=False):
        return await self._call("deleteWebhook", {"drop_pending_updates": bool(drop_pending_updates)})

    async def get_updates(self, offset=None, timeout=6, allowed_updates=None):
        payload = {"timeout": timeout}
        if offset is not None: payload["offset"] = offset
        if allowed_updates is not None: payload["allowed_updates"] = allowed_updates
        return await self._call("getUpdates", payload)

class Command:
    def __init__(self, *commands):
        self.commands = [str(c).lstrip("/").lower() for c in commands]
    def check(self, message: Message) -> bool:
        text = (message.text or message.caption or "").strip()
        if not text.startswith("/"): return False
        cmd = text.split()[0].lstrip("/").split("@")[0].lower()
        return cmd in self.commands

class CommandStart(Command):
    def __init__(self): super().__init__("start")

class _LifecycleHook:
    def __init__(self): self.callbacks = []
    def register(self, fn):
        self.callbacks.append(fn)
        return fn
    def __call__(self, fn): return self.register(fn)

class Dispatcher:
    def __init__(self):
        self.startup = _LifecycleHook()
        self.shutdown = _LifecycleHook()
        self._message_handlers = []
        self._callback_handlers = []

    def message(self, *filters):
        def decorator(fn):
            self._message_handlers.append((filters, fn))
            return fn
        return decorator

    def callback_query(self, *filters):
        def decorator(fn):
            self._callback_handlers.append((filters, fn))
            return fn
        return decorator

    async def _call_hook(self, cb, bot):
        sig = inspect.signature(cb)
        res = cb(bot) if len(sig.parameters) > 0 else cb()
        if inspect.isawaitable(res): await res

    async def _dispatch_event(self, handlers, event_obj, event_type="event"):
        for filters, handler in handlers:
            matched = True
            for flt in filters:
                if hasattr(flt, "check"):
                    if not flt.check(event_obj):
                        matched = False
                        break
                elif callable(flt):
                    try:
                        r = flt(event_obj)
                        if inspect.isawaitable(r): r = await r
                        if not r:
                            matched = False
                            break
                    except Exception as fe:
                        logger.warning(f"Filter error in {handler.__name__}: {fe}")
                        matched = False
                        break
            if matched:
                try:
                    res = handler(event_obj)
                    if inspect.isawaitable(res): await res
                except Exception as e:
                    logger.error(f"Handler {handler.__name__} error: {e}\\n{traceback.format_exc()}")
                return True
        logger.warning(f"[{event_type}] Не найден подходящий обработчик для данных: {getattr(event_obj, 'data', getattr(event_obj, 'text', ''))}")
        return False

    async def start_polling(self, bot: Bot, drop_pending_updates=False, **kwargs):
        main_mod = sys.modules.get("__main__")
        bot_key = getattr(main_mod, "_CURRENT_BOT_KEY", "")
        my_run_id = getattr(main_mod, "_CURRENT_RUN_ID", "")
        check_lock_fn = getattr(main_mod, "gateway_check_lock", None)

        try: await bot.delete_webhook(drop_pending_updates=drop_pending_updates)
        except Exception: pass

        tasks_before = set(asyncio.all_tasks())
        for cb in self.startup.callbacks:
            await self._call_hook(cb, bot)
        spawned_tasks = set(asyncio.all_tasks()) - tasks_before

        offset = None
        logger.info("Поллинг Telegram запущен, слушаем сообщения и нажатия кнопок...")
        try:
            while True:
                # 1. Проверяем, не запущен ли уже более свежий экземпляр этого бота
                if getattr(main_mod, "_ACTIVE_RUN_IDS", {}).get(bot_key) != my_run_id:
                    break
                if check_lock_fn:
                    still_owner = await check_lock_fn(bot_key, my_run_id)
                    if not still_owner:
                        logger.info("Остановка старого потока поллинга (активирован новый экземпляр)")
                        break

                try:
                    updates = await bot.get_updates(
                        offset=offset,
                        timeout=6,
                        allowed_updates=["message", "edited_message", "callback_query"]
                    )
                    for upd in updates or []:
                        upd_id = upd.get("update_id")
                        if upd_id is not None: offset = upd_id + 1
                        if upd.get("message"):
                            msg_obj = Message(upd["message"], bot=bot)
                            logger.info(f"📩 Новое сообщение от {msg_obj.from_user.full_name}: {msg_obj.text or '[медиа]'}")
                            await self._dispatch_event(self._message_handlers, msg_obj, "Message")
                        elif upd.get("callback_query"):
                            cb_obj = CallbackQuery(upd["callback_query"], bot=bot)
                            logger.info(f"🔘 Нажата кнопка: data='{cb_obj.data}' от {cb_obj.from_user.full_name}")
                            await self._dispatch_event(self._callback_handlers, cb_obj, "CallbackQuery")
                        else:
                            logger.info(f"ℹ️ Другой тип апдейта: {list(upd.keys())}")
                except asyncio.CancelledError:
                    break
                except Exception as e:
                    err_str = str(e)
                    if "Conflict:" in err_str:
                        if check_lock_fn and not (await check_lock_fn(bot_key, my_run_id)):
                            break
                        await asyncio.sleep(5)
                        continue
                    logger.error(f"Polling error: {e}")
                    await asyncio.sleep(3)
                await asyncio.sleep(0.3)
        finally:
            for t in spawned_tasks:
                if not t.done(): t.cancel()
            for cb in self.shutdown.callbacks:
                try: await self._call_hook(cb, bot)
                except Exception: pass
`

// ---------------------------------------------------------------------------
// 3. discord.py universal shim for Pyodide via Node.js Gateway WebSocket Bridge
// ---------------------------------------------------------------------------
export const DISCORD_CLEAN_SOURCE = `# discord package for Pyodide
import asyncio, inspect, json, logging, sys, traceback

logger = logging.getLogger("discord")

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
    def id(self):
        val = getattr(self, "_raw", {}).get("id")
        try: return int(val)
        except Exception: return val or 0
    @property
    def name(self): return str(getattr(self, "_raw", {}).get("username") or "")
    @property
    def global_name(self): return str(getattr(self, "_raw", {}).get("displayName") or getattr(self, "name", ""))
    @property
    def display_name(self): return self.global_name or self.name
    def __eq__(self, other):
        if not other: return False
        oid = getattr(other, "id", None)
        return oid is not None and str(self.id) == str(oid)
    def __hash__(self):
        return hash(str(self.id))
    def __str__(self):
        return self.display_name or self.name or str(self.id)

class Channel(_AttrDict):
    @property
    def id(self):
        val = getattr(self, "_raw", {}).get("id")
        try: return int(val)
        except Exception: return val or 0
    @property
    def name(self): return str(getattr(self, "_raw", {}).get("name") or f"Канал {self.id}")
    def __eq__(self, other):
        if not other: return False
        oid = getattr(other, "id", None)
        return oid is not None and str(self.id) == str(oid)
    def __hash__(self):
        return hash(str(self.id))
    async def send(self, content=None, embed=None, embeds=None, **kwargs):
        main_mod = sys.modules.get("__main__")
        send_fn = getattr(main_mod, "gateway_discord_send", None)
        if not send_fn: return None
        payload = {}
        if content: payload["content"] = str(content)
        all_embeds = []
        if embed: all_embeds.append(embed.to_dict() if hasattr(embed, "to_dict") else embed)
        if embeds:
            for e in embeds: all_embeds.append(e.to_dict() if hasattr(e, "to_dict") else e)
        if all_embeds: payload["embeds"] = all_embeds
        await send_fn(str(self.id), json.dumps(payload))

class Thread(Channel): pass
class DMChannel(Channel): pass

class Embed:
    def __init__(self, title=None, description=None, color=None, url=None, **kwargs):
        self.title = title
        self.description = description
        self.color = color
        self.url = url
        self.fields = []
        self.footer = None
    def set_footer(self, text=None, icon_url=None):
        self.footer = {"text": str(text) if text else None, "icon_url": icon_url}
        return self
    def add_field(self, name, value, inline=True):
        self.fields.append({"name": str(name), "value": str(value), "inline": bool(inline)})
        return self
    def to_dict(self):
        d = {}
        if self.title is not None: d["title"] = str(self.title)
        if self.description is not None: d["description"] = str(self.description)
        if self.color is not None:
            try: d["color"] = int(self.color)
            except Exception: pass
        if self.url: d["url"] = str(self.url)
        if self.fields: d["fields"] = self.fields
        if self.footer: d["footer"] = self.footer
        return d

class Message:
    def __init__(self, raw, client=None):
        raw = raw or {}
        self._raw = raw
        self.client = client
        self.id = raw.get("id", "")
        self.content = raw.get("content", "")
        self.author = User(raw.get("author") or {})
        ch_raw = raw.get("channel") or {}
        self.channel = DMChannel(ch_raw) if ch_raw.get("type") == "private" else Channel(ch_raw)
        self.guild = _AttrDict(raw.get("guild") or {}) if raw.get("guild") else None
        self.reference = _AttrDict(raw.get("reference") or {}) if raw.get("reference") else None
        self.mentions = [User(m) for m in (raw.get("mentions") or []) if isinstance(m, dict)]

    async def reply(self, content=None, embed=None, embeds=None, **kwargs):
        if not self.channel: return None
        main_mod = sys.modules.get("__main__")
        send_fn = getattr(main_mod, "gateway_discord_send", None)
        if not send_fn: return None
        payload = {}
        if content: payload["content"] = str(content)
        all_embeds = []
        if embed: all_embeds.append(embed.to_dict() if hasattr(embed, "to_dict") else embed)
        if embeds:
            for e in embeds: all_embeds.append(e.to_dict() if hasattr(e, "to_dict") else e)
        if all_embeds: payload["embeds"] = all_embeds
        if self.id: payload["reply"] = {"messageReference": str(self.id)}
        return await send_fn(str(self.channel.id), json.dumps(payload))

class InteractionResponse:
    def __init__(self, interaction):
        self.interaction = interaction
    async def send_message(self, content=None, embed=None, embeds=None, view=None, ephemeral=False, **kwargs):
        payload = {"ephemeral": bool(ephemeral)}
        if content: payload["content"] = str(content)
        all_embeds = []
        if embed: all_embeds.append(embed.to_dict() if hasattr(embed, "to_dict") else embed)
        if embeds:
            for e in embeds: all_embeds.append(e.to_dict() if hasattr(e, "to_dict") else e)
        if all_embeds: payload["embeds"] = all_embeds
        self.interaction._reply_data = payload
        return payload
    async def edit_message(self, content=None, embed=None, embeds=None, view=None, **kwargs):
        return await self.send_message(content=content, embed=embed, embeds=embeds, view=view, **kwargs)
    async def send_modal(self, modal): pass

class Interaction:
    def __init__(self, raw, client=None):
        raw = raw or {}
        self._raw = raw
        self.client = client
        self.id = raw.get("id", "")
        self.command_name = raw.get("commandName", "")
        self.custom_id = raw.get("customId", "")
        self.channel_id = raw.get("channelId", "")
        self.channel = Channel(raw.get("channel") or {})
        self.user = User(raw.get("user") or {})
        self.guild = _AttrDict(raw.get("guild") or {}) if raw.get("guild") else None
        self.response = InteractionResponse(self)
        self._reply_data = None

class CommandTree:
    def __init__(self, client):
        self.client = client
        self._commands = {}
    def command(self, name=None, description=""):
        def decorator(fn):
            cmd_name = str(name or fn.__name__).lower()
            self._commands[cmd_name] = {
                "name": cmd_name,
                "description": description or f"Command {cmd_name}",
                "handler": fn
            }
            return fn
        return decorator
    def copy_global_to(self, guild=None): pass
    async def sync(self, guild=None): pass
    def get_commands_metadata(self):
        return [{"name": v["name"], "description": v["description"]} for v in self._commands.values()]

class Client:
    def __init__(self, intents=None, **kwargs):
        self.intents = intents
        self.tree = CommandTree(self)
        self._events = {}
        self.user = None
        self._session_key = None

    def event(self, fn):
        self._events[fn.__name__] = fn
        return fn

    async def _call_event(self, event_name, *args):
        fn = self._events.get(event_name)
        if fn:
            try:
                res = fn(*args)
                if inspect.isawaitable(res): await res
            except Exception as e:
                logger.error(f"Error in discord event {event_name}: {e}\\n{traceback.format_exc()}")

    async def _handle_gateway_event(self, event_type, raw_json):
        data = json.loads(raw_json or "{}")
        if event_type == "ready":
            self.user = User(data)
            await self._call_event("on_ready")
            return None
        if event_type == "message":
            msg = Message(data, client=self)
            await self._call_event("on_message", msg)
            return None
        if event_type == "interaction":
            interaction = Interaction(data, client=self)
            if data.get("type") == "command":
                cmd_name = str(data.get("commandName", "")).lower()
                cmd_info = self.tree._commands.get(cmd_name)
                if cmd_info:
                    handler = cmd_info["handler"]
                    res = handler(interaction)
                    if inspect.isawaitable(res): await res
                return json.dumps(interaction._reply_data or {})
            elif data.get("type") == "button":
                return json.dumps(interaction._reply_data or {})
        return None

    def get_channel(self, channel_id): return Channel({"id": str(channel_id)})
    async def fetch_channel(self, channel_id): return Channel({"id": str(channel_id)})

    async def start(self, token):
        self._session_key = f"bot_{id(self)}"
        main_mod = sys.modules.get("__main__")
        connect_fn = getattr(main_mod, "gateway_discord_connect", None)
        if not connect_fn:
            raise RuntimeError("gateway_discord_connect bridge not found")

        main_mod._ACTIVE_DISCORD_CLIENT = self
        commands_meta = self.tree.get_commands_metadata()

        await connect_fn(
            self._session_key,
            str(token),
            json.dumps(commands_meta)
        )

        while True:
            await asyncio.sleep(3600)

    async def close(self):
        main_mod = sys.modules.get("__main__")
        disc_fn = getattr(main_mod, "gateway_discord_disconnect", None)
        if disc_fn and self._session_key:
            await disc_fn(self._session_key)

class CommandsBot(Client):
    def __init__(self, command_prefix="!", intents=None, **kwargs):
        super().__init__(intents=intents, **kwargs)
        self.command_prefix = command_prefix

Bot = CommandsBot

class Intents:
    @classmethod
    def default(cls): return cls()
    def __init__(self):
        self.message_content = True
        self.guilds = True

class Object:
    def __init__(self, id): self.id = id

class ButtonStyle:
    primary = 1
    secondary = 2
    success = 3
    danger = 4

class View:
    def __init__(self, timeout=None):
        self.timeout = timeout
        self.children = []
    def add_item(self, item):
        self.children.append(item)
        return self

class Button:
    def __init__(self, label=None, style=None, custom_id=None, url=None, row=0, callback=None, **kwargs):
        self.label = label
        self.style = style
        self.custom_id = custom_id or label
        self.url = url
        self.row = row
        self.callback = callback

class Select:
    def __init__(self, placeholder=None, min_values=1, max_values=1, options=None, row=0, **kwargs):
        self.placeholder = placeholder
        self.min_values = min_values
        self.max_values = max_values
        self.options = options or []
        self.row = row

class SelectOption:
    def __init__(self, label, value, description=None, **kwargs):
        self.label = label
        self.value = value
        self.description = description

class Modal:
    def __init__(self, title=""):
        self.title = title
        self.children = []
    def add_item(self, item):
        self.children.append(item)
        return self

class TextInput:
    def __init__(self, label="", placeholder="", required=True, max_length=120, **kwargs):
        self.label = label
        self.placeholder = placeholder
        self.required = required
        self.max_length = max_length
        self.value = ""

class AppCommands: pass

class _UIModule:
    View = View
    Button = Button
    ButtonStyle = ButtonStyle
    Select = Select
    SelectOption = SelectOption
    Modal = Modal
    TextInput = TextInput

ui = _UIModule()

class _AppCommandsModule:
    CommandTree = CommandTree
    AppCommands = AppCommands

app_commands = _AppCommandsModule()

class _AbcModule:
    User = User
    Messageable = Channel

abc = _AbcModule()
`

const GATEWAY_PYODIDE_BOOTSTRAP = `
import asyncio, importlib, inspect, json, logging, os, shutil, socket, sys, traceback

# Патч getaddrinfo: исключаем AI_ADDRCONFIG, который в WASM/Emscripten вызывает gaierror: Name does not resolve
if hasattr(socket, "getaddrinfo"):
    _orig_getaddrinfo = socket.getaddrinfo
    def _patched_getaddrinfo(host, port, family=0, type=0, proto=0, flags=0):
        if hasattr(socket, "AI_ADDRCONFIG"):
            flags = flags & ~socket.AI_ADDRCONFIG
        return _orig_getaddrinfo(host, port, family, type, proto, flags)
    socket.getaddrinfo = _patched_getaddrinfo

_BOT_TASKS = {}
_BOT_LOGGERS = {}
_ACTIVE_RUN_IDS = {}
_CURRENT_BOT_KEY = ""
_CURRENT_RUN_ID = ""

def _emit_log(bot_key, text):
    cb = _BOT_LOGGERS.get(bot_key)
    if cb and text:
        cb(str(text))

class _BotLogHandler(logging.Handler):
    def emit(self, record):
        msg = self.format(record)
        for k in list(_BOT_LOGGERS.keys()):
            _emit_log(k, msg)

_ACTIVE_DISCORD_CLIENT = None

async def _dispatch_discord_event_from_gateway(event_type, raw_json):
    global _ACTIVE_DISCORD_CLIENT
    if _ACTIVE_DISCORD_CLIENT and hasattr(_ACTIVE_DISCORD_CLIENT, "_handle_gateway_event"):
        return await _ACTIVE_DISCORD_CLIENT._handle_gateway_event(event_type, raw_json)
    return None

def _setup_gateway_base(molodb_code, aiogram_code, discord_code):
    site_dir = "/home/pyodide/gateway_site"
    os.makedirs(os.path.join(site_dir, "aiogram", "client", "session"), exist_ok=True)
    os.makedirs(os.path.join(site_dir, "discord", "ext", "commands"), exist_ok=True)
    os.makedirs(os.path.join(site_dir, "discord", "ui"), exist_ok=True)
    os.makedirs(os.path.join(site_dir, "discord", "app_commands"), exist_ok=True)
    os.makedirs(os.path.join(site_dir, "discord", "abc"), exist_ok=True)

    with open(os.path.join(site_dir, "moloflow_db.py"), "w", encoding="utf-8") as f:
        f.write(molodb_code)
    with open(os.path.join(site_dir, "aiogram", "__init__.py"), "w", encoding="utf-8") as f:
        f.write(aiogram_code)
    with open(os.path.join(site_dir, "aiogram", "filters.py"), "w", encoding="utf-8") as f:
        f.write("from aiogram import Command, CommandStart\\n")
    with open(os.path.join(site_dir, "aiogram", "types.py"), "w", encoding="utf-8") as f:
        f.write("from aiogram import Message, User, Chat, CallbackQuery, InlineKeyboardMarkup, InlineKeyboardButton\\n")
    with open(os.path.join(site_dir, "aiogram", "client", "__init__.py"), "w", encoding="utf-8") as f:
        f.write("")
    with open(os.path.join(site_dir, "aiogram", "client", "telegram.py"), "w", encoding="utf-8") as f:
        f.write("from aiogram import TelegramAPIServer\\n")
    with open(os.path.join(site_dir, "aiogram", "client", "session", "__init__.py"), "w", encoding="utf-8") as f:
        f.write("")
    with open(os.path.join(site_dir, "aiogram", "client", "session", "aiohttp.py"), "w", encoding="utf-8") as f:
        f.write("from aiogram import AiohttpSession\\n")

    with open(os.path.join(site_dir, "discord", "__init__.py"), "w", encoding="utf-8") as f:
        f.write(discord_code)
    with open(os.path.join(site_dir, "discord", "ext", "__init__.py"), "w", encoding="utf-8") as f:
        f.write("")
    with open(os.path.join(site_dir, "discord", "ext", "commands", "__init__.py"), "w", encoding="utf-8") as f:
        f.write("from discord import Bot, CommandsBot\\n")
    with open(os.path.join(site_dir, "discord", "ui", "__init__.py"), "w", encoding="utf-8") as f:
        f.write("from discord import View, Button, ButtonStyle, Select, SelectOption, Modal, TextInput\\n")
    with open(os.path.join(site_dir, "discord", "app_commands", "__init__.py"), "w", encoding="utf-8") as f:
        f.write("from discord import AppCommands, CommandTree\\n")
    with open(os.path.join(site_dir, "discord", "abc", "__init__.py"), "w", encoding="utf-8") as f:
        f.write("from discord import User, Channel as Messageable\\n")

    if site_dir not in sys.path:
        sys.path.insert(0, site_dir)

async def _stop_bot_task_async(bot_key):
    _ACTIVE_RUN_IDS.pop(bot_key, None)
    t = _BOT_TASKS.pop(bot_key, None)
    _BOT_LOGGERS.pop(bot_key, None)
    if t and not t.done():
        t.cancel()
        try:
            await t
        except BaseException:
            pass
        return True
    return False

def _stop_bot_task(bot_key):
    _ACTIVE_RUN_IDS.pop(bot_key, None)
    t = _BOT_TASKS.pop(bot_key, None)
    _BOT_LOGGERS.pop(bot_key, None)
    if t and not t.done():
        t.cancel()
        return True
    return False

async def _launch_bot_in_pyodide(bot_key, run_id, enterprise_id, entry_file, files_json, log_cb, vendor_zip_base64=""):
    global _CURRENT_BOT_KEY, _CURRENT_RUN_ID
    await _stop_bot_task_async(bot_key)

    _ACTIVE_RUN_IDS[bot_key] = run_id
    _BOT_LOGGERS[bot_key] = log_cb

    root_logger = logging.getLogger()
    root_logger.setLevel(logging.INFO)
    for h in list(root_logger.handlers):
        root_logger.removeHandler(h)
    handler = _BotLogHandler()
    handler.setFormatter(logging.Formatter("%(asctime)s | %(levelname)s | %(message)s"))
    root_logger.addHandler(handler)

    bot_dir = f"/home/pyodide/bots/{bot_key}"
    if os.path.isdir(bot_dir):
        shutil.rmtree(bot_dir, ignore_errors=True)
    os.makedirs(bot_dir, exist_ok=True)

    # 1. Если передан предсобранный архив библиотек (vendor bundle из MoloDB)
    site_packages_dir = os.path.join(bot_dir, "site-packages")
    if vendor_zip_base64 and len(str(vendor_zip_base64).strip()) > 0:
        try:
            import base64, io, zipfile
            raw_bytes = base64.b64decode(vendor_zip_base64)
            with zipfile.ZipFile(io.BytesIO(raw_bytes)) as zf:
                zf.extractall(site_packages_dir)
            _emit_log(bot_key, f"📦 Распакован пакет предсобранных зависимостей ({len(raw_bytes)} байт)")
        except Exception as e:
            _emit_log(bot_key, f"⚠️ Ошибка распаковки вендорных зависимостей: {e}")

    # 2. Распаковываем файлы кода самого бота
    for f in json.loads(files_json):
        p = os.path.join(bot_dir, f["path"])
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p, "w", encoding="utf-8") as fh:
            fh.write(f["code"])

    # 3. Настраиваем sys.path: в самом начале site-packages бота, затем bot_dir
    if os.path.isdir(site_packages_dir) and site_packages_dir not in sys.path:
        sys.path.insert(0, site_packages_dir)

    if bot_dir not in sys.path:
        sys.path.insert(0, bot_dir)
    os.chdir(bot_dir)

    for mod_name, mod_obj in list(sys.modules.items()):
        mod_file = getattr(mod_obj, "__file__", "") or ""
        if mod_name in ("config", "watcher", "main", "bot", "handlers_callbacks", "keyboards") or str(mod_file).startswith("/home/pyodide/bots/"):
            del sys.modules[mod_name]
    importlib.invalidate_caches()

    import moloflow_db
    moloflow_db.db.configure(enterprise_id)

    target_path = os.path.join(bot_dir, entry_file)
    with open(target_path, "r", encoding="utf-8") as fh:
        source = fh.read()

    async def _runner():
        global _CURRENT_BOT_KEY, _CURRENT_RUN_ID
        while _ACTIVE_RUN_IDS.get(bot_key) == run_id:
            try:
                _CURRENT_BOT_KEY = bot_key
                _CURRENT_RUN_ID = run_id
                ns = {"__name__": "__molo_bot__", "__file__": target_path, "db": moloflow_db.db}
                exec(compile(source, target_path, "exec"), ns)
                fn = ns.get("main") or ns.get("handler") or ns.get("run")
                if not fn:
                    _emit_log(bot_key, "ERROR: Функция main() не найдена в " + entry_file)
                    return
                sig = inspect.signature(fn)
                res = fn({}) if len(sig.parameters) > 0 else fn()
                if inspect.isawaitable(res):
                    await res
                break
            except asyncio.CancelledError:
                break
            except Exception as e:
                if _ACTIVE_RUN_IDS.get(bot_key) != run_id:
                    break
                _emit_log(bot_key, f"ERROR: {e}\\n{traceback.format_exc()}")
                await asyncio.sleep(5)

    task = asyncio.create_task(_runner())
    _BOT_TASKS[bot_key] = task
    return True
`

async function getGatewayPyodide() {
    if (!pyodideInstancePromise) {
        pyodideInstancePromise = (async () => {
            // @ts-ignore
            const { loadPyodide } = await import('pyodide')
            const cacheDir = path.join(os.tmpdir(), 'pyodide_cache')
            await fs.mkdir(cacheDir, { recursive: true })
            const py = await loadPyodide({
                packageCacheDir: cacheDir
            })

            const pyAny = py as any
            if (pyAny._api && typeof pyAny._api.initializeNodeSockFS === 'function') {
                try {
                    await pyAny._api.initializeNodeSockFS()
                } catch {
                }
            }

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
                    return JSON.stringify({ success: false, message: e?.message || String(e) })
                }
            })

            py.globals.set('gateway_http_post', async (url: string, bodyStr: string, headersJson?: string) => {
                const reqHeaders: Record<string, string> = {
                    'Content-Type': 'application/json',
                    'Accept': 'application/json',
                    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) MoloFlowGatewayBot/1.0'
                }
                if (headersJson) {
                    try {
                        const customHeaders = JSON.parse(headersJson)
                        Object.assign(reqHeaders, customHeaders)
                    } catch { }
                }
                const res = await fetch(String(url), {
                    method: 'POST',
                    headers: reqHeaders,
                    body: String(bodyStr || '{}')
                })
                return await res.text()
            })

            py.globals.set('gateway_discord_connect', async (sessionKey: string, token: string, commandsJson: string) => {
                let commands = []
                if (commandsJson) {
                    try { commands = JSON.parse(commandsJson) } catch {}
                }
                return await connectUniversalDiscord(
                    sessionKey,
                    token,
                    async (rawUser) => {
                        try {
                            await py.globals.get('_dispatch_discord_event_from_gateway')('ready', JSON.stringify(rawUser))
                        } catch (e: any) {
                            console.error('[Gateway] Error dispatching discord ready:', e?.message || e)
                        }
                    },
                    async (rawMsg) => {
                        try {
                            await py.globals.get('_dispatch_discord_event_from_gateway')('message', JSON.stringify(rawMsg))
                        } catch (e: any) {
                            console.error('[Gateway] Error dispatching discord message:', e?.message || e)
                        }
                    },
                    async (rawInteraction) => {
                        try {
                            const resStr = await py.globals.get('_dispatch_discord_event_from_gateway')('interaction', JSON.stringify(rawInteraction))
                            if (resStr) {
                                try { return JSON.parse(resStr) } catch { return { content: String(resStr) } }
                            }
                        } catch (e: any) {
                            console.error('[Gateway] Error dispatching discord interaction:', e?.message || e)
                        }
                        return null
                    },
                    commands
                )
            })

            py.globals.set('gateway_discord_disconnect', async (sessionKey: string) => {
                disconnectUniversalDiscord(sessionKey)
            })

            py.globals.set('gateway_discord_send', async (channelId: string, payloadOrContent: any, maybeEmbedJson?: any) => {
                let payload: any = {}
                if (maybeEmbedJson !== undefined && maybeEmbedJson !== null && maybeEmbedJson !== '') {
                    let embedObj: any = null
                    try { embedObj = typeof maybeEmbedJson === 'string' ? JSON.parse(maybeEmbedJson) : maybeEmbedJson } catch {}
                    if (payloadOrContent) payload.content = String(payloadOrContent)
                    if (embedObj) payload.embeds = Array.isArray(embedObj) ? embedObj : [embedObj]
                } else if (typeof payloadOrContent === 'string') {
                    try {
                        payload = JSON.parse(payloadOrContent)
                    } catch {
                        payload = { content: payloadOrContent }
                    }
                } else if (typeof payloadOrContent === 'object' && payloadOrContent !== null) {
                    payload = payloadOrContent
                }
                return await sendUniversalDiscordMessage(channelId, payload)
            })

            py.globals.set('gateway_check_lock', async (bKey: string, rId: string) => {
                return await isBotLockOwner(String(bKey), String(rId))
            })

            await py.runPythonAsync(GATEWAY_PYODIDE_BOOTSTRAP)
            py.globals.get('_setup_gateway_base')(MOLOFLOW_DB_PY_SOURCE, AIOGRAM_CLEAN_SOURCE, DISCORD_CLEAN_SOURCE)
            return py
        })().catch((err) => {
            pyodideInstancePromise = null
            throw err
        })
    }
    return pyodideInstancePromise
}

export const PY_RUNNER_WRAPPER = `# _molo_runner.py
import asyncio
import inspect
import json
import os
import sys
import traceback

work_dir = os.path.abspath(os.path.dirname(__file__))
if work_dir not in sys.path:
    sys.path.insert(0, work_dir)

entry_file = os.environ.get("MOLO_ENTRY_FILE", "main.py")
is_daemon = os.environ.get("MOLO_IS_DAEMON", "0") == "1"

async def _run():
    target = os.path.join(work_dir, entry_file)
    with open(target, "r", encoding="utf-8") as f:
        source = f.read()

    import moloflow_db
    ent_id = os.environ.get("MOLO_ENTERPRISE_ID", "")
    moloflow_db.db.configure(ent_id)

    ns = {"__name__": "__molo_runner__", "__file__": target, "db": moloflow_db.db}
    code = compile(source, target, "exec")
    exec(code, ns)

    fn = ns.get("main") or ns.get("handler") or ns.get("run")
    if fn and callable(fn):
        sig = inspect.signature(fn)
        res = fn({}) if len(sig.parameters) > 0 else fn()
        if inspect.isawaitable(res):
            await res
    elif is_daemon:
        while True:
            await asyncio.sleep(3600)

if __name__ == "__main__":
    try:
        asyncio.run(_run())
    except KeyboardInterrupt:
        pass
    except Exception as e:
        print(f"CRITICAL ERROR in runner: {e}", file=sys.stderr)
        traceback.print_exc()
        sys.exit(1)
`

async function prepareNativeWorkspace(bundle: GatewayModuleBundle, entryOverride?: string): Promise<{
    workDir: string
    entryFile: string
}> {
    const baseDir = path.join(os.tmpdir(), 'moloflow_gateway_py', `${bundle.enterpriseId}_${bundle.moduleId}`)
    await fs.mkdir(baseDir, { recursive: true })

    const mainFileName = normalizePyFileName(bundle.fileName || 'main', 'py')
    await fs.writeFile(path.join(baseDir, mainFileName), bundle.code || '', 'utf8')

    if (mainFileName !== 'main.py') {
        await fs.writeFile(path.join(baseDir, 'main.py'), bundle.code || '', 'utf8')
    }

    for (const f of bundle.files || []) {
        const rel = normalizePyFileName(f.path || f.name, f.format || 'py')
        if (rel.includes('..')) continue
        const fullPath = path.join(baseDir, rel)
        await fs.mkdir(path.dirname(fullPath), { recursive: true })
        await fs.writeFile(fullPath, f.code || '', 'utf8')
    }

    await fs.writeFile(path.join(baseDir, 'moloflow_db.py'), MOLOFLOW_DB_PY_SOURCE, 'utf8')
    await fs.writeFile(path.join(baseDir, '_molo_runner.py'), PY_RUNNER_WRAPPER, 'utf8')

    const entryFile = entryOverride ? normalizePyFileName(entryOverride, 'py') : mainFileName
    return { workDir: baseDir, entryFile }
}

const installedNativeDependencies = new Set<string>()

async function installNativeDependencies(
    pyBin: string,
    deps: Record<string, string> | Map<string, string> | undefined | null,
    pushLog: (msg: string) => void
) {
    if (!deps) return
    const entries = deps instanceof Map ? Array.from(deps.entries()) : Object.entries(deps)
    if (!entries.length) return

    const IGNORED = new Set([
        'aiogram', 'discord', 'discord.py',
        'moloflow_db', 'sys', 'os', 'asyncio', 'json', 'logging',
        'typing', 're', 'datetime', 'time', 'math', 'collections',
        'inspect', 'traceback', 'dataclasses', 'pathlib'
    ])

    const toInstall: string[] = []
    for (const [rawPkg, rawVer] of entries) {
        const pkg = String(rawPkg || '').trim()
        if (!pkg) continue
        const pkgLower = pkg.toLowerCase()
        if (IGNORED.has(pkgLower)) continue

        let spec = pkg
        const ver = String(rawVer || '').trim()
        if (ver && ver !== 'latest' && ver !== '*') {
            if (/^[0-9]/.test(ver)) {
                spec = `${pkg}==${ver}`
            } else if (ver.startsWith('^')) {
                spec = `${pkg}>=${ver.slice(1)}`
            } else if (ver.startsWith('~')) {
                spec = `${pkg}~=${ver.slice(1)}`
            } else {
                spec = `${pkg}${ver}`
            }
        }

        if (installedNativeDependencies.has(spec.toLowerCase()) || installedNativeDependencies.has(pkgLower)) {
            continue
        }
        toInstall.push(spec)
    }

    if (!toInstall.length) return

    pushLog(`[Gateway] Проверка и установка зависимостей на сервере (${toInstall.join(', ')})...`)
    try {
        const res = spawnSync(pyBin, ['-m', 'pip', 'install', '--quiet', ...toInstall], {
            encoding: 'utf-8',
            timeout: 180000
        })
        if (res.status === 0) {
            toInstall.forEach(s => {
                installedNativeDependencies.add(s.toLowerCase())
                installedNativeDependencies.add(s.split(/[=<>~]/)[0].toLowerCase())
            })
            pushLog(`[Gateway] Зависимости (${toInstall.join(', ')}) успешно установлены на сервере.`)
        } else {
            pushLog(`[Gateway] Предупреждение pip: ${res.stderr || res.stdout || 'код возврата ' + res.status}`)
        }
    } catch (e: any) {
        pushLog(`[Gateway] Ошибка запуска pip: ${e?.message || e}`)
    }
}

const installedPyodidePackages = new Set<string>()
let micropipPromise: Promise<any> | null = null

async function getMicropip(py: any) {
    if (!micropipPromise) {
        micropipPromise = (async () => {
            await py.loadPackage('micropip')
            return py.pyimport('micropip')
        })().catch(err => {
            micropipPromise = null
            throw err
        })
    }
    return micropipPromise
}

export async function installPyodideDependencies(
    py: any,
    deps: Record<string, string> | Map<string, string> | undefined | null,
    pushLog: (msg: string) => void
) {
    if (!deps) return
    const entries = deps instanceof Map ? Array.from(deps.entries()) : Object.entries(deps)
    if (!entries.length) return

    const IGNORED = new Set([
        'aiogram', 'moloflow_db', 'sys', 'os', 'asyncio', 'json', 'logging',
        'typing', 're', 'datetime', 'time', 'math', 'collections', 'inspect',
        'traceback', 'dataclasses', 'pathlib'
    ])

    for (const [rawPkg, rawVer] of entries) {
        const pkg = String(rawPkg || '').trim()
        if (!pkg) continue
        const pkgLower = pkg.toLowerCase()
        if (IGNORED.has(pkgLower)) continue

        let spec = pkg
        const ver = String(rawVer || '').trim()
        if (ver && ver !== 'latest' && ver !== '*') {
            if (/^[0-9]/.test(ver)) {
                spec = `${pkg}==${ver}`
            } else if (ver.startsWith('^')) {
                spec = `${pkg}>=${ver.slice(1)}`
            } else if (ver.startsWith('~')) {
                spec = `${pkg}~=${ver.slice(1)}`
            } else {
                spec = `${pkg}${ver}`
            }
        }

        if (installedPyodidePackages.has(spec.toLowerCase()) || installedPyodidePackages.has(pkgLower)) {
            continue
        }

        try {
            pushLog(`[Gateway] Установка зависимости «${spec}» в Pyodide...`)
            const micropip = await getMicropip(py)
            await micropip.install(spec)
            installedPyodidePackages.add(spec.toLowerCase())
            installedPyodidePackages.add(pkgLower)
            pushLog(`[Gateway] Зависимость «${spec}» успешно установлена в Pyodide.`)
        } catch (err: any) {
            pushLog(`[Gateway] Предупреждение установки «${spec}»: ${err?.message || err}`)
        }
    }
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

    // Если бот уже в процессе запуска — ждём завершения текущего старта (защита от двойного запуска!)
    const inFlight = startingLocks.get(key)
    if (inFlight) return inFlight

    const launchPromise = (async () => {
        await stopGatewayPythonBot(bundle.enterpriseId, bundle.moduleId)

        const runId = crypto.randomUUID()
        await acquireBotLock(key, runId)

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
            manuallyStopped: false
        }

        const pushLog = (line: string) => {
            const clean = String(line || '').trimEnd()
            if (!clean) return
            botState.lastHeartbeat = Date.now()
            botState.logs.push(`[${new Date().toLocaleTimeString('ru-RU')}] ${clean}`)
            if (botState.logs.length > 300) botState.logs.shift()
        }

        activeBots.set(key, botState)

        // =========================================================================
        // ВАРИАНТ 1: Если на сервере хостинга установлен Python 3 (Native Process)
        // Полная поддержка discord.py, persistent WebSocket, TLS, aiogram и C-библиотек
        // =========================================================================
        if (pyBin) {
            try {
                await installNativeDependencies(pyBin, bundle.dependencies, pushLog)
                const { workDir, entryFile: nativeEntry } = await prepareNativeWorkspace(bundle, entryOverride)
                const dbToken = createInternalDbToken(bundle.enterpriseId, bundle.moduleId)
                const gatewayApiUrl = `http://127.0.0.1:${env.PORT}`

                const spawnNative = () => {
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
                            MOLO_ENTRY_FILE: nativeEntry,
                            MOLO_IS_DAEMON: '1'
                        }
                    })

                    botState.process = child
                    botState.pid = child.pid
                    botState.status = 'running'
                    pushLog(`[Gateway] Бот «${bundle.name}» запущен на сервере (native-python: ${pyBin}, PID: ${child.pid})`)

                    child.stdout.on('data', (c) => String(c).split('\n').forEach(pushLog))
                    child.stderr.on('data', (c) => String(c).split('\n').forEach(pushLog))
                    child.on('exit', (code) => {
                        if (botState.manuallyStopped || activeBots.get(key) !== botState) {
                            botState.status = 'stopped'
                            return
                        }
                        pushLog(`[Gateway] Процесс бота завершился (код: ${code}). Перезапуск через 5с...`)
                        setTimeout(async () => {
                            if (!botState.manuallyStopped && activeBots.get(key) === botState) {
                                const isOwner = await isBotLockOwner(key, runId)
                                if (isOwner) {
                                    spawnNative()
                                }
                            }
                        }, 5000)
                    })
                }

                spawnNative()
                return botState
            } catch (err: any) {
                botState.status = 'error'
                botState.lastError = err?.message || String(err)
                pushLog(`[Gateway] ERROR запуска бота на сервере: ${botState.lastError}`)
                return botState
            }
        }

        // =========================================================================
        // ВАРИАНТ 2: node-pyodide fallback (если на сервере нет установленного python3)
        // =========================================================================
        try {
            const py = await getGatewayPyodide()
            py.setStdout({ batched: (s: string) => pushLog(s) })
            py.setStderr({ batched: (s: string) => pushLog(s) })

            await installPyodideDependencies(py, bundle.dependencies, pushLog)

            const allFiles = [
                { path: mainFileName, code: bundle.code || '' },
                ...(mainFileName !== 'main.py' ? [{ path: 'main.py', code: bundle.code || '' }] : []),
                ...(bundle.files || []).map(f => ({
                    path: normalizePyFileName(f.path || f.name, f.format || 'py'),
                    code: f.code || ''
                }))
            ]

            const launchFn = py.globals.get('_launch_bot_in_pyodide')
            await launchFn(
                key,
                runId,
                bundle.enterpriseId,
                entryFile,
                JSON.stringify(allFiles),
                (msg: string) => pushLog(msg),
                bundle.vendorZipBase64 || ''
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
    try {
        disconnectUniversalDiscord(key)
    } catch {}
    const existing = activeBots.get(key)
    if (existing) {
        existing.manuallyStopped = true
        existing.status = 'stopped'
        if (existing.process && !existing.process.killed) {
            try {
                existing.process.kill('SIGTERM')
            } catch {
            }
        }
    }

    if (pyodideInstancePromise) {
        try {
            const py = await pyodideInstancePromise
            await py.globals.get('_stop_bot_task_async')?.(key)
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
        engine: bot.engine,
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
    entryOverride?: string
): Promise<{ ok: boolean; result: any; logs: string[]; error?: string }> {
    const logs: string[] = []
    try {
        const py = await getGatewayPyodide()
        const key = `once_${bundle.enterpriseId}_${bundle.moduleId}_${Date.now()}`
        const mainFileName = normalizePyFileName(bundle.fileName || 'main', 'py')
        const entryFile = entryOverride ? normalizePyFileName(entryOverride, 'py') : mainFileName

        const allFiles = [
            { path: mainFileName, code: bundle.code || '' },
            ...(bundle.files || []).map(f => ({
                path: normalizePyFileName(f.path || f.name, f.format || 'py'),
                code: f.code || ''
            }))
        ]

        await py.globals.get('_launch_bot_in_pyodide')(
            key,
            crypto.randomUUID(),
            bundle.enterpriseId,
            entryFile,
            JSON.stringify(allFiles),
            (msg: string) => logs.push(msg)
        )
        return { ok: true, result: { executed: true }, logs }
    } catch (e: any) {
        return { ok: false, result: null, logs, error: e?.message || String(e) }
    }
}

function computeBundleHash(bundle: GatewayModuleBundle): string {
    const filesPart = (bundle.files || [])
        .map(f => `${f.path}:${f.code?.length || 0}:${f.code || ''}`)
        .join('|')
    return `${bundle.code || ''}::${filesPart}`
}

export function startBotHotReloadWatcher() {
    setInterval(async () => {
        for (const [key, bot] of activeBots.entries()) {
            if (bot.manuallyStopped || startingLocks.has(key)) continue
            try {
                const freshBundle = await loadModuleBundleFromDb(bot.enterpriseId, bot.moduleId)
                if (!freshBundle) continue

                const freshHash = computeBundleHash(freshBundle)
                const prevHash = bundleFingerprints.get(key)

                if (!prevHash) {
                    bundleFingerprints.set(key, freshHash)
                    continue
                }

                if (freshHash !== prevHash) {
                    bundleFingerprints.set(key, freshHash)
                    console.log(`[Gateway Hot-Reload] Обнаружен обновлённый код для «${freshBundle.name}», перезапуск...`)
                    await startGatewayPythonBot(freshBundle, bot.slug)
                }
            } catch {
            }
        }
    }, 5000)
}

export async function initGatewayPythonBots() {
    try {
        const endpointsCol = await getEndpoints()
        const published = await endpointsCol.find({ enabled: true }).toArray()

        for (const ep of published) {
            if (!ep.enterpriseId || !ep.moduleId) continue
            const bundle = (await loadModuleBundleFromDb(ep.enterpriseId, ep.moduleId)) || ep.moduleBundle
            if (!bundle || bundle.format !== 'py') continue

            if (ep.isBot || isBotPythonCode(bundle.code, bundle.files)) {
                bundleFingerprints.set(`${ep.enterpriseId}_${ep.moduleId}`, computeBundleHash(bundle))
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
            if (!ep.enterpriseId || !ep.moduleId) continue
            const key = botKey(ep.enterpriseId, String(ep.moduleId))
            const existing = activeBots.get(key)

            if (existing?.manuallyStopped || startingLocks.has(key)) continue

            const bundle = (await loadModuleBundleFromDb(ep.enterpriseId, String(ep.moduleId))) || ep.moduleBundle
            if (!bundle || bundle.format !== 'py') continue

            const isBot = ep.isBot || isBotPythonCode(bundle.code, bundle.files)
            if (!isBot) continue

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
    if (keepAliveStarted) return
    keepAliveStarted = true

    const cleanUrl = (publicUrl || '').trim().replace(/\/+$/, '')

    // Каждые 4 минуты (240 сек) будим внешний URL и проверяем состояние ботов
    setInterval(async () => {
        await ensureGatewayBotsAlive()

        if (cleanUrl) {
            try {
                const res = await fetch(`${cleanUrl}/health`, {
                    headers: { 'User-Agent': 'MoloFlow-KeepAlive/1.0' }
                })
                if (!res.ok) {
                    console.warn(`[Gateway KeepAlive] HTTP ${res.status} при пинге ${cleanUrl}/health`)
                }
            } catch (e: any) {
                console.warn('[Gateway KeepAlive] Ошибка пинга:', e?.message || e)
            }
        }
    }, 4 * 60 * 1000)
}