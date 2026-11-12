// src/plugins/pythonManager.ts
import {type ChildProcessWithoutNullStreams, spawn, spawnSync} from 'node:child_process'
import fs from 'node:fs/promises'
import path from 'node:path'
import os from 'node:os'
import {ObjectId} from 'mongodb'
import {env} from '../config/env.js'
import {type GatewayModuleBundle, getEndpoints, getTenantDb} from '../database/mongo.js'
import {createInternalDbToken, executeGatewayMoloDbOp} from '../routes/molodb.js'

export interface ManagedPythonBot {
    key: string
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
let detectedPythonBin: string | null | undefined = undefined
let pyodideInstancePromise: Promise<any> | null = null
const bundleFingerprints = new Map<string, string>()

export function findPythonExecutable(): string | null {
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
// Чистый moloflow_db.py для связи с БД предприятия через шлюз
// ---------------------------------------------------------------------------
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

    def configure(self, ent_id):
        self.enterprise = str(ent_id or "")

    def __call__(self, name):
        return Database(self, name)

    def _request(self, db_name, col, body):
        import __main__
        bridge_fn = getattr(__main__, "gateway_db_op", None)
        if bridge_fn:
            import json
            raw = asyncio.run(bridge_fn(self.enterprise, db_name, col, json.dumps(body, ensure_ascii=False)))
            res = json.loads(str(raw) or "{}")
            if not res.get("success", True):
                raise MoloDBError(res.get("message") or "MoloDB Error")
            return res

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

// ---------------------------------------------------------------------------
// ПОЛНОЦЕННЫЙ AIOGRAM 3.X НА ЧИСТОМ PYTHON (С поддержкой F, Inline-кнопок и CallbackQuery)
// ---------------------------------------------------------------------------
export const AIOGRAM_CLEAN_SOURCE = `# aiogram package
import asyncio, inspect, json, logging, ssl, urllib.error, urllib.request

logger = logging.getLogger("aiogram")

class _MagicFilter:
    def __init__(self, path=None):
        self._path = path or []

    def __getattr__(self, item):
        return _MagicFilter(self._path + [item])

    def __getitem__(self, item):
        return _MagicFilter(self._path + [item])

    def _resolve(self, obj):
        curr = obj
        for p in self._path:
            if curr is None: return None
            if isinstance(curr, dict): curr = curr.get(p)
            else: curr = getattr(curr, p, None)
        return curr

    def startswith(self, prefix):
        def _check(obj):
            val = self._resolve(obj)
            return str(val or "").startswith(prefix)
        return _check

    def endswith(self, suffix):
        def _check(obj):
            val = self._resolve(obj)
            return str(val or "").endswith(suffix)
        return _check

    def contains(self, sub):
        def _check(obj):
            val = self._resolve(obj)
            return sub in (val or "")
        return _check

    def __eq__(self, other):
        def _check(obj): return self._resolve(obj) == other
        return _check

    def __ne__(self, other):
        def _check(obj): return self._resolve(obj) != other
        return _check

    def __call__(self, obj):
        val = self._resolve(obj)
        return bool(val)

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
        self._extra = kwargs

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

    def _sync_http_call(self, url, clean_payload):
        req = urllib.request.Request(
            url,
            data=json.dumps(clean_payload, ensure_ascii=False).encode("utf-8"),
            headers={
                "Content-Type": "application/json",
                "Accept": "application/json",
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) MoloFlowGatewayBot/1.0"
            },
            method="POST"
        )
        ctx = ssl.create_default_context()
        with urllib.request.urlopen(req, timeout=25, context=ctx) as res:
            return res.read().decode("utf-8")

    async def _call(self, method, payload=None):
        url = self._build_url(method)
        clean_payload = {}
        for k, v in (payload or {}).items():
            if v is not None:
                if hasattr(v, "to_dict"): clean_payload[k] = v.to_dict()
                else: clean_payload[k] = v

        raw_res = await asyncio.to_thread(self._sync_http_call, url, clean_payload)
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

    async def get_updates(self, offset=None, timeout=8, allowed_updates=None):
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

    async def _dispatch_event(self, handlers, event_obj):
        for filters, handler in handlers:
            matched = True
            for flt in filters:
                if hasattr(flt, "check"):
                    if not flt.check(event_obj):
                        matched = False
                        break
                elif callable(flt):
                    r = flt(event_obj)
                    if inspect.isawaitable(r): r = await r
                    if not r:
                        matched = False
                        break
            if matched:
                try:
                    res = handler(event_obj)
                    if inspect.isawaitable(res): await res
                except Exception as e:
                    logger.error(f"Handler error: {e}")
                break

    async def start_polling(self, bot: Bot, drop_pending_updates=False, **kwargs):
        try: await bot.delete_webhook(drop_pending_updates=drop_pending_updates)
        except Exception as e: logger.warning(f"delete_webhook warning: {e}")

        tasks_before = set(asyncio.all_tasks())
        for cb in self.startup.callbacks:
            await self._call_hook(cb, bot)
        spawned_tasks = set(asyncio.all_tasks()) - tasks_before

        offset = None
        errors = 0
        try:
            while True:
                try:
                    updates = await bot.get_updates(offset=offset, timeout=8)
                    errors = 0
                    for upd in updates or []:
                        upd_id = upd.get("update_id")
                        if upd_id is not None: offset = upd_id + 1
                        if upd.get("message"):
                            await self._dispatch_event(self._message_handlers, Message(upd["message"], bot=bot))
                        elif upd.get("callback_query"):
                            await self._dispatch_event(self._callback_handlers, CallbackQuery(upd["callback_query"], bot=bot))
                except asyncio.CancelledError:
                    break
                except Exception as e:
                    errors += 1
                    logger.error(f"Polling error: {e}")
                    await asyncio.sleep(min(15, 2 * errors))
                await asyncio.sleep(0.3)
        finally:
            for t in spawned_tasks:
                if not t.done(): t.cancel()
            for cb in self.shutdown.callbacks:
                try: await self._call_hook(cb, bot)
                except Exception: pass
`

const GATEWAY_PYODIDE_BOOTSTRAP = `
import asyncio, importlib, inspect, json, logging, os, shutil, sys, traceback

_BOT_TASKS = {}
_BOT_LOGGERS = {}

def _emit_log(bot_key, text):
    cb = _BOT_LOGGERS.get(bot_key)
    if cb and text:
        cb(str(text))

class _BotLogHandler(logging.Handler):
    def emit(self, record):
        msg = self.format(record)
        for k in list(_BOT_LOGGERS.keys()):
            _emit_log(k, msg)

def _setup_gateway_base(molodb_code, aiogram_code):
    site_dir = "/home/pyodide/gateway_site"
    os.makedirs(os.path.join(site_dir, "aiogram", "client", "session"), exist_ok=True)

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

    if site_dir not in sys.path:
        sys.path.insert(0, site_dir)

def _stop_bot_task(bot_key):
    t = _BOT_TASKS.pop(bot_key, None)
    _BOT_LOGGERS.pop(bot_key, None)
    if t and not t.done():
        t.cancel()
        return True
    return False

async def _launch_bot_in_pyodide(bot_key, enterprise_id, entry_file, files_json, log_cb):
    _stop_bot_task(bot_key)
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

    for f in json.loads(files_json):
        p = os.path.join(bot_dir, f["path"])
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p, "w", encoding="utf-8") as fh:
            fh.write(f["code"])

    if bot_dir not in sys.path:
        sys.path.insert(0, bot_dir)
    os.chdir(bot_dir)

    for mod_name, mod_obj in list(sys.modules.items()):
        mod_file = getattr(mod_obj, "__file__", "") or ""
        if mod_name in ("config", "watcher", "main", "bot") or str(mod_file).startswith("/home/pyodide/bots/"):
            del sys.modules[mod_name]
    importlib.invalidate_caches()

    import moloflow_db
    moloflow_db.db.configure(enterprise_id)

    target_path = os.path.join(bot_dir, entry_file)
    with open(target_path, "r", encoding="utf-8") as fh:
        source = fh.read()

    async def _runner():
        while True:
            try:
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
                _emit_log(bot_key, "Бот остановлен")
                break
            except Exception as e:
                _emit_log(bot_key, f"ERROR: {e}\\n{traceback.format_exc()}")
                await asyncio.sleep(5)

    task = asyncio.create_task(_runner())
    _BOT_TASKS[bot_key] = task
    return True
`

const PY_RUNNER_WRAPPER = `
import asyncio, inspect, json, os, sys, traceback

work_dir = os.path.abspath(os.path.dirname(__file__))
if work_dir not in sys.path:
    sys.path.insert(0, work_dir)

entry_file = os.environ.get("MOLO_ENTRY_FILE", "main.py")
context_raw = os.environ.get("MOLO_CONTEXT_JSON", "{}")
is_daemon = os.environ.get("MOLO_IS_DAEMON", "0") == "1"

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

async function getGatewayPyodide() {
    if (!pyodideInstancePromise) {
        pyodideInstancePromise = (async () => {
            // @ts-ignore
            const {loadPyodide} = await import('pyodide')
            const py = await loadPyodide()

            // 1. Загружаем micropip со стороны JavaScript (как просит документация Pyodide)
            try {
                await py.loadPackage('micropip')
            } catch (e) {
                console.warn('[Pyodide] loadPackage micropip warning:', e)
            }

            // 2. Мост MoloDB к базе данных предприятия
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

            // 3. Запуск бутстрапа и регистрация пакетов
            await py.runPythonAsync(GATEWAY_PYODIDE_BOOTSTRAP)
            py.globals.get('_setup_gateway_base')(MOLOFLOW_DB_PY_SOURCE, AIOGRAM_CLEAN_SOURCE)
            return py
        })().catch((err) => {
            pyodideInstancePromise = null
            throw err
        })
    }
    return pyodideInstancePromise
}

function botKey(enterpriseId: string, moduleId: string) {
    return `${enterpriseId}_${moduleId}`
}

async function prepareNativeWorkspace(bundle: GatewayModuleBundle, entryOverride?: string): Promise<{
    workDir: string;
    entryFile: string
}> {
    const baseDir = path.join(os.tmpdir(), 'moloflow_gateway_py', `${bundle.enterpriseId}_${bundle.moduleId}`)
    await fs.mkdir(baseDir, {recursive: true})

    const mainFileName = normalizePyFileName(bundle.fileName || 'main', 'py')
    await fs.writeFile(path.join(baseDir, mainFileName), bundle.code || '', 'utf8')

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

    await fs.writeFile(path.join(baseDir, 'moloflow_db.py'), MOLOFLOW_DB_PY_SOURCE, 'utf8')
    await fs.writeFile(path.join(baseDir, '_molo_runner.py'), PY_RUNNER_WRAPPER, 'utf8')

    const entryFile = entryOverride ? normalizePyFileName(entryOverride, 'py') : mainFileName
    return {workDir: baseDir, entryFile}
}

export async function startGatewayPythonBot(
    bundle: GatewayModuleBundle,
    slug: string,
    entryOverride?: string
): Promise<ManagedPythonBot> {
    const key = botKey(bundle.enterpriseId, bundle.moduleId)
    await stopGatewayPythonBot(bundle.enterpriseId, bundle.moduleId)

    const pyBin = findPythonExecutable()
    const mainFileName = normalizePyFileName(bundle.fileName || 'main', 'py')
    const entryFile = entryOverride ? normalizePyFileName(entryOverride, 'py') : mainFileName

    const botState: ManagedPythonBot = {
        key,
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

    // ВАРИАНТ 1: Если на сервере установлен реальный python3
    if (pyBin) {
        const {workDir, entryFile: nativeEntry} = await prepareNativeWorkspace(bundle, entryOverride)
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
            pushLog(`Запущен Python-бот «${bundle.name}» (native python: ${pyBin}, PID: ${child.pid})`)

            child.stdout.on('data', (c) => String(c).split('\n').forEach(pushLog))
            child.stderr.on('data', (c) => String(c).split('\n').forEach(pushLog))
            child.on('exit', (code, signal) => {
                if (botState.manuallyStopped) {
                    botState.status = 'stopped'
                    return
                }
                pushLog(`Процесс завершился (код: ${code}). Перезапуск через 4с...`)
                setTimeout(() => {
                    if (!botState.manuallyStopped && activeBots.get(key) === botState) {
                        spawnNative()
                    }
                }, 4000)
            })
        }

        spawnNative()
        return botState
    }

    // ВАРИАНТ 2: Запуск через Node.js Pyodide со встроенной поддержкой F, CallbackQuery и Telegram API
    try {
        const py = await getGatewayPyodide()
        py.setStdout({batched: (s: string) => pushLog(s)})
        py.setStderr({batched: (s: string) => pushLog(s)})

        const allFiles = [
            {path: mainFileName, code: bundle.code || ''},
            ...(mainFileName !== 'main.py' ? [{path: 'main.py', code: bundle.code || ''}] : []),
            ...(bundle.files || []).map(f => ({
                path: normalizePyFileName(f.path || f.name, f.format || 'py'),
                code: f.code || ''
            }))
        ]

        const launchFn = py.globals.get('_launch_bot_in_pyodide')
        await launchFn(
            key,
            bundle.enterpriseId,
            entryFile,
            JSON.stringify(allFiles),
            (msg: string) => pushLog(msg)
        )

        botState.status = 'running'
        pushLog(`Бот «${bundle.name}» запущен на MoloFlow Gateway (engine: node-pyodide, PID: ${botState.pid})`)
        return botState
    } catch (err: any) {
        botState.status = 'error'
        botState.lastError = err?.message || String(err)
        pushLog(`ERROR запуска бота на Gateway: ${botState.lastError}`)
        return botState
    }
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

    if (pyodideInstancePromise) {
        try {
            const py = await pyodideInstancePromise
            py.globals.get('_stop_bot_task')?.(key)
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
            {path: mainFileName, code: bundle.code || ''},
            ...(bundle.files || []).map(f => ({
                path: normalizePyFileName(f.path || f.name, f.format || 'py'),
                code: f.code || ''
            }))
        ]

        await py.globals.get('_launch_bot_in_pyodide')(
            key,
            bundle.enterpriseId,
            entryFile,
            JSON.stringify(allFiles),
            (msg: string) => logs.push(msg)
        )
        return {ok: true, result: {executed: true}, logs}
    } catch (e: any) {
        return {ok: false, result: null, logs, error: e?.message || String(e)}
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
            if (bot.manuallyStopped) continue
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
        const published = await endpointsCol.find({enabled: true}).toArray()

        for (const ep of published) {
            if (!ep.enterpriseId || !ep.moduleId) continue
            const bundle = ep.moduleBundle || await loadModuleBundleFromDb(ep.enterpriseId, ep.moduleId)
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