// src/plugins/jsBotManager.ts
import crypto from 'node:crypto'
import {Worker} from 'node:worker_threads'
import {ObjectId} from 'mongodb'
import {type GatewayModuleBundle, getEndpoints, getTenantDb} from '../database/mongo.js'
import {executeGatewayMoloDbOp} from '../routes/molodb.js'
import {extractModuleEnv} from './envParser.js'
import {ALLOWED_NODE_BUILTINS, BLOCKED_MODULES, normalizeRelPath, transformEsmToSandboxCjs} from './esmTransform.js'
import {isBotLeader} from './leader.js'
import {gwEvent, gwLog} from './logger.js'
import {ensureModuleNpmDeps} from './npmDeps.js'
import {loadModuleBundleFromDb} from './pythonManager.js'

export interface ManagedJsBot {
    key: string
    enterpriseId: string
    moduleId: string
    name: string
    slug: string
    engine: 'node-worker-thread'
    status: 'starting' | 'running' | 'stopped' | 'error'
    pid: number
    memoryMb?: number
    startedAt: number
    lastHeartbeat: number
    restartCount: number
    lastError?: string
    lastErrorAt?: number
    logs: string[]
    manuallyStopped: boolean
    entryOverride?: string
    worker?: Worker
}

interface WorkerFileEntry {
    path: string
    format: string
    code: string
    cjsCode: string
}

const activeJsBots = new Map<string, ManagedJsBot>()
const startingLocks = new Map<string, Promise<ManagedJsBot>>()
const reviveTimers = new Map<string, NodeJS.Timeout>()
const reviveAttempts = new Map<string, number>()
const bundleFingerprints = new Map<string, string>()

let hotReloadStarted = false
let aliveCheckInFlight: Promise<{ checked: number; revived: number }> | null = null
let lastAliveCheckAt = 0

function botKey(enterpriseId: string, moduleId: string) {
    return `${enterpriseId}:${moduleId}`
}

export function isJsBotCode(code: string, files: any[] = []): boolean {
    const all = [code, ...(files || []).map(f => f?.code || '')].join('\n')
    if (!all.trim()) return false
    return (
        (all.includes('grammy') && /\.start\s*\(/.test(all)) ||
        (all.includes('telegraf') && /\.launch\s*\(/.test(all)) ||
        all.includes('node-telegram-bot-api') ||
        (all.includes('discord.js') && /\.login\s*\(/.test(all)) ||
        /\bwhile\s*\(\s*true\s*\)/.test(all) ||
        /\.startPolling\s*\(/.test(all)
    )
}

function computeJsBundleHash(bundle: GatewayModuleBundle): string {
    const hash = crypto.createHash('sha256')
    hash.update(bundle.code || '')
    hash.update('\0')
    const sorted = [...(bundle.files || [])].sort((a, b) =>
        String(a.path || a.name).localeCompare(String(b.path || b.name))
    )
    for (const file of sorted) {
        hash.update(String(file.path || file.name))
        hash.update(':')
        hash.update(file.code || '')
        hash.update('\0')
    }
    const depsEntries = Object.entries(bundle.dependencies || {}).sort(([a], [b]) => a.localeCompare(b))
    hash.update(JSON.stringify(depsEntries))
    return hash.digest('hex')
}

function pushBotLog(bot: ManagedJsBot, level: 'INFO' | 'WARN' | 'ERROR', line: string) {
    const trimmed = String(line || '').trimEnd()
    if (!trimmed) return
    bot.lastHeartbeat = Date.now()
    bot.logs.push(trimmed)
    if (bot.logs.length > 250) bot.logs.splice(0, bot.logs.length - 250)
    gwLog(level, `Bot:${bot.slug}`, trimmed)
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

function scheduleJsBotRevive(
    enterpriseId: string,
    moduleId: string,
    slug: string,
    entryOverride?: string,
    reason = 'сбой'
) {
    const key = botKey(enterpriseId, moduleId)
    if (reviveTimers.has(key) || !isBotLeader()) return
    const cur = activeJsBots.get(key)
    if (cur?.manuallyStopped) return

    const attempt = (reviveAttempts.get(key) || 0) + 1
    reviveAttempts.set(key, attempt)
    const delayMs = nextBackoffMs(attempt)

    gwEvent({
        level: 'WARN',
        scope: `Bot:${slug}`,
        event: 'js_bot_revive_scheduled',
        message: `JS-бот упал (${reason}). Перезапуск через ${Math.round(delayMs / 1000)} сек. (попытка №${attempt})`,
        meta: {attempt, delayMs, reason},
        alert: attempt >= 3,
    })

    const timer = setTimeout(async () => {
        reviveTimers.delete(key)
        if (!isBotLeader()) return
        const botState = activeJsBots.get(key)
        if (botState?.manuallyStopped) return

        try {
            const fresh = await loadModuleBundleFromDb(enterpriseId, moduleId)
            if (!fresh) {
                scheduleJsBotRevive(enterpriseId, moduleId, slug, entryOverride, 'модуль временно недоступен в БД')
                return
            }

            await startGatewayJsBot(fresh, slug, entryOverride, {isRevive: true})
        } catch (err: any) {
            scheduleJsBotRevive(enterpriseId, moduleId, slug, entryOverride, err?.message || 'ошибка переподъёма')
        }
    }, delayMs)
    timer.unref()
    reviveTimers.set(key, timer)
}

function buildJsBotWorkerScript(): string {
    return `
import { parentPort, workerData } from 'node:worker_threads';
import path from 'node:path';
import vm from 'node:vm';
import { createRequire } from 'node:module';

const hostRequire = createRequire(path.join(process.cwd(), '__molo_host_anchor__.js'));

const {
    entryFile,
    entryCjs,
    subfiles,
    depsDir,
    allowedBuiltins,
    blockedModules
} = workerData;

const allowedSet = new Set(allowedBuiltins);
const blockedSet = new Set(blockedModules);
const depsRequire = depsDir ? createRequire(path.join(depsDir, '__molo_anchor__.js')) : null;
const pendingDb = new Map();
let dbSeq = 0;

function post(msg) {
    try { parentPort.postMessage(msg); } catch {}
}

function formatArgs(args) {
    return args.map((a) => {
        if (typeof a === 'string') return a;
        try { return JSON.stringify(a); } catch { return String(a); }
    }).join(' ');
}

console.log = (...a) => post({ type: 'log', level: 'INFO', message: formatArgs(a) });
console.info = (...a) => post({ type: 'log', level: 'INFO', message: formatArgs(a) });
console.warn = (...a) => post({ type: 'log', level: 'WARN', message: formatArgs(a) });
console.error = (...a) => post({ type: 'log', level: 'ERROR', message: formatArgs(a) });

function callGatewayDb(dbName, colName, body) {
    const callId = ++dbSeq;
    return new Promise((resolve, reject) => {
        pendingDb.set(callId, { resolve, reject });
        post({ type: 'db_call', callId, dbName, colName, body });
    });
}

function createDbClient() {
    const buildCollectionApi = (dbName, colName) => {
        const target = (t) => (typeof t === 'string' ? { id: t } : { filter: t ?? {} });
        const call = (op, params = {}) => callGatewayDb(dbName, colName, { op, ...params });
        return {
            find: async (filter = {}, o = {}) => (await call('find', { filter, ...o, withTotal: false })).items,
            page: async (filter = {}, o = {}) => await call('find', { filter, ...o }),
            findOne: async (filter = {}, o = {}) => (await call('findOne', { filter, ...o })).item,
            get: async (id) => (await call('get', { id })).item,
            count: async (filter = {}) => (await call('count', { filter })).count,
            insert: async (doc) => (await call('insert', { doc })).item,
            insertMany: async (docs) => (await call('insertMany', { docs })).items,
            update: async (t, patch = {}, o = {}) => await call('update', { ...target(t), patch, ...o }),
            delete: async (t, o = {}) => await call('delete', { ...target(t), ...o })
        };
    };

    return (dbName) => {
        const collection = (name) => buildCollectionApi(dbName, name);
        return new Proxy({ collection }, {
            get: (t, prop) => (prop in t ? t[prop] : typeof prop === 'string' ? collection(prop) : undefined)
        });
    };
}

const db = createDbClient();
globalThis.db = db;
globalThis.useMoloDb = () => ({ db });

parentPort.on('message', (msg) => {
    if (!msg) return;
    if (msg.type === 'db_result') {
        const pending = pendingDb.get(msg.callId);
        if (!pending) return;
        pendingDb.delete(msg.callId);
        if (msg.ok) pending.resolve(msg.result);
        else pending.reject(new Error(msg.error || 'MoloDB bridge error'));
        return;
    }
    if (msg.type === 'shutdown') {
        try { process.emit('SIGTERM', 'SIGTERM'); } catch {}
        setTimeout(() => process.exit(0), 1200);
    }
});

setInterval(() => post({ type: 'heartbeat' }), 30_000).unref();

function normalizeRel(p) {
    return String(p || '').replace(/\\\\/g, '/').replace(/^\\.?\\/+/, '').replace(/\\/+/g, '/');
}

function findSubfile(request, fromFile) {
    const baseDir = path.posix.dirname(normalizeRel(fromFile || 'index.js'));
    const joined = normalizeRel(path.posix.join(baseDir === '.' ? '' : baseDir, request));
    const candidates = [
        joined,
        joined + '.js',
        joined + '.ts',
        joined + '.mjs',
        joined + '.json',
        joined + '/index.js',
        joined + '/index.ts'
    ];
    return subfiles.find((f) => candidates.includes(normalizeRel(f.path))) || null;
}

const subfileCache = new Map();

function makeModuleRequire(currentFile) {
    return (modName) => {
        if (modName.startsWith('./') || modName.startsWith('../')) {
            const sub = findSubfile(modName, currentFile);
            if (!sub) {
                throw new Error('Локальный модуль не найден: ' + modName + ' (из ' + currentFile + ')');
            }
            if (subfileCache.has(sub.path)) {
                return subfileCache.get(sub.path).exports;
            }
            if (sub.format === 'json' || sub.path.endsWith('.json')) {
                const parsed = JSON.parse(sub.code || '{}');
                subfileCache.set(sub.path, { exports: parsed });
                return parsed;
            }
            const subMod = { exports: {} };
            subfileCache.set(sub.path, subMod);
            const wrapped = '(function(require, module, exports, __filename, __dirname, db) {\\n' + sub.cjsCode + '\\n})';
            const fn = vm.runInThisContext(wrapped, { filename: sub.path });
            fn(makeModuleRequire(sub.path), subMod, subMod.exports, sub.path, path.posix.dirname(sub.path), db);
            return subMod.exports;
        }

        const cleanName = modName.replace(/^node:/, '');
        if (blockedSet.has(cleanName)) {
            throw new Error('Модуль "' + modName + '" запрещён политикой безопасности');
        }
        if (allowedSet.has(cleanName)) {
            return hostRequire(modName);
        }
        if (cleanName === 'dotenv' || cleanName === 'dotenv/config') {
            return {
                config: () => ({ parsed: { ...process.env } }),
                parse: () => ({ ...process.env })
            };
        }
        if (depsRequire) {
            return depsRequire(modName);
        }
        throw new Error('Внешний модуль "' + modName + '" не установлен в dependencies модуля');
    };
}

process.on('uncaughtException', (err) => {
    post({ type: 'fatal', message: (err && err.stack) ? err.stack : String(err) });
    setTimeout(() => process.exit(1), 50);
});

process.on('unhandledRejection', (reason) => {
    const msg = (reason && reason.stack) ? reason.stack : String(reason);
    post({ type: 'fatal', message: 'UnhandledRejection: ' + msg });
    setTimeout(() => process.exit(1), 50);
});

(async () => {
    const rootMod = { exports: {} };
    const wrapped = '(async function(require, module, exports, __filename, __dirname, db) {\\n' + entryCjs + '\\n})';
    const fn = vm.runInThisContext(wrapped, { filename: entryFile });
    const runPromise = fn(
        makeModuleRequire(entryFile),
        rootMod,
        rootMod.exports,
        entryFile,
        path.posix.dirname(entryFile),
        db
    );
    post({ type: 'started' });
    await runPromise;
})().catch((err) => {
    post({ type: 'fatal', message: (err && err.stack) ? err.stack : String(err) });
    setTimeout(() => process.exit(1), 50);
});
`
}

export async function startGatewayJsBot(
    bundle: GatewayModuleBundle,
    slug: string,
    entryOverride?: string,
    opts?: { isRevive?: boolean }
): Promise<ManagedJsBot> {
    const key = botKey(bundle.enterpriseId, bundle.moduleId)
    if (!isBotLeader()) {
        return {
            key,
            enterpriseId: bundle.enterpriseId,
            moduleId: bundle.moduleId,
            name: bundle.name,
            slug,
            engine: 'node-worker-thread',
            status: 'stopped',
            pid: 0,
            startedAt: Date.now(),
            lastHeartbeat: Date.now(),
            restartCount: 0,
            logs: [`[Gateway] Инстанс не является лидером — JS-бот запускается только на ведущем сервере`],
            manuallyStopped: false,
            entryOverride,
            lastError: 'standby',
        }
    }

    const currentBot = activeJsBots.get(key)
    const incomingFingerprint = computeJsBundleHash(bundle)
    if (
        currentBot?.status === 'running' &&
        currentBot.entryOverride === entryOverride &&
        bundleFingerprints.get(key) === incomingFingerprint
    ) {
        return currentBot
    }

    const lock = startingLocks.get(key)
    if (lock) return lock

    const promise = (async () => {
        clearReviveTimer(key)
        await stopGatewayJsBot(bundle.enterpriseId, bundle.moduleId, {
            keepAttemptCount: opts?.isRevive,
            silent: true,
        })

        const prevBot = activeJsBots.get(key)
        const now = Date.now()
        const bot: ManagedJsBot = {
            key,
            enterpriseId: bundle.enterpriseId,
            moduleId: bundle.moduleId,
            name: bundle.name,
            slug,
            engine: 'node-worker-thread',
            status: 'starting',
            pid: 0,
            startedAt: now,
            lastHeartbeat: now,
            restartCount: prevBot ? prevBot.restartCount + 1 : 0,
            logs: prevBot ? prevBot.logs.slice(-60) : [],
            manuallyStopped: false,
            entryOverride,
        }
        activeJsBots.set(key, bot)
        bundleFingerprints.set(key, computeJsBundleHash(bundle))

        try {
            const rawFiles = Array.isArray(bundle.files) ? bundle.files : []
            const targetFileName = entryOverride || bundle.fileName || 'index.js'
            const entryObj = entryOverride
                ? rawFiles.find(f => normalizeRelPath(f.path || f.name) === normalizeRelPath(entryOverride))
                : null
            const entryRawCode = entryObj ? (entryObj.code || '') : (bundle.code || '')

            if (!entryRawCode.trim()) {
                bot.status = 'error'
                bot.lastError = 'no_entry'
                bot.lastErrorAt = Date.now()
                pushBotLog(bot, 'ERROR', 'Код точки входа бота пуст.')
                return bot
            }

            const depsDir = await ensureModuleNpmDeps(
                `${bundle.enterpriseId}_${bundle.moduleId}`,
                bundle.dependencies || {}
            )

            const entryFile = normalizeRelPath(targetFileName)
            const entryCjs = transformEsmToSandboxCjs(entryRawCode)
            const subfiles: WorkerFileEntry[] = rawFiles.map(f => ({
                path: normalizeRelPath(f.path || f.name),
                format: String(f.format || 'js'),
                code: String(f.code || ''),
                cjsCode: transformEsmToSandboxCjs(String(f.code || '')),
            }))

            const moduleEnv = extractModuleEnv(rawFiles)
            const workerEnv: Record<string, string> = {
                ...(process.env.PATH ? {PATH: process.env.PATH} : {}),
                ...(process.env.NODE_ENV ? {NODE_ENV: process.env.NODE_ENV} : {}),
                ...moduleEnv,
                MOLO_ENTERPRISE_ID: bundle.enterpriseId,
                MOLO_MODULE_ID: bundle.moduleId,
            }

            const worker = new Worker(buildJsBotWorkerScript(), {
                eval: true,
                env: workerEnv,
                workerData: {
                    entryFile,
                    entryCjs,
                    subfiles,
                    depsDir,
                    allowedBuiltins: [...ALLOWED_NODE_BUILTINS],
                    blockedModules: [...BLOCKED_MODULES],
                },
            })

            bot.worker = worker
            bot.pid = worker.threadId

            worker.on('message', async (msg: any) => {
                if (!msg || bot.worker !== worker) return
                if (msg.type === 'heartbeat') {
                    bot.lastHeartbeat = Date.now()
                    if (bot.status === 'running' && Date.now() - bot.startedAt > 60_000) {
                        reviveAttempts.set(key, 0)
                    }
                    return
                }
                if (msg.type === 'log') {
                    pushBotLog(bot, msg.level || 'INFO', msg.message || '')
                    return
                }
                if (msg.type === 'started') {
                    if (bot.status === 'starting') {
                        bot.status = 'running'
                        bot.startedAt = Date.now()
                        bot.lastHeartbeat = Date.now()
                        gwEvent({
                            level: 'INFO',
                            scope: `Bot:${slug}`,
                            event: opts?.isRevive ? 'js_bot_revived' : 'js_bot_started',
                            message: `${opts?.isRevive ? 'Перезапущен' : 'Запущен'} JS-бот «${bundle.name}» в изолированном потоке (thread #${worker.threadId})`,
                            meta: {threadId: worker.threadId},
                        })
                    }
                    return
                }
                if (msg.type === 'db_call') {
                    bot.lastHeartbeat = Date.now()
                    try {
                        const result = await executeGatewayMoloDbOp(
                            bundle.enterpriseId,
                            String(msg.dbName || ''),
                            String(msg.colName || ''),
                            msg.body || {}
                        )
                        worker.postMessage({type: 'db_result', callId: msg.callId, ok: true, result})
                    } catch (err: any) {
                        worker.postMessage({
                            type: 'db_result',
                            callId: msg.callId,
                            ok: false,
                            error: err?.message || String(err),
                        })
                    }
                    return
                }
                if (msg.type === 'fatal') {
                    bot.status = 'error'
                    bot.lastError = String(msg.message || 'fatal error')
                    bot.lastErrorAt = Date.now()
                    pushBotLog(bot, 'ERROR', bot.lastError)
                }
            })

            worker.on('error', (err: any) => {
                if (bot.worker !== worker) return
                bot.status = 'error'
                bot.lastError = err?.message || String(err)
                bot.lastErrorAt = Date.now()
                pushBotLog(bot, 'ERROR', `Ошибка потока: ${bot.lastError}`)
            })

            worker.on('exit', (code) => {
                if (bot.worker !== worker) return
                bot.worker = undefined
                if (bot.manuallyStopped) {
                    bot.status = 'stopped'
                    return
                }
                bot.status = 'error'
                const errText = bot.lastError || `поток завершился с кодом ${code}`
                bot.lastError = errText
                bot.lastErrorAt = Date.now()
                scheduleJsBotRevive(bundle.enterpriseId, bundle.moduleId, slug, entryOverride, errText)
            })
        } catch (err: any) {
            bot.status = 'error'
            bot.lastError = err?.message || String(err)
            bot.lastErrorAt = Date.now()
            pushBotLog(bot, 'ERROR', `Не удалось запустить поток бота: ${bot.lastError}`)
        }

        return bot
    })().finally(() => {
        startingLocks.delete(key)
    })

    startingLocks.set(key, promise)
    return promise
}

export async function stopGatewayJsBot(
    enterpriseId: string,
    moduleId: string,
    opts?: { keepAttemptCount?: boolean; silent?: boolean }
) {
    const key = botKey(enterpriseId, moduleId)
    clearReviveTimer(key)
    if (!opts?.keepAttemptCount) reviveAttempts.delete(key)

    const bot = activeJsBots.get(key)
    if (!bot) return false

    if (!opts?.silent) bot.manuallyStopped = true
    bot.status = 'stopped'

    const worker = bot.worker
    bot.worker = undefined
    if (worker) {
        try {
            worker.postMessage({type: 'shutdown'})
        } catch {
            // ignore
        }
        await Promise.race([
            new Promise<void>(resolve => worker.once('exit', () => resolve())),
            new Promise<void>(resolve => setTimeout(resolve, 1600)),
        ])
        try {
            await worker.terminate()
        } catch {
            // ignore
        }
    }

    if (!opts?.silent) {
        gwEvent({
            level: 'INFO',
            scope: `Bot:${bot.slug}`,
            event: 'js_bot_stopped',
            message: `JS-бот «${bot.name}» остановлен`,
        })
    }

    return true
}

export async function restartGatewayJsBot(enterpriseId: string, moduleId: string, reason = 'ручной перезапуск') {
    const key = botKey(enterpriseId, moduleId)
    const bot = activeJsBots.get(key)
    const fresh = await loadModuleBundleFromDb(enterpriseId, moduleId)
    if (!fresh) return false

    gwEvent({
        level: 'INFO',
        scope: `Bot:${bot?.slug || fresh.fileName}`,
        event: 'js_bot_restarting',
        message: `Перезапуск JS-бота «${fresh.name}» (${reason})...`,
    })
    await startGatewayJsBot(fresh, bot?.slug || `js/${fresh.fileName}`, bot?.entryOverride)
    return true
}

export async function stopAllGatewayJsBots(reason = 'остановка инстанса') {
    let count = 0
    for (const bot of [...activeJsBots.values()]) {
        if (bot.status === 'running' || bot.status === 'starting') {
            await stopGatewayJsBot(bot.enterpriseId, bot.moduleId, {silent: true})
            count++
        }
    }
    if (count > 0) {
        gwLog('INFO', 'Gateway', `Остановлено JS-ботов в потоках (${reason}): ${count}`)
    }
    return count
}

export function getGatewayJsBotStatus(enterpriseId: string, moduleId: string) {
    const bot = activeJsBots.get(botKey(enterpriseId, moduleId))
    if (!bot) return null
    return {
        running: bot.status === 'running' || bot.status === 'starting',
        status: bot.status,
        engine: bot.engine,
        pid: bot.pid,
        memoryMb: null,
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

export function getAllGatewayJsBotsDetails(includeLogs = false) {
    return [...activeJsBots.values()].map(bot => ({
        enterpriseId: bot.enterpriseId,
        moduleId: bot.moduleId,
        name: bot.name,
        slug: bot.slug,
        status: bot.status,
        engine: bot.engine,
        pid: bot.pid,
        memoryMb: null,
        restartCount: bot.restartCount,
        uptimeSeconds: Math.floor((Date.now() - bot.startedAt) / 1000),
        lastActivitySecondsAgo: Math.floor((Date.now() - bot.lastHeartbeat) / 1000),
        lastError: bot.lastError || null,
        ...(includeLogs ? {logs: bot.logs.slice(-60)} : {}),
    }))
}

export function getAllGatewayJsBotsSummary() {
    let running = 0
    let starting = 0
    let errored = 0
    for (const bot of activeJsBots.values()) {
        if (bot.status === 'running') running++
        else if (bot.status === 'starting') starting++
        else if (bot.status === 'error') errored++
    }
    return {
        total: activeJsBots.size,
        running,
        starting,
        errored,
        childrenRssMb: 0,
        items: getAllGatewayJsBotsDetails(false),
    }
}

export function startJsBotHotReloadWatcher() {
    if (hotReloadStarted) return
    hotReloadStarted = true

    setInterval(async () => {
        if (!isBotLeader()) return
        for (const [key, bot] of activeJsBots.entries()) {
            if (bot.manuallyStopped || bot.status === 'starting' || startingLocks.has(key)) continue
            try {
                const tenantDb = await getTenantDb(bot.enterpriseId)
                const meta: any = await tenantDb.collection('modules').findOne(
                    {_id: new ObjectId(bot.moduleId), isActive: {$ne: false}},
                    {projection: {updatedAt: 1}}
                )
                if (!meta) continue

                const fresh = await loadModuleBundleFromDb(bot.enterpriseId, bot.moduleId)
                if (!fresh) continue

                const newHash = computeJsBundleHash(fresh)
                const oldHash = bundleFingerprints.get(key)
                if (oldHash && newHash !== oldHash) {
                    gwEvent({
                        level: 'INFO',
                        scope: `Bot:${bot.slug}`,
                        event: 'js_bot_hot_reload',
                        message: `Обнаружено обновление JS-модуля «${fresh.name}» — горячий перезапуск потока...`,
                    })
                    void startGatewayJsBot(fresh, bot.slug, bot.entryOverride)
                }
            } catch {
                // ignore
            }
        }
    }, 20_000).unref()
}

export async function ensureGatewayJsBotsAlive(force = false): Promise<{ checked: number; revived: number }> {
    if (!isBotLeader()) return {checked: 0, revived: 0}
    if (aliveCheckInFlight) return aliveCheckInFlight
    if (!force && Date.now() - lastAliveCheckAt < 60_000) {
        return {checked: activeJsBots.size, revived: 0}
    }
    lastAliveCheckAt = Date.now()

    aliveCheckInFlight = (async () => {
        let checked = 0
        let revived = 0

        try {
            const endpointsCol = await getEndpoints()
            const published = await endpointsCol
                .find(
                    {enabled: true},
                    {projection: {enterpriseId: 1, slug: 1, moduleId: 1, file: 1, format: 1, isBot: 1, name: 1}}
                )
                .toArray()

            const publishedKeys = new Set(
                published.filter(ep => ep.enterpriseId && ep.moduleId).map(ep => botKey(ep.enterpriseId, String(ep.moduleId)))
            )

            for (const bot of [...activeJsBots.values()]) {
                if (!publishedKeys.has(bot.key) && !startingLocks.has(bot.key)) {
                    await stopGatewayJsBot(bot.enterpriseId, bot.moduleId, {silent: true})
                }
            }

            for (const ep of published) {
                if (!isBotLeader()) break
                if (!ep.enterpriseId || !ep.moduleId) continue
                const fmt = ep.format || 'js'
                if (fmt !== 'js' && fmt !== 'ts') continue

                const key = botKey(ep.enterpriseId, String(ep.moduleId))
                const existing = activeJsBots.get(key)
                if (existing?.status === 'running') {
                    checked++
                    if (Date.now() - existing.startedAt > 60_000) {
                        reviveAttempts.set(key, 0)
                    }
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

                const fresh = await loadModuleBundleFromDb(ep.enterpriseId, String(ep.moduleId))
                if (!fresh || (fresh.format !== 'js' && fresh.format !== 'ts')) continue
                if (!(ep.isBot || isJsBotCode(fresh.code, fresh.files))) continue

                checked++
                revived++
                await startGatewayJsBot(fresh, ep.slug, ep.file, {isRevive: Boolean(existing)})
            }
        } catch (err: any) {
            gwLog('ERROR', 'Gateway', `Ошибка сверки списка JS-ботов: ${err?.message || err}`)
        }

        return {checked, revived}
    })().finally(() => {
        aliveCheckInFlight = null
    })

    return aliveCheckInFlight
}

export async function initGatewayJsBots() {
    if (!isBotLeader()) return
    try {
        await ensureGatewayJsBotsAlive(true)
        startJsBotHotReloadWatcher()
    } catch (err: any) {
        gwLog('ERROR', 'Gateway', `Ошибка первичной инициализации JS-ботов: ${err?.message || err}`)
    }
}
