// src/plugins/pythonManager.ts
import {type ChildProcessWithoutNullStreams, spawn} from 'node:child_process'
import crypto from 'node:crypto'
import nodeFs from 'node:fs'
import fs from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import {ObjectId} from 'mongodb'
import {env} from '../config/env.js'
import {connectDatabase, type GatewayModuleBundle, getEndpoints, getTenantDb} from '../database/mongo.js'
import {createInternalDbToken, executeGatewayMoloDbOp} from '../routes/molodb.js'
import {extractModuleEnv} from './envParser.js'
import {INSTANCE_ID, isBotLeader} from './leader.js'
import {gwEvent, gwLog} from './logger.js'
import {
    abortBotHttpRequests,
    AIOHTTP_WASM_TRANSPORT_PY,
    attachNodeNetworkBridges,
    clearPyodideResolverCaches,
    closeBotWebSockets,
    computeDepsHash,
    getPyodideLockfilePackages,
    getPyodidePythonVersion,
    resolvePyodideDeps,
} from './pyodideTransport.js'
import {MOLOFLOW_DB_PY_SOURCE} from './python/moloflowDbSource.js'
import {
    findPythonExecutable as detectNativePython,
    installNativeDependencies,
    killChildProcessGracefully,
    normalizePyFileName,
    prepareNativeWorkspace,
    readProcessRssMb,
} from './python/nativeRunner.js'
import {GATEWAY_PYODIDE_BOOTSTRAP} from './python/pyodideBootstrap.js'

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

export interface ManagedPythonBot {
    key: string
    runId: string
    enterpriseId: string
    moduleId: string
    name: string
    slug: string
    engine: 'native-python' | 'node-pyodide'
    status: 'starting' | 'running' | 'stopped' | 'error'
    pid?: number
    memoryMb: number | null
    startedAt: number
    lastHeartbeat: number
    restartCount: number
    restartTimestamps: number[]
    lastError?: string
    lastErrorAt?: number
    logs: string[]
    manuallyStopped: boolean
    entryOverride?: string
    process?: ChildProcessWithoutNullStreams
}

const MAX_LOG_LINES = 250
const activeBots = new Map<string, ManagedPythonBot>()
const startingLocks = new Map<string, Promise<ManagedPythonBot>>()
const reviveTimers = new Map<string, NodeJS.Timeout>()
const reviveAttempts = new Map<string, number>()
const bundleFingerprints = new Map<string, string>()
const loadedPyodidePackages = new Set<string>()

let pyodideInstancePromise: Promise<any> | null = null
let hotReloadStarted = false
let selfPingStarted = false
let aliveCheckInFlight: Promise<{
    checked: number;
    revived: number;
    stalled: number;
    skippedReason?: string
}> | null = null
let lastAliveCheckAt = 0
let initialBootCompleted = false

function botKey(enterpriseId: string, moduleId: string): string {
    return `${String(enterpriseId).trim()}_${String(moduleId).trim()}`
}

export function findPythonExecutable(): string | null {
    if (env.GATEWAY_PYTHON_ENGINE === 'pyodide') return null
    return detectNativePython()
}

export function isInitialBootCompleted(): boolean {
    return initialBootCompleted
}

export function isBotPythonCode(code: string, files: Array<{ code?: string }> = []): boolean {
    const combined = [code, ...(files || []).map(f => f?.code || '')].join('\n')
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

function computeBundleHash(bundle: GatewayModuleBundle): string {
    const hash = crypto.createHash('sha256')
    hash.update(bundle.code || '')
    hash.update('\0')
    hash.update(computeDepsHash(bundle.dependencies))
    hash.update('\0')
    const sorted = [...(bundle.files || [])].sort((a, b) =>
        String(a.path || a.name).localeCompare(String(b.path || b.name))
    )
    for (const f of sorted) {
        hash.update(String(f.path || f.name))
        hash.update(':')
        hash.update(f.code || '')
        hash.update('\0')
    }
    return hash.digest('hex')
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

export async function loadModuleBundleFromDb(enterpriseId: string, moduleId: string): Promise<GatewayModuleBundle | null> {
    if (!enterpriseId || !moduleId || !/^[a-f0-9]{24}$/i.test(moduleId)) return null
    const tenantDb = await getTenantDb(enterpriseId)
    const mod: any = await tenantDb.collection('modules').findOne({
        _id: new ObjectId(moduleId),
        isActive: {$ne: false},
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
            isServerFile: !!f.isServerFile,
        })) : [],
        dependencies: deps,
    }
}

function pushBotLog(bot: ManagedPythonBot, rawLine: string) {
    const clean = String(rawLine || '').trimEnd()
    if (!clean) return
    bot.lastHeartbeat = Date.now()
    bot.logs.push(clean)
    if (bot.logs.length > MAX_LOG_LINES) {
        bot.logs.splice(0, bot.logs.length - MAX_LOG_LINES)
    }
    const level = clean.startsWith('ERROR') || clean.startsWith('CRITICAL')
        ? 'ERROR'
        : clean.startsWith('WARN')
            ? 'WARN'
            : 'INFO'
    gwLog(level, `Bot:${bot.slug}`, clean)
}

function clearReviveTimer(key: string) {
    const t = reviveTimers.get(key)
    if (t) {
        clearTimeout(t)
        reviveTimers.delete(key)
    }
}

function nextBackoffMs(attempt: number): number {
    const steps = [5_000, 10_000, 20_000, 45_000, 90_000]
    return steps[Math.min(Math.max(attempt - 1, 0), steps.length - 1)]
}

// ---------------------------------------------------------------------------
// Распределённые блокировки ботов в MongoDB (для кластерного режима)
// ---------------------------------------------------------------------------
async function acquireBotLock(key: string, runId: string) {
    if (!env.GATEWAY_CLUSTER_MODE) return
    try {
        const db = await connectDatabase()
        await db.collection('gateway_bot_locks').updateOne(
            {_id: key as any},
            {$set: {runId, instanceId: INSTANCE_ID, updatedAt: new Date()}},
            {upsert: true}
        )
    } catch {
    }
}

async function releaseBotLock(key: string, runId: string) {
    if (!env.GATEWAY_CLUSTER_MODE) return
    try {
        const db = await connectDatabase()
        await db.collection('gateway_bot_locks').deleteOne({_id: key as any, runId})
    } catch {
    }
}

async function isBotLockOwner(key: string, runId: string): Promise<boolean> {
    if (!isBotLeader()) return false
    const mem = activeBots.get(key)
    if (!mem || mem.manuallyStopped || mem.runId !== runId) return false
    if (!env.GATEWAY_CLUSTER_MODE) return true
    try {
        const db = await connectDatabase()
        const doc: any = await db.collection('gateway_bot_locks').findOne({_id: key as any})
        return !doc || !doc.runId || doc.runId === runId
    } catch {
        return true
    }
}

function scheduleBotRevive(
    enterpriseId: string,
    moduleId: string,
    slug: string,
    entryOverride?: string,
    reason = 'сбой'
) {
    const key = botKey(enterpriseId, moduleId)
    if (reviveTimers.has(key) || !isBotLeader()) return
    const cur = activeBots.get(key)
    if (cur?.manuallyStopped) return

    const now = Date.now()
    const recentRestarts = (cur?.restartTimestamps || []).filter(t => now - t < 10 * 60 * 1000)
    if (recentRestarts.length >= env.GATEWAY_BOT_MAX_RESTARTS_WINDOW) {
        gwEvent({
            level: 'ERROR',
            scope: `Bot:${slug}`,
            event: 'py_bot_circuit_open',
            message: `Превышен лимит перезапусков (${recentRestarts.length} за 10 мин) — пауза 5 мин (${reason})`,
            alert: true,
        })
        const cooldownTimer = setTimeout(() => {
            reviveTimers.delete(key)
            if (cur) cur.restartTimestamps = []
            void ensureGatewayBotsAlive(true)
        }, 5 * 60 * 1000)
        cooldownTimer.unref()
        reviveTimers.set(key, cooldownTimer)
        return
    }

    const attempt = (reviveAttempts.get(key) || 0) + 1
    reviveAttempts.set(key, attempt)
    const delayMs = nextBackoffMs(attempt)

    gwEvent({
        level: 'WARN',
        scope: `Bot:${slug}`,
        event: 'py_bot_revive_scheduled',
        message: `Python-бот остановлен (${reason}). Перезапуск через ${Math.round(delayMs / 1000)}с (попытка №${attempt})`,
        meta: {attempt, delayMs, reason},
        alert: attempt >= 3,
    })

    const timer = setTimeout(async () => {
        reviveTimers.delete(key)
        if (!isBotLeader()) return
        const botState = activeBots.get(key)
        if (botState?.manuallyStopped) return

        try {
            const endpointsCol = await getEndpoints()
            const ep = await endpointsCol.findOne({enterpriseId, moduleId, enabled: true})
            const fresh = await loadModuleBundleFromDb(enterpriseId, moduleId)
            const bundle = mergeBundleWithVendor(fresh, ep?.moduleBundle)
            if (!bundle) {
                scheduleBotRevive(enterpriseId, moduleId, slug, entryOverride, 'модуль временно недоступен в БД')
                return
            }
            await startGatewayPythonBot(bundle, slug, entryOverride, {isRevive: true})
        } catch (err: any) {
            scheduleBotRevive(enterpriseId, moduleId, slug, entryOverride, err?.message || 'ошибка переподъёма')
        }
    }, delayMs)
    timer.unref()
    reviveTimers.set(key, timer)
}

// ---------------------------------------------------------------------------
// Инициализация Pyodide + NODEFS (/home/pyodide/bots -> диск /tmp)
// ---------------------------------------------------------------------------
async function getGatewayPyodide() {
    if (!pyodideInstancePromise) {
        pyodideInstancePromise = (async () => {
            const cacheDir = path.join(os.tmpdir(), 'pyodide_cache')
            const hostBotsDir = path.join(os.tmpdir(), 'moloflow_pyodide_bots')
            await Promise.all([
                fs.mkdir(cacheDir, {recursive: true}),
                fs.mkdir(hostBotsDir, {recursive: true}),
            ])

            // @ts-ignore
            const {loadPyodide} = await import('pyodide')
            const py = await loadPyodide({packageCacheDir: cacheDir})

            // Монтируем /home/pyodide/bots на диск контейнера через NODEFS, чтобы site-packages не съедали WASM RAM
            try {
                py.FS.mkdirTree('/home/pyodide/bots')
                py.FS.mount(py.FS.filesystems.NODEFS, {root: hostBotsDir}, '/home/pyodide/bots')
                gwLog('INFO', 'Pyodide', 'Смонтирован NODEFS для /home/pyodide/bots (экономия WASM RAM)')
            } catch (err: any) {
                gwLog('WARN', 'Pyodide', `NODEFS недоступен, используется MEMFS: ${err?.message || err}`)
            }

            py.globals.set('gateway_cluster_enabled', Boolean(env.GATEWAY_CLUSTER_MODE))

            py.globals.set('gateway_bot_log', (key: string, text: string) => {
                const bot = activeBots.get(String(key))
                if (bot) pushBotLog(bot, String(text))
            })

            py.globals.set('gateway_bot_exited', (key: string, rId: string, reason: string) => {
                const bot = activeBots.get(String(key))
                if (!bot || bot.runId !== String(rId)) return
                if (bot.manuallyStopped || reason === 'stopped') {
                    bot.status = 'stopped'
                    return
                }
                bot.status = 'error'
                bot.lastError = String(reason || 'exited')
                bot.lastErrorAt = Date.now()
                if (reason !== 'no_entry') {
                    scheduleBotRevive(bot.enterpriseId, bot.moduleId, bot.slug, bot.entryOverride, `завершение задачи: ${reason}`)
                }
            })

            py.globals.set('gateway_check_lock', async (key: string, rId: string) => {
                return await isBotLockOwner(String(key), String(rId))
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

            attachNodeNetworkBridges(
                py,
                (bKey: string) => {
                    const bot = activeBots.get(bKey)
                    if (bot) {
                        bot.lastHeartbeat = Date.now()
                        if (bot.status === 'running' && Date.now() - bot.startedAt > 60_000) {
                            reviveAttempts.set(bKey, 0)
                        }
                    }
                },
                (bKey: string, rId: string) => {
                    const bot = activeBots.get(bKey)
                    return Boolean(bot && !bot.manuallyStopped && bot.runId === rId && isBotLeader())
                }
            )

            await py.runPythonAsync(GATEWAY_PYODIDE_BOOTSTRAP)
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

async function ensurePyodideNativePackages(py: any, packages: string[], pushLog: (msg: string) => void) {
    const missing = packages.filter(p => p && !loadedPyodidePackages.has(p))
    if (!missing.length) return
    pushLog(`[Pyodide] Загрузка WASM-пакетов: ${missing.join(', ')}`)
    for (const pkg of missing) {
        try {
            await py.loadPackage(pkg)
            loadedPyodidePackages.add(pkg)
        } catch (err: any) {
            pushLog(`[Pyodide] Предупреждение loadPackage(${pkg}): ${err?.message || err}`)
        }
    }
}

function buildFilesPayload(bundle: GatewayModuleBundle, entryOverride?: string) {
    const entryFile = normalizePyFileName(entryOverride || bundle.fileName || 'main.py', 'py')
    const filesMap = new Map<string, string>()

    for (const f of bundle.files || []) {
        const p = normalizePyFileName(f.path || f.name, f.format || 'py')
        filesMap.set(p, String(f.code || ''))
    }
    if (!filesMap.has(entryFile) && bundle.code) {
        filesMap.set(entryFile, String(bundle.code))
    }

    return {
        entryFile,
        files: Array.from(filesMap.entries()).map(([p, code]) => ({path: p, code})),
    }
}

async function stageWheelsInPyodide(
    py: any,
    bundle: GatewayModuleBundle,
    pushLog: (msg: string) => void
): Promise<Array<{ tmpPath: string; label: string }>> {
    const entries: Array<{ tmpPath: string; label: string }> = []

    if (bundle.vendorZipBase64 && bundle.vendorZipBase64.trim()) {
        const tmpPath = `/tmp/molo_vendor_${crypto.randomBytes(4).toString('hex')}.zip`
        const raw = Buffer.from(bundle.vendorZipBase64, 'base64')
        py.FS.writeFile(tmpPath, new Uint8Array(raw.buffer, raw.byteOffset, raw.byteLength))
        entries.push({tmpPath, label: 'vendor.zip'})
    }

    const lockfilePackages = getPyodideLockfilePackages(py)
    const pyVersion = getPyodidePythonVersion(py)
    const {pyodidePackages, extraWheels} = await resolvePyodideDeps(
        bundle.dependencies,
        bundle.pyodidePackages,
        pushLog,
        {lockfilePackages, pyVersion, files: bundle.files}
    )

    await ensurePyodideNativePackages(py, pyodidePackages, pushLog)

    if (!bundle.vendorZipBase64) {
        for (const whl of extraWheels) {
            const tmpPath = `/tmp/molo_whl_${crypto.randomBytes(4).toString('hex')}.whl`
            py.FS.writeFile(tmpPath, whl.bytes)
            entries.push({tmpPath, label: `${whl.name}==${whl.version}`})
        }
    }

    return entries
}

// ---------------------------------------------------------------------------
// Запуск, остановка и перезапуск Python-ботов
// ---------------------------------------------------------------------------
export async function startGatewayPythonBot(
    bundle: GatewayModuleBundle,
    slug: string,
    entryOverride?: string,
    opts?: { isRevive?: boolean; isRestart?: boolean }
): Promise<ManagedPythonBot> {
    const key = botKey(bundle.enterpriseId, bundle.moduleId)
    const isRestart = Boolean(opts?.isRevive || opts?.isRestart)

    if (!isBotLeader()) {
        return {
            key,
            runId: '',
            enterpriseId: bundle.enterpriseId,
            moduleId: bundle.moduleId,
            name: bundle.name,
            slug,
            engine: findPythonExecutable() ? 'native-python' : 'node-pyodide',
            status: 'stopped',
            memoryMb: null,
            startedAt: Date.now(),
            lastHeartbeat: Date.now(),
            restartCount: 0,
            restartTimestamps: [],
            logs: ['[Gateway] Инстанс в режиме standby — запуск ботов только на лидере'],
            manuallyStopped: false,
            entryOverride,
            lastError: 'standby',
        }
    }

    const incomingHash = computeBundleHash(bundle)
    const existingRunning = activeBots.get(key)
    if (
        !isRestart &&
        existingRunning?.status === 'running' &&
        existingRunning.entryOverride === entryOverride &&
        bundleFingerprints.get(key) === incomingHash
    ) {
        return existingRunning
    }

    const inflight = startingLocks.get(key)
    if (inflight) return inflight

    const job = (async () => {
        clearReviveTimer(key)
        await stopGatewayPythonBot(bundle.enterpriseId, bundle.moduleId, {
            keepAttemptCount: isRestart,
            silent: true,
        })

        const prev = activeBots.get(key)
        const now = Date.now()
        const pythonBin = findPythonExecutable()
        const engine: 'native-python' | 'node-pyodide' = pythonBin ? 'native-python' : 'node-pyodide'
        const runId = crypto.randomUUID()

        const restartTimestamps = (prev?.restartTimestamps || []).filter(t => now - t < 10 * 60 * 1000)
        if (isRestart) restartTimestamps.push(now)

        const bot: ManagedPythonBot = {
            key,
            runId,
            enterpriseId: bundle.enterpriseId,
            moduleId: bundle.moduleId,
            name: bundle.name,
            slug,
            engine,
            status: 'starting',
            memoryMb: null,
            startedAt: now,
            lastHeartbeat: now,
            restartCount: prev ? prev.restartCount + 1 : 0,
            restartTimestamps,
            logs: prev ? prev.logs.slice(-60) : [],
            manuallyStopped: false,
            entryOverride,
        }

        activeBots.set(key, bot)
        bundleFingerprints.set(key, incomingHash)
        await acquireBotLock(key, runId)

        try {
            if (engine === 'native-python' && pythonBin) {
                const {workDir, entryFile} = await prepareNativeWorkspace(bundle, entryOverride)
                const depsDir = await installNativeDependencies(pythonBin, workDir, bundle.dependencies, m => pushBotLog(bot, m))
                const dbToken = createInternalDbToken(bundle.enterpriseId, bundle.moduleId)
                const moduleEnv = extractModuleEnv(bundle.files)

                const child = spawn(pythonBin, ['-u', '_molo_runner.py'], {
                    cwd: workDir,
                    env: {
                        ...process.env,
                        ...moduleEnv,
                        PYTHONUNBUFFERED: '1',
                        MOLO_DEPS_DIR: depsDir,
                        MOLO_ENTRY_FILE: entryFile,
                        MOLO_IS_DAEMON: '1',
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

                child.stdout.on('data', (chunk) => {
                    for (const line of chunk.toString().split(/\r?\n/)) {
                        if (line.trim()) pushBotLog(bot, line)
                    }
                })
                child.stderr.on('data', (chunk) => {
                    for (const line of chunk.toString().split(/\r?\n/)) {
                        if (line.trim()) pushBotLog(bot, line)
                    }
                })
                child.on('exit', (code, signal) => {
                    if (activeBots.get(key)?.runId !== runId) return
                    bot.process = undefined
                    if (bot.manuallyStopped) {
                        bot.status = 'stopped'
                        return
                    }
                    bot.status = 'error'
                    bot.lastError = `Процесс завершился (code=${code}, signal=${signal})`
                    bot.lastErrorAt = Date.now()
                    pushBotLog(bot, `ERROR: ${bot.lastError}`)
                    scheduleBotRevive(bundle.enterpriseId, bundle.moduleId, slug, entryOverride, bot.lastError)
                })

                gwEvent({
                    level: 'INFO',
                    scope: `Bot:${slug}`,
                    event: isRestart ? 'py_bot_revived' : 'py_bot_started',
                    message: `${isRestart ? 'Перезапущен' : 'Запущен'} Python-бот «${bundle.name}» (native-python, pid ${child.pid})`,
                    meta: {engine, pid: child.pid},
                })
            } else {
                const py = await getGatewayPyodide()
                const {entryFile, files} = buildFilesPayload(bundle, entryOverride)
                const wheelEntries = await stageWheelsInPyodide(py, bundle, m => pushBotLog(bot, m))

                // Уходим из каталога бота до очистки, чтобы избежать EBUSY на NODEFS
                try {
                    py.runPython('import os; os.chdir("/home/pyodide")')
                } catch {
                }

                const launchFn = py.globals.get('_launch_bot_in_pyodide')
                let launched = false
                try {
                    launched = Boolean(await launchFn(
                        key,
                        runId,
                        bundle.enterpriseId,
                        entryFile,
                        JSON.stringify(files),
                        JSON.stringify(wheelEntries)
                    ))
                } finally {
                    launchFn?.destroy?.()
                }

                if (!launched) {
                    bot.status = 'error'
                    bot.lastError = 'no_entry'
                    bot.lastErrorAt = Date.now()
                    return bot
                }

                bot.pid = process.pid
                bot.status = 'running'
                bot.lastHeartbeat = Date.now()

                gwEvent({
                    level: 'INFO',
                    scope: `Bot:${slug}`,
                    event: isRestart ? 'py_bot_revived' : 'py_bot_started',
                    message: `${isRestart ? 'Перезапущен' : 'Запущен'} Python-бот «${bundle.name}» (node-pyodide + NODEFS)`,
                    meta: {engine},
                })
            }
        } catch (err: any) {
            bot.status = 'error'
            bot.lastError = err?.message || String(err)
            bot.lastErrorAt = Date.now()
            pushBotLog(bot, `ERROR: Не удалось запустить бота: ${bot.lastError}`)
            scheduleBotRevive(bundle.enterpriseId, bundle.moduleId, slug, entryOverride, bot.lastError)
        }

        return bot
    })().finally(() => {
        startingLocks.delete(key)
    })

    startingLocks.set(key, job)
    return job
}

export async function stopGatewayPythonBot(
    enterpriseId: string,
    moduleId: string,
    opts?: { keepAttemptCount?: boolean; silent?: boolean }
): Promise<boolean> {
    const key = botKey(enterpriseId, moduleId)
    clearReviveTimer(key)
    if (!opts?.keepAttemptCount) reviveAttempts.delete(key)

    const bot = activeBots.get(key)
    if (!bot) return false

    if (!opts?.silent) bot.manuallyStopped = true
    bot.status = 'stopped'

    await releaseBotLock(key, bot.runId)

    if (bot.engine === 'native-python') {
        const proc = bot.process
        bot.process = undefined
        await killChildProcessGracefully(proc, 3500)
    } else {
        abortBotHttpRequests(key)
        closeBotWebSockets(key)
        if (pyodideInstancePromise) {
            try {
                const py = await pyodideInstancePromise
                const stopFn = py.globals.get('_stop_bot_task_async')
                try {
                    await stopFn(key)
                } finally {
                    stopFn?.destroy?.()
                }
            } catch {
            }
        }
    }

    if (!opts?.silent) {
        gwEvent({
            level: 'INFO',
            scope: `Bot:${bot.slug}`,
            event: 'py_bot_stopped',
            message: `Python-бот «${bot.name}» остановлен`,
        })
    }

    return true
}

export async function restartGatewayPythonBot(
    enterpriseId: string,
    moduleId: string,
    reason = 'ручной перезапуск'
): Promise<boolean> {
    const key = botKey(enterpriseId, moduleId)
    const bot = activeBots.get(key)
    const endpointsCol = await getEndpoints()
    const ep = await endpointsCol.findOne({enterpriseId, moduleId, enabled: true})
    const fresh = await loadModuleBundleFromDb(enterpriseId, moduleId)
    const bundle = mergeBundleWithVendor(fresh, ep?.moduleBundle)
    if (!bundle) return false

    gwEvent({
        level: 'INFO',
        scope: `Bot:${bot?.slug || ep?.slug || bundle.fileName}`,
        event: 'py_bot_restarting',
        message: `Перезапуск Python-бота «${bundle.name}» (${reason})...`,
    })
    await startGatewayPythonBot(bundle, bot?.slug || ep?.slug || `py/${bundle.fileName}`, bot?.entryOverride || ep?.file, {
        isRestart: true,
    })
    return true
}

export async function stopAllGatewayBots(reason = 'остановка инстанса'): Promise<number> {
    let count = 0
    for (const bot of [...activeBots.values()]) {
        if (bot.status === 'running' || bot.status === 'starting') {
            await stopGatewayPythonBot(bot.enterpriseId, bot.moduleId, {silent: true})
            count++
        }
    }
    abortBotHttpRequests()
    closeBotWebSockets()
    if (count > 0) {
        gwLog('INFO', 'Gateway', `Остановлено Python-ботов (${reason}): ${count}`)
    }
    return count
}

export async function runPythonScriptOnce(
    bundle: GatewayModuleBundle,
    context: Record<string, any>,
    entryOverride?: string
): Promise<{ ok: boolean; result?: any; error?: string; logs: string[] }> {
    const logs: string[] = []
    const pythonBin = findPythonExecutable()

    if (pythonBin) {
        const {workDir, entryFile} = await prepareNativeWorkspace(bundle, entryOverride)
        const depsDir = await installNativeDependencies(pythonBin, workDir, bundle.dependencies, m => logs.push(m))
        const dbToken = createInternalDbToken(bundle.enterpriseId, bundle.moduleId)
        const moduleEnv = extractModuleEnv(bundle.files)

        return await new Promise((resolve) => {
            const child = spawn(pythonBin, ['-u', '_molo_runner.py'], {
                cwd: workDir,
                env: {
                    ...process.env,
                    ...moduleEnv,
                    PYTHONUNBUFFERED: '1',
                    MOLO_DEPS_DIR: depsDir,
                    MOLO_ENTRY_FILE: entryFile,
                    MOLO_IS_DAEMON: '0',
                    MOLO_CONTEXT_JSON: JSON.stringify(context || {}),
                    MOLO_API_URL: `http://127.0.0.1:${env.PORT}`,
                    MOLO_DB_TOKEN: dbToken,
                    MOLO_ENTERPRISE_ID: bundle.enterpriseId,
                },
                stdio: ['ignore', 'pipe', 'pipe'],
            })

            let stdout = ''
            let stderr = ''
            const timer = setTimeout(() => {
                try {
                    child.kill('SIGKILL')
                } catch {
                }
                resolve({ok: false, error: 'Python script timeout (60s)', logs})
            }, 60_000)

            child.stdout.on('data', d => {
                stdout += d.toString()
            })
            child.stderr.on('data', d => {
                stderr += d.toString()
            })
            child.on('close', (code) => {
                clearTimeout(timer)
                const marker = '__MOLO_RESULT__:'
                const idx = stdout.lastIndexOf(marker)
                if (idx !== -1) {
                    const before = stdout.slice(0, idx).trim()
                    if (before) logs.push(...before.split(/\r?\n/))
                    try {
                        const parsed = JSON.parse(stdout.slice(idx + marker.length).trim())
                        resolve({ok: !!parsed.ok, result: parsed.result, error: parsed.error, logs})
                        return
                    } catch {
                    }
                }
                if (stdout.trim()) logs.push(...stdout.trim().split(/\r?\n/))
                if (stderr.trim()) logs.push(...stderr.trim().split(/\r?\n/))
                resolve({ok: code === 0, error: code === 0 ? undefined : (stderr.trim() || `Exit code ${code}`), logs})
            })
        })
    }

    const py = await getGatewayPyodide()
    const runKey = `once_${crypto.randomBytes(6).toString('hex')}`
    const {entryFile, files} = buildFilesPayload(bundle, entryOverride)
    const wheelEntries = await stageWheelsInPyodide(py, bundle, m => logs.push(m))

    try {
        py.runPython('import os; os.chdir("/home/pyodide")')
    } catch {
    }

    const runFn = py.globals.get('_run_script_once_in_pyodide')
    try {
        const raw = await runFn(
            runKey,
            bundle.enterpriseId,
            entryFile,
            JSON.stringify(files),
            JSON.stringify(context || {}),
            JSON.stringify(wheelEntries)
        )
        const parsed = JSON.parse(String(raw || '{}'))
        return {ok: !!parsed.ok, result: parsed.result, error: parsed.error, logs}
    } finally {
        runFn?.destroy?.()
    }
}

// ---------------------------------------------------------------------------
// Статусы, память, watchdog и сверка списка ботов (экспорты для supervisor.ts / publish.ts)
// ---------------------------------------------------------------------------
export function getGatewayBotStatus(enterpriseId: string, moduleId: string) {
    const bot = activeBots.get(botKey(enterpriseId, moduleId))
    if (!bot) return null
    return {
        running: bot.status === 'running' || bot.status === 'starting',
        status: bot.status,
        engine: bot.engine,
        pid: bot.pid ?? null,
        memoryMb: bot.memoryMb,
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
        pid: bot.pid ?? null,
        memoryMb: bot.memoryMb,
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
        if (bot.engine === 'native-python' && typeof bot.memoryMb === 'number') {
            childrenRssMb += bot.memoryMb
        }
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

export async function checkActiveBotsInMemory(): Promise<{ childrenRssMb: number; usesPyodide: boolean }> {
    let childrenRssMb = 0
    let usesPyodide = false
    let alivePyKeys: Set<string> | null = null

    if (pyodideInstancePromise) {
        try {
            const py = await pyodideInstancePromise
            const fn = py.globals.get('_get_alive_pyodide_bots')
            try {
                const raw = fn()
                alivePyKeys = new Set(JSON.parse(String(raw || '[]')))
            } finally {
                fn?.destroy?.()
            }
        } catch {
            alivePyKeys = null
        }
    }

    const now = Date.now()
    const stallMs = env.GATEWAY_BOT_STALL_TIMEOUT_SEC * 1000

    for (const bot of [...activeBots.values()]) {
        if (bot.manuallyStopped) continue

        if (bot.engine === 'native-python') {
            if (bot.status === 'running') {
                const alive = Boolean(bot.process && bot.process.exitCode === null && !bot.process.killed)
                if (!alive) {
                    bot.status = 'error'
                    bot.lastError = 'Native Python process vanished'
                    bot.lastErrorAt = now
                    scheduleBotRevive(bot.enterpriseId, bot.moduleId, bot.slug, bot.entryOverride, bot.lastError)
                    continue
                }
                const rss = readProcessRssMb(bot.pid)
                bot.memoryMb = rss
                if (rss) childrenRssMb += rss
            }
        } else {
            usesPyodide = true
            if (bot.status === 'running') {
                if (alivePyKeys && !alivePyKeys.has(bot.key)) {
                    bot.status = 'error'
                    bot.lastError = 'Pyodide task died silently'
                    bot.lastErrorAt = now
                    scheduleBotRevive(bot.enterpriseId, bot.moduleId, bot.slug, bot.entryOverride, bot.lastError)
                } else if (now - bot.lastHeartbeat > stallMs) {
                    bot.status = 'error'
                    bot.lastError = `Polling/WS stalled (${Math.floor((now - bot.lastHeartbeat) / 1000)}s without activity)`
                    bot.lastErrorAt = now
                    gwEvent({
                        level: 'WARN',
                        scope: `Bot:${bot.slug}`,
                        event: 'py_bot_stalled',
                        message: `Обнаружено зависание бота: ${bot.lastError} — перезапуск`,
                        alert: true,
                    })
                    scheduleBotRevive(bot.enterpriseId, bot.moduleId, bot.slug, bot.entryOverride, bot.lastError)
                }
            }
        }
    }

    return {childrenRssMb, usesPyodide}
}

export async function trimPyodideMemory(): Promise<void> {
    clearPyodideResolverCaches()
    if (pyodideInstancePromise) {
        try {
            const py = await pyodideInstancePromise
            const fn = py.globals.get('_trim_pyodide_memory')
            try {
                fn()
            } finally {
                fn?.destroy?.()
            }
        } catch {
        }
    }
    ;(globalThis as any).gc?.()
}

export async function restartHeaviestNativeBot(reason = 'лимит памяти'): Promise<boolean> {
    let heaviest: ManagedPythonBot | null = null
    for (const bot of activeBots.values()) {
        if (bot.engine !== 'native-python' || bot.status !== 'running') continue
        const rss = readProcessRssMb(bot.pid) ?? bot.memoryMb ?? 0
        bot.memoryMb = rss
        if (!heaviest || rss > (heaviest.memoryMb ?? 0)) {
            heaviest = bot
        }
    }
    if (!heaviest) return false
    return await restartGatewayPythonBot(heaviest.enterpriseId, heaviest.moduleId, reason)
}

export async function ensureGatewayBotsAlive(force = false): Promise<{
    checked: number
    revived: number
    stalled: number
    skippedReason?: string
}> {
    if (!isBotLeader()) return {checked: 0, revived: 0, stalled: 0, skippedReason: 'standby'}
    if (aliveCheckInFlight) return aliveCheckInFlight
    if (!force && Date.now() - lastAliveCheckAt < 30_000) {
        return {checked: activeBots.size, revived: 0, stalled: 0}
    }
    lastAliveCheckAt = Date.now()

    aliveCheckInFlight = (async () => {
        let checked = 0
        let revived = 0
        const stalled = 0

        try {
            const endpointsCol = await getEndpoints()
            const published = await endpointsCol.find({enabled: true}).toArray()

            const publishedKeys = new Set(
                published
                    .filter(ep => ep.enterpriseId && ep.moduleId)
                    .map(ep => botKey(ep.enterpriseId, String(ep.moduleId)))
            )

            for (const bot of [...activeBots.values()]) {
                if (!publishedKeys.has(bot.key) && !startingLocks.has(bot.key)) {
                    await stopGatewayPythonBot(bot.enterpriseId, bot.moduleId, {silent: true})
                }
            }

            for (const ep of published) {
                if (!isBotLeader()) break
                if (!ep.enterpriseId || !ep.moduleId) continue
                const key = botKey(ep.enterpriseId, String(ep.moduleId))
                const existing = activeBots.get(key)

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

                const fresh = await loadModuleBundleFromDb(ep.enterpriseId, String(ep.moduleId))
                const bundle = mergeBundleWithVendor(fresh, ep.moduleBundle)
                if (!bundle || bundle.format !== 'py') continue

                const isBot = ep.isBot || isBotPythonCode(bundle.code, bundle.files)
                if (!isBot) continue

                checked++
                revived++
                await startGatewayPythonBot(bundle, ep.slug, ep.file, {isRevive: Boolean(existing)})
            }
        } catch (err: any) {
            gwLog('ERROR', 'Gateway', `Ошибка сверки Python-ботов: ${err?.message || err}`)
            return {checked, revived, stalled, skippedReason: err?.message || 'db_error'}
        } finally {
            initialBootCompleted = true
        }

        return {checked, revived, stalled}
    })().finally(() => {
        aliveCheckInFlight = null
    })

    return aliveCheckInFlight
}

export function triggerBackgroundReconcile() {
    if (!aliveCheckInFlight && isBotLeader()) {
        void ensureGatewayBotsAlive(false)
    }
}

export function startBotHotReloadWatcher() {
    if (hotReloadStarted) return
    hotReloadStarted = true

    setInterval(async () => {
        if (!isBotLeader()) return
        for (const [key, bot] of activeBots.entries()) {
            if (bot.manuallyStopped || bot.status === 'starting' || startingLocks.has(key)) continue
            try {
                const fresh = await loadModuleBundleFromDb(bot.enterpriseId, bot.moduleId)
                if (!fresh) continue
                const newHash = computeBundleHash(fresh)
                const oldHash = bundleFingerprints.get(key)
                if (oldHash && newHash !== oldHash) {
                    const ep = await (await getEndpoints()).findOne({
                        enterpriseId: bot.enterpriseId,
                        moduleId: bot.moduleId,
                        enabled: true,
                    })
                    const merged = mergeBundleWithVendor(fresh, ep?.moduleBundle)
                    if (merged) {
                        gwEvent({
                            level: 'INFO',
                            scope: `Bot:${bot.slug}`,
                            event: 'py_bot_hot_reload',
                            message: `Обнаружено обновление модуля «${merged.name}» — горячий перезапуск...`,
                        })
                        void startGatewayPythonBot(merged, bot.slug, bot.entryOverride, {isRestart: true})
                    }
                }
            } catch {
            }
        }
    }, env.GATEWAY_HOT_RELOAD_INTERVAL_MS).unref()
}

export async function initGatewayPythonBots() {
    if (!isBotLeader()) return
    await ensureGatewayBotsAlive(true)
    startBotHotReloadWatcher()
}

export function startGatewayKeepAlive(publicUrl?: string) {
    if (!env.GATEWAY_ENABLE_SELF_PING || !publicUrl || selfPingStarted) return
    selfPingStarted = true
    const cleanUrl = publicUrl.trim().replace(/\/+$/, '')
    setInterval(async () => {
        try {
            await fetch(`${cleanUrl}/health`, {
                headers: {'User-Agent': 'MoloFlow-KeepAlive/2.1'},
                signal: AbortSignal.timeout(10_000),
            })
        } catch {
        }
    }, 4 * 60 * 1000).unref()
}