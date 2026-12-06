// src/plugins/pythonManager.ts
// Оркестратор Python-ботов и одноразовых скриптов (Native Python 3 / Node-Pyodide WASM)
import {type ChildProcessWithoutNullStreams, spawn} from 'node:child_process'
import fs from 'node:fs/promises'
import path from 'node:path'
import os from 'node:os'
import crypto from 'node:crypto'
import {ObjectId} from 'mongodb'
import {env} from '../config/env.js'
import {connectDatabase, type GatewayModuleBundle, getEndpoints, getTenantDb} from '../database/mongo.js'
import {createInternalDbToken, executeGatewayMoloDbOp} from '../routes/molodb.js'
import {
    abortBotHttpRequests,
    AIOHTTP_WASM_TRANSPORT_PY,
    attachNodeNetworkBridges,
    clearPyodideResolverCaches,
    closeBotWebSockets,
    computeDepsHash,
    getPyodideLockfilePackages,
    normalizePkgName,
    resolvePyodideDeps,
    WASM_BRIDGED_PACKAGES,
} from './pyodideTransport.js'
import {MOLOFLOW_DB_PY_SOURCE} from './python/moloflowDbSource.js'
import {GATEWAY_PYODIDE_BOOTSTRAP} from './python/pyodideBootstrap.js'
import {
    findPythonExecutable,
    installNativeDependencies,
    killChildProcessGracefully,
    normalizePyFileName,
    prepareNativeWorkspace,
    readProcessRssMb,
} from './python/nativeRunner.js'
import {INSTANCE_ID, isBotLeader} from './leader.js'
import {gwEvent, gwLog} from './logger.js'
import {extractModuleEnv} from './envParser.js'

export {findPythonExecutable} from './python/nativeRunner.js'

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
const pendingStarts = new Map<string, { bundle: GatewayModuleBundle; slug: string; entryOverride?: string }>()
const reviveTimers = new Map<string, ReturnType<typeof setTimeout>>()
const reviveAttempts = new Map<string, number>()
const moduleUpdatedAtCache = new Map<string, number>()
const bundleFingerprints = new Map<string, string>()
const vendorCacheByBot = new Map<string, { depsHash: string; pyodidePackages?: string[] }>()
const loadedPyodidePkgs = new Set<string>()
const botLogSinks = new Map<string, (line: string) => void>()

let pyodideInstancePromise: Promise<any> | null = null
let pyodideVersionTuple: number[] = [3, 12]
let pyodideLockfilePkgs = new Set<string>()
let activePyodideStdoutSink: ((line: string) => void) | null = null
let keepAliveStarted = false
let hotReloadStarted = false
let lastAliveCheckAt = 0
let aliveCheckInFlight: Promise<{ checked: number; revived: number }> | null = null

const botKey = (enterpriseId: string, moduleId: string) =>
    `${String(enterpriseId).trim().toLowerCase()}_${String(moduleId).trim().toLowerCase()}`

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
        pyodidePackages: fresh.pyodidePackages?.length
            ? fresh.pyodidePackages
            : (sameDeps ? fallback.pyodidePackages : undefined),
        resolvedDependencies: fresh.resolvedDependencies || (sameDeps ? fallback.resolvedDependencies : undefined),
    }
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
    if (!mod) return null

    const deps = mod.dependencies instanceof Map
        ? Object.fromEntries(mod.dependencies)
        : (mod.dependencies && typeof mod.dependencies === 'object' ? mod.dependencies : {})

    if (mod.updatedAt) {
        const ts = new Date(mod.updatedAt).getTime()
        if (ts > 0) moduleUpdatedAtCache.set(botKey(enterpriseId, moduleId), ts)
    }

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
// Распределённые блокировки ботов в кластерном режиме
// ---------------------------------------------------------------------------
async function acquireBotLock(key: string, runId: string): Promise<void> {
    if (!env.GATEWAY_CLUSTER_MODE) return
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
        if (!isBotLeader()) return false
        const memBot = activeBots.get(key)
        if (!memBot || memBot.manuallyStopped || memBot.runId !== runId) return false
        if (!env.GATEWAY_CLUSTER_MODE) return true

        const db = await connectDatabase()
        const doc: any = await db.collection('gateway_bot_locks').findOne({_id: key as any})
        if (doc?.runId && doc.runId !== runId) {
            botLogSinks.get(key)?.(`[Gateway] Lock перехвачен инстансом ${doc.instanceId || 'unknown'}`)
            return false
        }
        return true
    } catch {
        return true
    }
}

// ---------------------------------------------------------------------------
// Pyodide (один стабильный WASM-инстанс на весь процесс Node.js)
// ---------------------------------------------------------------------------
async function getGatewayPyodide() {
    if (!pyodideInstancePromise) {
        pyodideInstancePromise = (async () => {
            // @ts-ignore
            const {loadPyodide} = await import('pyodide')
            const cacheDir = path.join(os.tmpdir(), 'pyodide_cache')
            let resolvedCacheDir: string | undefined = cacheDir
            try {
                await fs.mkdir(cacheDir, {recursive: true})
            } catch {
                resolvedCacheDir = undefined
            }

            const py = await loadPyodide(resolvedCacheDir ? {packageCacheDir: resolvedCacheDir} : {})

            py.setStdout({batched: (text: string) => activePyodideStdoutSink?.(text)})
            py.setStderr({batched: (text: string) => activePyodideStdoutSink?.(text)})

            py.globals.set('gateway_bot_log', (bKey: string, text: string) => {
                botLogSinks.get(String(bKey))?.(String(text))
            })

            py.globals.set('gateway_bot_exited', (bKey: string, rId: string, reason: string) => {
                const key = String(bKey)
                const bot = activeBots.get(key)
                if (!bot || bot.runId !== String(rId)) return

                abortBotHttpRequests(key)
                closeBotWebSockets(key)
                if (bot.manuallyStopped || reason === 'stopped') {
                    bot.status = 'stopped'
                    return
                }
                bot.status = 'error'
                bot.lastError = reason
                bot.lastErrorAt = Date.now()
                const fatalNonRetryable = reason === 'no_entry' || reason === 'system_exit'
                gwEvent({
                    level: fatalNonRetryable ? 'ERROR' : 'WARN',
                    scope: `Bot:${bot.slug}`,
                    event: 'bot_exit',
                    message: fatalNonRetryable
                        ? `Бот «${bot.name}» остановлен (${reason}). Исправьте код/.env и пересохраните модуль.`
                        : `Задача бота «${bot.name}» в Pyodide завершилась (причина: ${reason}). Планирую автоподъём...`,
                    alert: !fatalNonRetryable,
                })
                if (!fatalNonRetryable) {
                    scheduleBotRevive(bot.enterpriseId, bot.moduleId, bot.slug, bot.entryOverride, `выход задачи (${reason})`)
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

            attachNodeNetworkBridges(
                py,
                (bKey: string) => {
                    const bot = activeBots.get(bKey)
                    if (bot) bot.lastHeartbeat = Date.now()
                },
                (bKey: string, rId: string) => {
                    if (bKey.startsWith('once_')) return true
                    const bot = activeBots.get(bKey)
                    return Boolean(bot && !bot.manuallyStopped && bot.runId === rId)
                }
            )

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
    const alreadyInPy = new Set<string>(Object.keys(py?.loadedPackages || {}).map(normalizePkgName))

    const toLoad = packages
        .map(normalizePkgName)
        .filter(pkg =>
            pkg &&
            !WASM_BRIDGED_PACKAGES.has(pkg) &&
            !loadedPyodidePkgs.has(pkg) &&
            !alreadyInPy.has(pkg) &&
            pkg !== 'pydantic-core' &&
            (pyodideLockfilePkgs.size === 0 || pyodideLockfilePkgs.has(pkg))
        )

    if (!toLoad.length) return

    const prevSink = activePyodideStdoutSink
    activePyodideStdoutSink = pushLog
    const silentOpts = {messageCallback: () => {}}
    try {
        pushLog(`[Gateway] Загрузка WASM-пакетов Pyodide: ${toLoad.join(', ')}...`)
        try {
            await py.loadPackage(toLoad, silentOpts)
            for (const pkg of toLoad) loadedPyodidePkgs.add(pkg)
            return
        } catch {
            // Если один из пакетов не загрузился батчем — грузим по одному
        }

        for (const pkg of toLoad) {
            try {
                await py.loadPackage(pkg, silentOpts)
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

/**
 * Безопасная очистка памяти Pyodide НА МЕСТЕ (без остановки ботов и без создания второго WASM-инстанса).
 */
export async function trimPyodideMemory(): Promise<void> {
    clearPyodideResolverCaches()
    if (pyodideInstancePromise) {
        try {
            const py = await pyodideInstancePromise
            const fn = py.globals.get('_trim_pyodide_memory')
            try {
                fn?.()
            } finally {
                fn?.destroy?.()
            }
        } catch {
            // ignore
        }
    }
    ;(globalThis as any).gc?.()
}

// ---------------------------------------------------------------------------
// Автоподъём ботов с экспоненциальной задержкой
// ---------------------------------------------------------------------------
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
    if (reviveTimers.has(key) || !isBotLeader()) return
    const cur = activeBots.get(key)
    if (cur?.manuallyStopped) return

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
            if (!ep) return

            const fresh = await loadModuleBundleFromDb(enterpriseId, moduleId)
            const bundle = mergeBundleWithVendor(fresh, ep.moduleBundle)
            if (!bundle || bundle.format !== 'py') return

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
// Запуск / остановка / рестарт Python-ботов
// ---------------------------------------------------------------------------
export async function startGatewayPythonBot(
    bundle: GatewayModuleBundle,
    slug: string,
    entryOverride?: string,
    opts: { isRevive?: boolean } = {}
): Promise<ManagedPythonBot> {
    const key = botKey(bundle.enterpriseId, bundle.moduleId)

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

    const currentBot = activeBots.get(key)
    const incomingFingerprint = computeBundleHash(bundle)
    if (
        currentBot?.status === 'running' &&
        currentBot.entryOverride === entryOverride &&
        bundleFingerprints.get(key) === incomingFingerprint
    ) {
        return currentBot
    }

    const inFlight = startingLocks.get(key)
    if (inFlight) {
        // Не ставим повторный запуск в очередь для повторной публикации того же модуля:
        // это создавало лишние stop/start циклы и могло кратковременно дублировать polling.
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
        if (bundle.pyodidePackages?.length) {
            vendorCacheByBot.set(key, {depsHash, pyodidePackages: bundle.pyodidePackages})
        } else {
            const cached = vendorCacheByBot.get(key)
            if (cached && cached.depsHash === depsHash && cached.pyodidePackages?.length) {
                bundle = {...bundle, pyodidePackages: cached.pyodidePackages}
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
            if (!clean) return

            botState.lastHeartbeat = Date.now()
            botState.logs.push(`[${new Date().toLocaleTimeString('ru-RU')}] ${clean}`)
            if (botState.logs.length > 300) botState.logs.shift()

            const upper = clean.toUpperCase()
            const level =
                fromStderr || upper.includes('CRITICAL ERROR') || upper.startsWith('ERROR') || upper.includes('ERROR |') || upper.startsWith('TRACEBACK')
                    ? 'ERROR'
                    : upper.startsWith('WARN') || upper.includes('WARNING |') || upper.startsWith('STDERR:')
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
                    if (botState.manuallyStopped || activeBots.get(key) !== botState || !isBotLeader()) return

                    const spawnStartedAt = Date.now()
                    const moduleEnv = extractModuleEnv(bundle.files)
                    const child = spawn(pyBin, ['-u', path.join(workDir, '_molo_runner.py')], {
                        cwd: workDir,
                        env: {
                            ...process.env,
                            ...moduleEnv,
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
                    if (isChildRestart) botState.restartCount++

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
                        if (ranForMs > 60_000) reviveAttempts.set(key, 0)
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

        // ВАРИАНТ 2: Node-Pyodide с WASM-пакетами и pure-Python wheels
        try {
            const py = await getGatewayPyodide()
            const {pyodidePackages, extraWheels} = await resolvePyodideDeps(
                bundle.dependencies,
                bundle.pyodidePackages,
                pushLog,
                {pyVersion: pyodideVersionTuple, lockfilePackages: pyodideLockfilePkgs}
            )

            await ensurePyodideNativePackages(py, pyodidePackages, pushLog)

            const stagedArchives = stageArchivesIntoPyodideFs(
                py,
                `bot_${runId.slice(0, 8)}`,
                bundle.vendorZipBase64,
                extraWheels
            )
            clearPyodideResolverCaches()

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
        const queued = pendingStarts.get(key)
        if (queued) {
            pendingStarts.delete(key)
            void startGatewayPythonBot(queued.bundle, queued.slug, queued.entryOverride)
        }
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
    if (!opts.silent) pendingStarts.delete(key)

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

    abortBotHttpRequests(key)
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
    if (!existing || startingLocks.has(key)) return false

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
    if (!bundle) return false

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
    abortBotHttpRequests()
    closeBotWebSockets()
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
        if (msg.trim()) logs.push(msg.trimEnd())
    }

    const pyBin = findPythonExecutable()
    if (pyBin) {
        try {
            const {workDir, entryFile} = await prepareNativeWorkspace(bundle, entryOverride)
            const depsDir = await installNativeDependencies(pyBin, workDir, bundle.dependencies, pushLog)
            const dbToken = createInternalDbToken(bundle.enterpriseId, bundle.moduleId)

            return await new Promise((resolve) => {
                let stdoutBuf = ''
                const moduleEnv = extractModuleEnv(bundle.files)
                const child = spawn(pyBin, ['-u', path.join(workDir, '_molo_runner.py')], {
                    cwd: workDir,
                    env: {
                        ...process.env,
                        ...moduleEnv,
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
                    text.split('\n').filter(line => !line.startsWith('__MOLO_RESULT__:')).forEach(pushLog)
                })
                child.stderr.on('data', chunk => String(chunk).split('\n').forEach(pushLog))

                child.on('close', () => {
                    clearTimeout(timer)
                    const idx = stdoutBuf.lastIndexOf('__MOLO_RESULT__:')
                    if (idx !== -1) {
                        try {
                            const parsed = JSON.parse(stdoutBuf.slice(idx + '__MOLO_RESULT__:'.length).trim())
                            resolve({ok: !!parsed.ok, result: parsed.result, logs, error: parsed.error})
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
            {pyVersion: pyodideVersionTuple, lockfilePackages: pyodideLockfilePkgs}
        )
        await ensurePyodideNativePackages(py, pyodidePackages, pushLog)

        const stagedArchives = stageArchivesIntoPyodideFs(py, runKey, bundle.vendorZipBase64, extraWheels)
        clearPyodideResolverCaches()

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
        return {ok: !!parsed.ok, result: parsed.result ?? null, logs, error: parsed.error}
    } catch (err: any) {
        return {ok: false, result: null, logs, error: err?.message || String(err)}
    } finally {
        abortBotHttpRequests(runKey)
        closeBotWebSockets(runKey)
        botLogSinks.delete(runKey)
    }
}

function computeBundleHash(bundle: GatewayModuleBundle): string {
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
    hash.update(computeDepsHash(bundle.dependencies))
    return hash.digest('hex')
}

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
                if (raw) pyodideAliveSet = new Set<string>(JSON.parse(String(raw)))
            } finally {
                fn?.destroy?.()
            }
        } catch {
            // ignore
        }
    }

    let childrenRssMb = 0
    for (const [key, bot] of activeBots.entries()) {
        if (bot.manuallyStopped || bot.status === 'starting' || startingLocks.has(key)) continue

        if (bot.status === 'running' && Date.now() - bot.startedAt > 60_000) {
            reviveAttempts.set(key, 0)
        }

        const nonRetryable = bot.lastError === 'no_entry' || bot.lastError === 'system_exit'
        if (bot.status === 'error' && !reviveTimers.has(key) && !nonRetryable) {
            scheduleBotRevive(bot.enterpriseId, bot.moduleId, bot.slug, bot.entryOverride, 'восстановление из error')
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
                        message: `Бот «${bot.name}» превысил лимит памяти (${rss} MB > ${env.BOT_MAX_MEMORY_MB} MB) — перезапуск`,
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
                    message: `Остановка фоновой задачи бота «${bot.name}» — выполняю автоподъём`,
                    alert: true,
                })
                scheduleBotRevive(bot.enterpriseId, bot.moduleId, bot.slug, bot.entryOverride, 'задача Pyodide не активна')
            }
        }
    }

    return {childrenRssMb, usesPyodide: Boolean(pyodideInstancePromise)}
}

export async function restartHeaviestNativeBot(reason: string): Promise<boolean> {
    let heaviest: ManagedPythonBot | null = null
    for (const bot of activeBots.values()) {
        if (bot.engine === 'native-python' && bot.status === 'running' && !bot.manuallyStopped) {
            const rss = bot.memoryMb ?? readProcessRssMb(bot.pid) ?? 0
            bot.memoryMb = rss
            if (!heaviest || rss > (heaviest.memoryMb ?? 0)) heaviest = bot
        }
    }
    if (!heaviest) return false
    return await restartGatewayPythonBot(heaviest.enterpriseId, heaviest.moduleId, reason)
}

export function startBotHotReloadWatcher() {
    if (hotReloadStarted) return
    hotReloadStarted = true

    setInterval(async () => {
        if (!isBotLeader()) return
        for (const [key, bot] of activeBots.entries()) {
            if (bot.manuallyStopped || bot.status === 'starting' || startingLocks.has(key)) continue
            try {
                const tenantDb = await getTenantDb(bot.enterpriseId)
                const meta: any = await tenantDb.collection('modules').findOne(
                    {_id: new ObjectId(bot.moduleId), isActive: {$ne: false}},
                    {projection: {updatedAt: 1}}
                )
                if (!meta) continue

                const updatedTs = meta.updatedAt ? new Date(meta.updatedAt).getTime() : 0
                const prevTs = moduleUpdatedAtCache.get(key)
                if (prevTs !== undefined && updatedTs > 0 && updatedTs === prevTs) continue
                if (updatedTs > 0) moduleUpdatedAtCache.set(key, updatedTs)

                const fresh = await loadModuleBundleFromDb(bot.enterpriseId, bot.moduleId)
                if (!fresh) continue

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
                        message: `Обнаружено обновление модуля «${fresh.name}» — горячий перезапуск...`,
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
    if (!isBotLeader()) return
    try {
        await ensureGatewayBotsAlive(true)
        startBotHotReloadWatcher()
    } catch (err: any) {
        gwLog('ERROR', 'Gateway', `Ошибка первичной инициализации ботов: ${err?.message || err}`)
    }
}

export async function ensureGatewayBotsAlive(force = false): Promise<{ checked: number; revived: number }> {
    if (!isBotLeader()) return {checked: 0, revived: 0}
    if (aliveCheckInFlight) return aliveCheckInFlight
    if (!force && Date.now() - lastAliveCheckAt < 60_000) {
        return {checked: activeBots.size, revived: 0}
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
                published
                    .filter(ep => ep.enterpriseId && ep.moduleId)
                    .map(ep => botKey(ep.enterpriseId, String(ep.moduleId)))
            )

            for (const bot of [...activeBots.values()]) {
                if (!publishedKeys.has(bot.key) && !startingLocks.has(bot.key)) {
                    // Дополнительная проверка в molo_endpoints предприятия перед остановкой
                    let stillEnabledInTenant = false
                    try {
                        const tenantDb = await getTenantDb(bot.enterpriseId)
                        const tenantEp = await tenantDb.collection('molo_endpoints').findOne({
                            moduleId: bot.moduleId,
                            enabled: {$ne: false},
                            connectPublished: true,
                        })
                        stillEnabledInTenant = Boolean(tenantEp)
                    } catch {
                        stillEnabledInTenant = true
                    }
                    if (stillEnabledInTenant) continue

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
                if (!isBotLeader()) break
                if (!ep.enterpriseId || !ep.moduleId || (ep.format && ep.format !== 'py')) continue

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
                    existing?.lastError === 'no_entry' ||
                    existing?.lastError === 'system_exit'
                ) {
                    continue
                }

                const fullEp = await endpointsCol.findOne({enterpriseId: ep.enterpriseId, slug: ep.slug, enabled: true})
                const fresh = await loadModuleBundleFromDb(ep.enterpriseId, String(ep.moduleId))
                const bundle = mergeBundleWithVendor(fresh, fullEp?.moduleBundle)
                if (!bundle || bundle.format !== 'py') continue
                if (!(ep.isBot || fullEp?.isBot || isBotPythonCode(bundle.code, bundle.files))) continue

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
    if (keepAliveStarted) return
    keepAliveStarted = true

    const cleanUrl = (publicUrl || '').trim().replace(/\/+$/, '')

    setInterval(async () => {
        await ensureGatewayBotsAlive()
        if (!cleanUrl) return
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
    }, 4 * 60 * 1000).unref()
}