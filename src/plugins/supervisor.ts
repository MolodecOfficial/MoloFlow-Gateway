// src/plugins/supervisor.ts
// Внутренний супервизор MoloFlow Gateway:
//  - Проверяет живые задачи/процессы ботов в памяти каждые 20с (0 запросов в БД).
//  - Определяет реальный лимит RAM контейнера (cgroup v1/v2).
//  - Для Pyodide НЕ убивает и НЕ пересоздаёт WASM-инстанс (чистит память на месте через trimPyodideMemory).
//  - Для нативного Python при нехватке RAM перезапускает самый тяжёлый процесс бота.
import nodeFs from 'node:fs'
import {env} from '../config/env.js'
import {getClusterLeaseDoc, INSTANCE_ID, isBotLeader, releaseLease, setBotLeader, startClusterLeaseLoop} from './leader.js'
import {getInstanceLabel, getRecentDbEvents, getRecentGatewayLogs, gwEvent, gwLog} from './logger.js'
import {
    ensureGatewayJsBotsAlive,
    getAllGatewayJsBotsDetails,
    getAllGatewayJsBotsSummary,
    initGatewayJsBots,
    stopAllGatewayJsBots,
} from './jsBotManager.js'
import {
    checkActiveBotsInMemory,
    ensureGatewayBotsAlive,
    getAllGatewayBotsDetails,
    getAllGatewayBotsSummary,
    initGatewayPythonBots,
    restartHeaviestNativeBot,
    stopAllGatewayBots,
    trimPyodideMemory,
} from './pythonManager.js'

const WATCHDOG_TICK_MS = 20_000
const MEMORY_RELIEF_COOLDOWN_MS = 180_000

let detectedCgroupLimitMb: number | null | undefined = undefined
let watchdogRunning = false
let lastMemoryReliefAt = 0
let criticalMemoryStrikes = 0
let shuttingDown = false
let started = false
let closeHttpServer: (() => Promise<void>) | null = null

const mb = (bytes: number) => Math.round(bytes / 1024 / 1024)

export function detectContainerMemoryLimitMb(): number | null {
    if (detectedCgroupLimitMb !== undefined) return detectedCgroupLimitMb
    if (process.platform !== 'linux') {
        detectedCgroupLimitMb = null
        return null
    }

    for (const file of ['/sys/fs/cgroup/memory.max', '/sys/fs/cgroup/memory/memory.limit_in_bytes']) {
        try {
            const raw = nodeFs.readFileSync(file, 'utf8').trim()
            if (!raw || raw === 'max') continue
            const bytes = Number(raw)
            if (Number.isFinite(bytes) && bytes > 0 && bytes < 64 * 1024 * 1024 * 1024) {
                detectedCgroupLimitMb = mb(bytes)
                return detectedCgroupLimitMb
            }
        } catch {
            // ignore
        }
    }

    detectedCgroupLimitMb = null
    return null
}

export function getEffectiveMemoryLimitMb(): number {
    return env.GATEWAY_MEMORY_LIMIT_MB > 0
        ? env.GATEWAY_MEMORY_LIMIT_MB
        : (detectContainerMemoryLimitMb() ?? 0)
}

export function getMemorySnapshot(childrenRssMb = 0) {
    const m = process.memoryUsage()
    const nodeRssMb = mb(m.rss)
    const limitMb = getEffectiveMemoryLimitMb()
    const totalRssMb = nodeRssMb + childrenRssMb
    return {
        nodeRssMb,
        childrenRssMb,
        totalRssMb,
        heapUsedMb: mb(m.heapUsed),
        heapTotalMb: mb(m.heapTotal),
        limitMb: limitMb || null,
        usagePercent: limitMb > 0 ? Math.round((totalRssMb / limitMb) * 100) : null,
    }
}

async function watchdogTick() {
    if (watchdogRunning || shuttingDown) return
    watchdogRunning = true

    try {
        const {childrenRssMb, usesPyodide} = await checkActiveBotsInMemory()
        const mem = getMemorySnapshot(childrenRssMb)
        const limitMb = mem.limitMb
        if (!limitMb || limitMb <= 0) return

        // Pyodide на 512 МБ занимает ~88-90% штатно — тревогу бьём только от 94%, а не от 82%
        const warnRatio = usesPyodide ? 0.94 : 0.85
        const critRatio = usesPyodide ? 0.97 : 0.92
        const ratio = mem.totalRssMb / limitMb

        if (ratio < warnRatio) {
            criticalMemoryStrikes = 0
            return
        }

        const now = Date.now()
        if (now - lastMemoryReliefAt >= MEMORY_RELIEF_COOLDOWN_MS) {
            lastMemoryReliefAt = now

            if (usesPyodide) {
                // Чистим Python GC + V8 GC + временные архивы НА МЕСТЕ без перезапуска бота
                await trimPyodideMemory()
                const after = getMemorySnapshot(childrenRssMb)
                if (after.limitMb && after.totalRssMb / after.limitMb >= warnRatio) {
                    gwEvent({
                        level: 'WARN',
                        scope: 'Gateway',
                        event: 'memory_high',
                        message: `Высокая память Pyodide после GC: ${after.totalRssMb}/${limitMb} MB (${after.usagePercent}%)`,
                        meta: after,
                        alert: true,
                    })
                }
                return
            }

            ;(globalThis as any).gc?.()
            const restartedBot = await restartHeaviestNativeBot(
                `общая память контейнера ${mem.totalRssMb} MB из ${limitMb} MB (${mem.usagePercent}%)`
            )
            if (!restartedBot) {
                gwEvent({
                    level: 'WARN',
                    scope: 'Gateway',
                    event: 'memory_high',
                    message: `Высокое потребление памяти: ${mem.totalRssMb} MB из ${limitMb} MB (${mem.usagePercent}%)`,
                    meta: mem,
                    alert: true,
                })
            }
            return
        }

        if (ratio >= critRatio) {
            criticalMemoryStrikes++
            if (criticalMemoryStrikes >= 2 && env.GATEWAY_EXIT_ON_MEMORY) {
                gwEvent({
                    level: 'ERROR',
                    scope: 'Gateway',
                    event: 'memory_restart',
                    message: `Критическая память ${mem.totalRssMb}/${limitMb} MB — плановый перезапуск процесса`,
                    meta: mem,
                    alert: true,
                })
                void gracefulShutdown('memory_limit', 1)
            }
        } else {
            criticalMemoryStrikes = 0
        }
    } catch (err: any) {
        gwLog('ERROR', 'Gateway', `Ошибка внутреннего сторожа: ${err?.message || err}`)
    } finally {
        watchdogRunning = false
    }
}

export async function gracefulShutdown(reason: string, code = 0) {
    if (shuttingDown) return
    shuttingDown = true

    const hardExit = setTimeout(() => process.exit(code), 8_000)
    hardExit.unref()

    try {
        gwEvent({
            level: code === 0 ? 'WARN' : 'ERROR',
            scope: 'Gateway',
            event: 'gateway_stop',
            message: `Остановка шлюза (${reason}), аптайм ${Math.floor(process.uptime())}с`,
            alert: true,
        })

        if (isBotLeader()) {
            setBotLeader(false)
            await Promise.all([stopAllGatewayBots(reason), stopAllGatewayJsBots(reason)])
            await releaseLease()
        }
        await closeHttpServer?.().catch(() => {})
        await new Promise(r => setTimeout(r, 250))
    } finally {
        process.exit(code)
    }
}

export function getCombinedBotsSummary() {
    const py = getAllGatewayBotsSummary()
    const js = getAllGatewayJsBotsSummary()
    return {
        total: py.total + js.total,
        running: py.running + js.running,
        starting: py.starting + js.starting,
        errored: py.errored + js.errored,
        childrenRssMb: py.childrenRssMb + js.childrenRssMb,
        items: [...py.items, ...js.items],
    }
}

export function getSupervisorInfo() {
    const botsSummary = getCombinedBotsSummary()
    return {
        instanceId: INSTANCE_ID,
        name: getInstanceLabel(),
        clusterMode: env.GATEWAY_CLUSTER_MODE,
        role: isBotLeader() ? 'leader' : 'standby',
        botsEnabled: env.GATEWAY_BOTS_ENABLED,
        memory: getMemorySnapshot(botsSummary.childrenRssMb),
    }
}

export async function getDiagnosticsReport() {
    const botsSummary = getCombinedBotsSummary()
    const [events, lease] = await Promise.all([
        getRecentDbEvents(40),
        getClusterLeaseDoc(),
    ])

    return {
        gateway: {
            instanceId: INSTANCE_ID,
            name: getInstanceLabel(),
            uptimeSeconds: Math.floor(process.uptime()),
            node: process.version,
            platform: `${process.platform}/${process.arch}`,
            clusterMode: env.GATEWAY_CLUSTER_MODE,
            role: isBotLeader() ? 'leader' : 'standby',
            memory: getMemorySnapshot(botsSummary.childrenRssMb),
        },
        ...(env.GATEWAY_CLUSTER_MODE ? {clusterLease: lease} : {}),
        bots: [...getAllGatewayBotsDetails(true), ...getAllGatewayJsBotsDetails(true)],
        recentEvents: events,
        recentConsoleLogs: getRecentGatewayLogs(80),
    }
}

export async function startSupervisor(opts: { closeServer?: () => Promise<void> } = {}) {
    if (started) return
    started = true
    closeHttpServer = opts.closeServer || null

    for (const signal of ['SIGTERM', 'SIGINT', 'SIGHUP'] as const) {
        process.on(signal, () => {
            void gracefulShutdown(`сигнал ${signal} от хостинга/системы`, 0)
        })
    }

    const limitMb = getEffectiveMemoryLimitMb()
    const limitLabel = limitMb > 0
        ? `${limitMb} MB (${env.GATEWAY_MEMORY_LIMIT_MB > 0 ? 'из .env' : 'авто из cgroup'})`
        : 'без лимита контейнера'

    gwEvent({
        level: 'INFO',
        scope: 'Gateway',
        event: 'gateway_start',
        message: `Шлюз запущен (порт ${env.PORT}, режим: ${env.GATEWAY_CLUSTER_MODE ? 'cluster' : 'standalone'}, лимит памяти: ${limitLabel})`,
        meta: {port: env.PORT, clusterMode: env.GATEWAY_CLUSTER_MODE, limitMb: limitMb || null},
        alert: true,
    })

    if (!env.GATEWAY_BOTS_ENABLED) {
        gwLog('INFO', 'Gateway', 'Запуск ботов отключён (GATEWAY_BOTS_ENABLED=false)')
        return
    }

    if (env.GATEWAY_CLUSTER_MODE) {
        await startClusterLeaseLoop({
            isShuttingDown: () => shuttingDown,
            onLeaderRenewed: () => {
                void ensureGatewayBotsAlive()
                void ensureGatewayJsBotsAlive()
            },
            onBecomeLeader: async (reason) => {
                if (isBotLeader()) return
                setBotLeader(true)
                gwEvent({
                    level: 'INFO',
                    scope: 'Gateway',
                    event: 'leader_acquired',
                    message: `Сервер принял роль ведущего (${reason}) — запускаю ботов`,
                    alert: true,
                })
                await Promise.all([initGatewayPythonBots(), initGatewayJsBots()])
            },
            onStepDown: async (reason) => {
                if (!isBotLeader()) return
                setBotLeader(false)
                const [pyStopped, jsStopped] = await Promise.all([
                    stopAllGatewayBots(`передача роли: ${reason}`),
                    stopAllGatewayJsBots(`передача роли: ${reason}`),
                ])
                const stopped = pyStopped + jsStopped
                gwEvent({
                    level: 'WARN',
                    scope: 'Gateway',
                    event: 'leader_lost',
                    message: `Роль ведущего передана (${reason}), остановлено ботов: ${stopped}`,
                    alert: true,
                })
            },
        })
    } else {
        setBotLeader(true)
        void Promise.all([initGatewayPythonBots(), initGatewayJsBots()])
        setInterval(() => {
            void ensureGatewayBotsAlive()
            void ensureGatewayJsBotsAlive()
        }, 60_000).unref()
    }

    setInterval(() => void watchdogTick(), WATCHDOG_TICK_MS).unref()
}
