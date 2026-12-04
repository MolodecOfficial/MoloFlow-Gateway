// src/plugins/supervisor.ts
//
// Здравый внутренний супервизор MoloFlow Gateway (БЕЗ периодического спама в БД):
//  1. Сторож ботов в памяти (каждые 20с, 0 запросов к БД): проверяет процессы Python и задачи Pyodide,
//     мгновенно поднимает упавших ботов и следит за памятью каждого бота.
//  2. Автоопределение реального лимита RAM контейнера (cgroup v1/v2 на Linux-хостингах вроде Enzonic/Docker)
//     и мягкий сброс памяти (перезапуск раздувшегося бота или пересоздание Pyodide) до прихода OOM-killer.
//  3. По умолчанию — одиночный режим (0 фоновых запросов лидерства в MongoDB).
//     При GATEWAY_CLUSTER_MODE=true — автоматический перехват ботов резервным хостингом через лиз.
import nodeFs from 'node:fs'
import os from 'node:os'
import type {Collection} from 'mongodb'
import {env} from '../config/env.js'
import {connectDatabase} from '../database/mongo.js'
import {INSTANCE_ID, isBotLeader, setBotLeader} from './leader.js'
import {getInstanceLabel, getRecentDbEvents, getRecentGatewayLogs, gwEvent, gwLog} from './logger.js'
import {
    checkActiveBotsInMemory,
    ensureGatewayBotsAlive,
    getAllGatewayBotsDetails,
    getAllGatewayBotsSummary,
    initGatewayPythonBots,
    recyclePyodideRuntime,
    restartHeaviestNativeBot,
    startBotHotReloadWatcher,
    stopAllGatewayBots,
} from './pythonManager.js'

const WATCHDOG_TICK_MS = 20_000
const LEASE_ID = 'bots'
const LEASE_TTL_MS = env.GATEWAY_LEASE_TTL_SEC * 1000
const LEASE_TICK_MS = Math.max(15_000, Math.floor(LEASE_TTL_MS / 3))
const MEMORY_RELIEF_COOLDOWN_MS = 120_000

interface LeaseDoc {
    _id: string
    holder: string | null
    holderName?: string
    priority?: number
    expiresAt: Date
    renewedAt?: Date
    acquiredAt?: Date
    handoverTo?: string | null
    handoverPriority?: number
}

let detectedCgroupLimitMb: number | null | undefined = undefined
let watchdogRunning = false
let leaseTickRunning = false
let leaseLocalExpiresAt = 0
let lastMemoryReliefAt = 0
let criticalMemoryStrikes = 0
let shuttingDown = false
let started = false
let closeHttpServer: (() => Promise<void>) | null = null

function mb(bytes: number): number {
    return Math.round(bytes / 1024 / 1024)
}

/**
 * Автоопределение реального лимита памяти контейнера на Linux (Docker / Enzonic / Render / Railway).
 * os.totalmem() внутри контейнера показывает память всей физической ноды (64–128 ГБ), а не лимит тарифа!
 */
export function detectContainerMemoryLimitMb(): number | null {
    if (detectedCgroupLimitMb !== undefined) {
        return detectedCgroupLimitMb
    }
    if (process.platform !== 'linux') {
        detectedCgroupLimitMb = null
        return null
    }

    const candidates = [
        '/sys/fs/cgroup/memory.max', // cgroup v2
        '/sys/fs/cgroup/memory/memory.limit_in_bytes', // cgroup v1
    ]

    for (const file of candidates) {
        try {
            const raw = nodeFs.readFileSync(file, 'utf8').trim()
            if (!raw || raw === 'max') continue
            const bytes = Number(raw)
            // Игнорируем «бесконечные» значения (> 64 ГБ обычно означает отсутствие лимита cgroup)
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
    if (env.GATEWAY_MEMORY_LIMIT_MB > 0) {
        return env.GATEWAY_MEMORY_LIMIT_MB
    }
    return detectContainerMemoryLimitMb() ?? 0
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

// ─────────────────────────── in-memory watchdog (0 DB spam!) ───────────────────────────

async function watchdogTick() {
    if (watchdogRunning || shuttingDown) {
        return
    }
    watchdogRunning = true

    try {
        const {childrenRssMb, usesPyodide} = await checkActiveBotsInMemory()
        const mem = getMemorySnapshot(childrenRssMb)
        const limitMb = mem.limitMb

        if (!limitMb || limitMb <= 0) {
            return
        }

        const ratio = mem.totalRssMb / limitMb
        if (ratio < 0.82) {
            criticalMemoryStrikes = 0
            return
        }

        const now = Date.now()
        // Ступень 1 (≥82%): мягко сбрасываем память внутри процесса (перезапуск тяжёлого бота или Pyodide)
        if (now - lastMemoryReliefAt >= MEMORY_RELIEF_COOLDOWN_MS) {
            lastMemoryReliefAt = now
            ;(globalThis as any).gc?.()

            if (usesPyodide) {
                await recyclePyodideRuntime(`занято ${mem.totalRssMb} MB из ${limitMb} MB (${mem.usagePercent}%)`)
                return
            }

            const restartedBot = await restartHeaviestNativeBot(
                `общая память контейнера ${mem.totalRssMb} MB из ${limitMb} MB (${mem.usagePercent}%)`
            )
            if (restartedBot) {
                return
            }

            gwEvent({
                level: 'WARN',
                scope: 'Gateway',
                event: 'memory_high',
                message: `Высокое потребление памяти: ${mem.totalRssMb} MB из ${limitMb} MB (${mem.usagePercent}%)`,
                meta: mem,
                alert: true,
            })
        }

        // Ступень 2 (≥92% два тика подряд, только если явно разрешён выход под внешний рестарт Docker/PM2)
        if (ratio >= 0.92) {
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

// ─────────────────────────── optional multi-host cluster lease ───────────────────────────

async function leaseCol(): Promise<Collection<LeaseDoc>> {
    const db = await connectDatabase()
    return db.collection<LeaseDoc>('gateway_leader')
}

async function becomeLeader(reason: string) {
    if (isBotLeader()) return
    setBotLeader(true)
    gwEvent({
        level: 'INFO',
        scope: 'Gateway',
        event: 'leader_acquired',
        message: `Сервер принял роль ведущего (${reason}) — запускаю ботов`,
        alert: env.GATEWAY_CLUSTER_MODE,
    })
    await initGatewayPythonBots()
}

async function stepDown(reason: string) {
    if (!isBotLeader()) return
    setBotLeader(false)
    leaseLocalExpiresAt = 0
    const stopped = await stopAllGatewayBots(`передача роли: ${reason}`)
    gwEvent({
        level: 'WARN',
        scope: 'Gateway',
        event: 'leader_lost',
        message: `Роль ведущего передана (${reason}), остановлено ботов: ${stopped}`,
        alert: env.GATEWAY_CLUSTER_MODE,
    })
}

async function releaseLease() {
    if (!env.GATEWAY_CLUSTER_MODE) return
    try {
        const col = await leaseCol()
        await col.updateOne(
            {_id: LEASE_ID, holder: INSTANCE_ID},
            {$set: {holder: null, expiresAt: new Date(0), handoverTo: null}}
        )
    } catch {
        // ignore
    }
}

async function clusterLeaseTick() {
    if (leaseTickRunning || shuttingDown) return
    leaseTickRunning = true
    const now = Date.now()
    const instanceName = getInstanceLabel()

    try {
        if (!env.GATEWAY_BOTS_ENABLED) {
            await stepDown('GATEWAY_BOTS_ENABLED=false')
            return
        }

        const col = await leaseCol()
        const expiresAt = new Date(now + LEASE_TTL_MS)
        const holderInfo = {
            holder: INSTANCE_ID,
            holderName: instanceName,
            priority: env.GATEWAY_PRIORITY,
            expiresAt,
            renewedAt: new Date(now),
        }

        if (isBotLeader()) {
            const renewed = await col.findOneAndUpdate(
                {_id: LEASE_ID, holder: INSTANCE_ID},
                {$set: holderInfo},
                {returnDocument: 'after'}
            )
            if (!renewed) {
                await stepDown('лиз перехвачен другим сервером')
                return
            }
            leaseLocalExpiresAt = expiresAt.getTime()

            if (
                renewed.handoverTo &&
                renewed.handoverTo !== INSTANCE_ID &&
                (renewed.handoverPriority ?? 0) > env.GATEWAY_PRIORITY
            ) {
                await stepDown(`передача серверу с приоритетом ${renewed.handoverPriority}`)
                await releaseLease()
                return
            }

            void ensureGatewayBotsAlive()
            return
        }

        try {
            const acquired = await col.findOneAndUpdate(
                {
                    _id: LEASE_ID,
                    $or: [
                        {holder: null},
                        {holder: INSTANCE_ID},
                        {expiresAt: {$lt: new Date(now)}},
                    ],
                },
                {$set: {...holderInfo, acquiredAt: new Date(now), handoverTo: null}},
                {upsert: true, returnDocument: 'after'}
            )
            if (acquired?.holder === INSTANCE_ID) {
                leaseLocalExpiresAt = expiresAt.getTime()
                await becomeLeader('свободный лиз или основной сервер недоступен')
            }
        } catch (err: any) {
            if (err?.code !== 11000) throw err
            const current = await col.findOne({_id: LEASE_ID})
            if (
                current?.holder &&
                (current.priority ?? 0) < env.GATEWAY_PRIORITY &&
                current.handoverTo !== INSTANCE_ID
            ) {
                await col.updateOne(
                    {_id: LEASE_ID, holder: current.holder},
                    {$set: {handoverTo: INSTANCE_ID, handoverPriority: env.GATEWAY_PRIORITY}}
                )
            }
        }
    } catch (err: any) {
        gwLog('WARN', 'Gateway', `Ошибка проверки кластерного лиза: ${err?.message || err}`)
        if (isBotLeader() && Date.now() > leaseLocalExpiresAt) {
            await stepDown('потеря связи с БД дольше TTL лиза')
        }
    } finally {
        leaseTickRunning = false
    }
}

// ─────────────────────────── lifecycle & diagnostics ───────────────────────────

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
            await stopAllGatewayBots(reason)
            await releaseLease()
        }
        await closeHttpServer?.().catch(() => {
        })
        // Небольшая пауза, чтобы событие остановки успело уйти в БД / Telegram
        await new Promise(r => setTimeout(r, 250))
    } finally {
        process.exit(code)
    }
}

export function getSupervisorInfo() {
    const botsSummary = getAllGatewayBotsSummary()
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
    const botsSummary = getAllGatewayBotsSummary()
    const [events, lease] = await Promise.all([
        getRecentDbEvents(40),
        env.GATEWAY_CLUSTER_MODE
            ? leaseCol().then(c => c.findOne({_id: LEASE_ID})).catch(() => null)
            : Promise.resolve(null),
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
        bots: getAllGatewayBotsDetails(true),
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
        await clusterLeaseTick()
        setInterval(() => void clusterLeaseTick(), LEASE_TICK_MS).unref()
    } else {
        // Штатный одиночный режим: ноль запросов лиза в БД, сразу поднимаем всех ботов
        setBotLeader(true)
        void initGatewayPythonBots()
        // Фоновая сверка с БД раз в 60с (лёгкий запрос без выгрузки кода работающих ботов)
        setInterval(() => void ensureGatewayBotsAlive(), 60_000).unref()
    }

    // Внутренний сторож процессов и памяти в RAM каждые 20с (ноль записей в БД!)
    setInterval(() => void watchdogTick(), WATCHDOG_TICK_MS).unref()
}
