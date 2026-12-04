// src/plugins/supervisor.ts
//
// Супервизор Gateway:
//  1. Лидерство через лиз в MongoDB — ботов запускает ровно один инстанс в кластере.
//     Если лидер умер (хостинг выключил контейнер, OOM, суспенд), резервный инстанс на другом
//     хостинге подхватывает ботов не позже чем через GATEWAY_LEASE_TTL_SEC.
//  2. «Чёрный ящик» — heartbeat каждого инстанса (память, аптайм, события) пишется в Mongo,
//     поэтому даже после жёсткого убийства процесса видно, когда и в каком состоянии он умер.
//  3. Сторож памяти и корректная обработка сигналов (SIGTERM от хостинга логируется).
//  4. Алерты в Telegram (опционально).
import os from 'node:os'
import type {Collection} from 'mongodb'
import {env} from '../config/env.js'
import {connectDatabase} from '../database/mongo.js'
import {INSTANCE_ID, isBotLeader, setBotLeader} from './leader.js'
import {
    ensureGatewayBotsAlive,
    getAllGatewayBotsSummary,
    startBotHotReloadWatcher,
    stopAllGatewayBots,
} from './pythonManager.js'

const LEASE_ID = 'bots'
const LEASE_TTL_MS = env.GATEWAY_LEASE_TTL_SEC * 1000
const LEASE_TICK_MS = Math.max(5_000, Math.floor(LEASE_TTL_MS / 3))
const HEARTBEAT_MS = 30_000
const CONSOLE_HEARTBEAT_EVERY = 10 // каждые 10 heartbeat'ов (~5 мин) — строка в консоль
const INSTANCE_NAME = env.GATEWAY_INSTANCE_NAME || os.hostname()
const STARTED_AT = new Date()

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

interface InstanceEvent {
    at: Date
    type: string
    message: string
}

let leaseLocalExpiresAt = 0
let leaseTickRunning = false
let heartbeatCount = 0
let memoryHighStrikes = 0
let shuttingDown = false
let started = false
let closeHttpServer: (() => Promise<void>) | null = null
const pendingEvents: InstanceEvent[] = []

// ─────────────────────────── helpers ───────────────────────────

function mb(bytes: number) {
    return Math.round(bytes / 1024 / 1024)
}

function memorySnapshot() {
    const m = process.memoryUsage()
    return {
        rssMb: mb(m.rss),
        heapUsedMb: mb(m.heapUsed),
        heapTotalMb: mb(m.heapTotal),
        externalMb: mb(m.external),
        arrayBuffersMb: mb(m.arrayBuffers || 0),
        systemFreeMb: mb(os.freemem()),
        systemTotalMb: mb(os.totalmem()),
    }
}

async function leaseCol(): Promise<Collection<LeaseDoc>> {
    const db = await connectDatabase()
    return db.collection<LeaseDoc>('gateway_leader')
}

async function instancesCol() {
    const db = await connectDatabase()
    return db.collection<any>('gateway_instances')
}

let lastAlertAt = 0

export async function sendAlert(text: string, opts: { force?: boolean } = {}) {
    if (!env.GATEWAY_ALERT_TG_TOKEN || !env.GATEWAY_ALERT_TG_CHAT) {
        return
    }
    if (!opts.force && Date.now() - lastAlertAt < 5_000) {
        return
    }
    lastAlertAt = Date.now()
    try {
        const base = env.GATEWAY_ALERT_TG_API_BASE.replace(/\/+$/, '')
        await fetch(`${base}/bot${env.GATEWAY_ALERT_TG_TOKEN}/sendMessage`, {
            method: 'POST',
            headers: {'Content-Type': 'application/json'},
            body: JSON.stringify({
                chat_id: env.GATEWAY_ALERT_TG_CHAT,
                text: `🛰 MoloFlow Gateway [${INSTANCE_NAME}]\n${text}`,
                disable_web_page_preview: true,
            }),
            signal: AbortSignal.timeout(8_000),
        })
    } catch (err: any) {
        console.warn('[Supervisor] Не удалось отправить алерт:', err?.message || err)
    }
}

/** Записать событие в «чёрный ящик» инстанса (Mongo) + консоль. */
export function recordEvent(type: string, message: string) {
    const event = {at: new Date(), type, message: String(message).slice(0, 2000)}
    console.log(`[Supervisor] ${type}: ${event.message}`)
    pendingEvents.push(event)
    if (pendingEvents.length > 50) {
        pendingEvents.shift()
    }
    void flushHeartbeat().catch(() => {
    })
}

// ─────────────────────────── heartbeat / black box ───────────────────────────

async function flushHeartbeat(extra: Record<string, unknown> = {}) {
    const col = await instancesCol()
    const events = pendingEvents.splice(0, pendingEvents.length)
    const update: any = {
        $set: {
            name: INSTANCE_NAME,
            host: os.hostname(),
            pid: process.pid,
            node: process.version,
            platform: `${process.platform}/${process.arch}`,
            startedAt: STARTED_AT,
            lastSeenAt: new Date(),
            uptimeSec: Math.floor(process.uptime()),
            isLeader: isBotLeader(),
            priority: env.GATEWAY_PRIORITY,
            botsEnabled: env.GATEWAY_BOTS_ENABLED,
            memory: memorySnapshot(),
            bots: getAllGatewayBotsSummary(),
            ...extra,
        },
    }
    if (events.length) {
        update.$push = {events: {$each: events, $slice: -50}}
    }
    try {
        await col.updateOne({_id: INSTANCE_ID}, update, {upsert: true})
    } catch (err) {
        pendingEvents.unshift(...events)
        throw err
    }
}

async function heartbeatTick() {
    heartbeatCount++
    const mem = memorySnapshot()

    if (heartbeatCount % CONSOLE_HEARTBEAT_EVERY === 1) {
        const bots = getAllGatewayBotsSummary()
        console.log(
            `[Gateway Heartbeat] uptime=${Math.floor(process.uptime())}s rss=${mem.rssMb}MB heap=${mem.heapUsedMb}/${mem.heapTotalMb}MB ` +
            `leader=${isBotLeader()} bots=${bots.running}/${bots.total} sysFree=${mem.systemFreeMb}MB`
        )
    }

    checkMemory(mem.rssMb)

    try {
        await flushHeartbeat()
    } catch (err: any) {
        console.warn('[Supervisor] heartbeat в Mongo не записан:', err?.message || err)
    }
}

function checkMemory(rssMb: number) {
    const limit = env.GATEWAY_MEMORY_LIMIT_MB
    if (!limit || limit <= 0) {
        return
    }
    if (rssMb < limit * 0.9) {
        memoryHighStrikes = 0
        return
    }
    memoryHighStrikes++
    if (memoryHighStrikes === 1) {
        recordEvent('memory_high', `RSS ${rssMb}MB из ${limit}MB (>90%). Хостинг может убить процесс по OOM.`)
        void sendAlert(`⚠️ Память на пределе: ${rssMb}MB из ${limit}MB`)
    }
    if (memoryHighStrikes >= 2 && env.GATEWAY_EXIT_ON_MEMORY) {
        recordEvent('memory_restart', `Плановый перезапуск по памяти (RSS ${rssMb}MB)`)
        void gracefulShutdown('memory_limit', 1)
    }
}

/** При старте проверяем, как завершились прошлые запуски — это и есть ответ на «почему он умер». */
async function inspectPreviousRuns() {
    try {
        const col = await instancesCol()
        await col.createIndex({lastSeenAt: 1}, {expireAfterSeconds: 14 * 24 * 3600}).catch(() => {
        })

        const staleBefore = new Date(Date.now() - HEARTBEAT_MS * 3)
        const previous = await col
            .find({name: INSTANCE_NAME, _id: {$ne: INSTANCE_ID}, crashReported: {$ne: true}})
            .sort({lastSeenAt: -1})
            .limit(3)
            .toArray()

        for (const prev of previous) {
            const sameHost = prev.host === os.hostname()
            if (!sameHost && prev.lastSeenAt && prev.lastSeenAt > staleBefore && !prev.exit) {
                continue // возможно, ещё жив (параллельный инстанс с тем же именем на другой машине)
            }
            const lastEvents = (prev.events || []).slice(-5).map((e: any) => `${new Date(e.at).toISOString()} ${e.type}: ${e.message}`)
            const memory = prev.memory ? `RSS ${prev.memory.rssMb}MB, heap ${prev.memory.heapUsedMb}MB` : 'нет данных'
            const verdict = prev.exit
                ? `корректное завершение (${prev.exit.reason}, код ${prev.exit.code})`
                : 'ОБОРВАЛСЯ без корректного завершения (SIGKILL / OOM / суспенд хостинга)'

            const report =
                `Прошлый запуск ${prev._id}: ${verdict}. Последний heartbeat: ${prev.lastSeenAt?.toISOString?.() || '?'}, ` +
                `аптайм ${prev.uptimeSec ?? '?'}с, ${memory}. Последние события:\n${lastEvents.join('\n') || '—'}`

            console.warn(`[Supervisor] ${report}`)
            if (!prev.exit) {
                void sendAlert(`💀 ${report}`, {force: true})
            }
            await col.updateOne({_id: prev._id}, {$set: {crashReported: true}})
        }
    } catch (err: any) {
        console.warn('[Supervisor] Не удалось проанализировать прошлые запуски:', err?.message || err)
    }
}

// ─────────────────────────── leader lease ───────────────────────────

async function becomeLeader(reason: string) {
    if (isBotLeader()) {
        return
    }
    setBotLeader(true)
    recordEvent('leader_acquired', `Инстанс стал лидером (${reason}) — запускаю ботов`)
    void sendAlert(`👑 Стал лидером (${reason}). Боты запускаются здесь.`)
    startBotHotReloadWatcher()
    void ensureGatewayBotsAlive(true).catch(err => console.error('[Supervisor] Ошибка запуска ботов:', err))
}

async function stepDown(reason: string) {
    if (!isBotLeader()) {
        return
    }
    setBotLeader(false)
    leaseLocalExpiresAt = 0
    const stopped = await stopAllGatewayBots(`потеря лидерства: ${reason}`)
    recordEvent('leader_lost', `Лидерство потеряно (${reason}), остановлено ботов: ${stopped}`)
    void sendAlert(`↘️ Лидерство передано (${reason}). Остановлено ботов: ${stopped}`)
}

async function releaseLease() {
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

async function leaseTick() {
    if (leaseTickRunning || shuttingDown) {
        return
    }
    leaseTickRunning = true
    const now = Date.now()

    try {
        if (!env.GATEWAY_BOTS_ENABLED) {
            await stepDown('GATEWAY_BOTS_ENABLED=false')
            return
        }

        const col = await leaseCol()
        const expiresAt = new Date(now + LEASE_TTL_MS)
        const holderInfo = {
            holder: INSTANCE_ID,
            holderName: INSTANCE_NAME,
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
                await stepDown('лиз перехвачен другим инстансом')
                return
            }
            leaseLocalExpiresAt = expiresAt.getTime()

            // Запрошена мягкая передача более приоритетному инстансу
            if (renewed.handoverTo && renewed.handoverTo !== INSTANCE_ID && (renewed.handoverPriority ?? 0) > env.GATEWAY_PRIORITY) {
                await stepDown(`передача инстансу с приоритетом ${renewed.handoverPriority}`)
                await releaseLease()
                return
            }

            // Периодическая сверка: новые / снятые / упавшие боты (внутри — троттлинг 60с)
            void ensureGatewayBotsAlive()
            return
        }

        // ── Не лидер: пробуем захватить свободный или протухший лиз ──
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
                await becomeLeader('лиз свободен или прежний лидер не отвечает')
            }
        } catch (err: any) {
            if (err?.code !== 11000) {
                throw err
            }
            // Лиз держит живой инстанс. Если у нас приоритет выше — просим его передать ботов.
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
                console.log(`[Supervisor] Запрошена передача лидерства от ${current.holderName || current.holder} (приоритет ${current.priority ?? 0} < ${env.GATEWAY_PRIORITY})`)
            }
        }
    } catch (err: any) {
        console.warn('[Supervisor] Ошибка тика лиза:', err?.message || err)
        // Mongo недоступна: держим ботов, пока не истёк собственный лиз, затем уступаем —
        // иначе резервный инстанс тоже запустит бота и получим два экземпляра.
        if (isBotLeader() && Date.now() > leaseLocalExpiresAt) {
            await stepDown('нет связи с MongoDB дольше TTL лиза')
        }
    } finally {
        leaseTickRunning = false
    }
}

// ─────────────────────────── lifecycle ───────────────────────────

export async function gracefulShutdown(reason: string, code = 0) {
    if (shuttingDown) {
        return
    }
    shuttingDown = true
    console.warn(`[Supervisor] Завершение работы: ${reason}`)

    const hardExit = setTimeout(() => process.exit(code), 10_000)
    hardExit.unref()

    try {
        pendingEvents.push({at: new Date(), type: 'shutdown', message: reason})
        if (isBotLeader()) {
            setBotLeader(false)
            await stopAllGatewayBots(reason)
            await releaseLease() // резерв подхватит ботов сразу, не дожидаясь TTL
        }
        await flushHeartbeat({exit: {reason, code, at: new Date()}}).catch(() => {
        })
        await sendAlert(`🛑 Остановка: ${reason}`, {force: true})
        await closeHttpServer?.().catch(() => {
        })
    } finally {
        process.exit(code)
    }
}

export function getSupervisorInfo() {
    return {
        instance: INSTANCE_ID,
        name: INSTANCE_NAME,
        leader: isBotLeader(),
        botsEnabled: env.GATEWAY_BOTS_ENABLED,
        priority: env.GATEWAY_PRIORITY,
        memory: memorySnapshot(),
    }
}

export async function getClusterInfo() {
    const [lease, instances] = await Promise.all([
        leaseCol().then(c => c.findOne({_id: LEASE_ID})),
        instancesCol().then(c => c.find({}).sort({lastSeenAt: -1}).limit(20).toArray()),
    ])
    const aliveAfter = Date.now() - HEARTBEAT_MS * 3
    return {
        lease: lease ? {
            holder: lease.holder,
            holderName: lease.holderName,
            priority: lease.priority,
            expiresAt: lease.expiresAt,
            expired: lease.expiresAt.getTime() < Date.now(),
            handoverTo: lease.handoverTo || null,
        } : null,
        instances: instances.map(i => {
            const alive = !i.exit && !i.crashReported && new Date(i.lastSeenAt).getTime() > aliveAfter
            return {
                id: i._id,
                name: i.name,
                alive,
                isLeader: alive && lease?.holder === i._id,
                priority: i.priority,
                lastSeenAt: i.lastSeenAt,
                uptimeSec: i.uptimeSec,
                memory: i.memory,
                bots: i.bots,
                exit: i.exit || null,
                crashed: Boolean(i.crashReported && !i.exit),
                events: (i.events || []).slice(-10),
            }
        }),
    }
}

export async function startSupervisor(opts: { closeServer?: () => Promise<void> } = {}) {
    if (started) {
        return
    }
    started = true
    closeHttpServer = opts.closeServer || null

    for (const signal of ['SIGTERM', 'SIGINT', 'SIGHUP'] as const) {
        process.on(signal, () => {
            recordEvent('signal', `Получен ${signal} — вероятно, хостинг останавливает/перезапускает контейнер`)
            void gracefulShutdown(signal, 0)
        })
    }
    process.on('exit', (code) => {
        console.warn(`[Supervisor] process exit, code=${code}, uptime=${Math.floor(process.uptime())}s`)
    })

    recordEvent('start', `Старт инстанса ${INSTANCE_ID} (name=${INSTANCE_NAME}, priority=${env.GATEWAY_PRIORITY}, bots=${env.GATEWAY_BOTS_ENABLED})`)
    await inspectPreviousRuns()
    void sendAlert(`🚀 Запущен (${INSTANCE_ID})`)

    await heartbeatTick()
    setInterval(() => void heartbeatTick(), HEARTBEAT_MS).unref()

    await leaseTick()
    setInterval(() => void leaseTick(), LEASE_TICK_MS).unref()
}
