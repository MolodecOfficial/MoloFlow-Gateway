// src/plugins/logger.ts
//
// Единый логгер MoloFlow Gateway:
//  - Читаемый вывод в консоль хостинга с временем, уровнем и источником ([Gateway], [Bot:slug]).
//  - Кольцевой буфер последних записей в памяти для быстрой диагностики по /health/diagnostics.
//  - Запись в MongoDB (gateway_events) ТОЛЬКО значимых событий жизненного цикла
//    (старт/стоп шлюза, падение/автоподъём бота, превышение памяти) с защитой от спама и автоочисткой (TTL 7 дней).
//  - Опциональные уведомления в Telegram с антифлудом.
import os from 'node:os'
import {env} from '../config/env.js'
import {connectDatabase} from '../database/mongo.js'
import {INSTANCE_ID} from './leader.js'

export type LogLevel = 'INFO' | 'WARN' | 'ERROR'

export interface GatewayLogEntry {
    at: string
    level: LogLevel
    scope: string
    event?: string
    message: string
    meta?: Record<string, unknown>
}

const INSTANCE_NAME = env.GATEWAY_INSTANCE_NAME || os.hostname()
const RING_LIMIT = 250
const recentLogs: GatewayLogEntry[] = []

// Антиспам для записи событий в БД: не чаще 1 одинакового ключа в 15с и не более 12 записей в минуту суммарно
const dbKeyLastAt = new Map<string, number>()
const dbWriteTimestamps: number[] = []
let dbIndexReady = false

// Антиспам для Telegram-алертов
const alertKeyLastAt = new Map<string, number>()

function formatTime(date = new Date()): string {
    const pad = (n: number) => String(n).padStart(2, '0')
    return (
        `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())} ` +
        `${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())}`
    )
}

function maskSecrets(text: string): string {
    return text.replace(/\/bot\d+:[A-Za-z0-9_-]+/g, '/bot***')
}

export function getInstanceLabel(): string {
    return INSTANCE_NAME
}

export function getRecentGatewayLogs(limit = 100): GatewayLogEntry[] {
    return recentLogs.slice(-Math.max(1, Math.min(limit, RING_LIMIT)))
}

/** Обычный лог в консоль + кольцевой буфер в RAM (БЕЗ записи в БД). */
export function gwLog(
    level: LogLevel,
    scope: string,
    rawMessage: string,
    meta?: Record<string, unknown>
): string {
    const now = new Date()
    const clean = maskSecrets(String(rawMessage || '').trimEnd())
    if (!clean) return ''

    const ts = formatTime(now)
    const formatted = `${ts} [${level}] [${scope}] ${clean}`

    if (level === 'ERROR') {
        console.error(formatted)
    } else if (level === 'WARN') {
        console.warn(formatted)
    } else {
        console.log(formatted)
    }

    recentLogs.push({
        at: now.toISOString(),
        level,
        scope,
        message: clean,
        ...(meta ? {meta} : {}),
    })
    if (recentLogs.length > RING_LIMIT) {
        recentLogs.shift()
    }

    return formatted
}

async function ensureEventsIndexes() {
    if (dbIndexReady) return
    dbIndexReady = true
    try {
        const db = await connectDatabase()
        const col = db.collection('gateway_events')
        await col.createIndex({at: 1}, {expireAfterSeconds: 7 * 24 * 3600})
    } catch {
        dbIndexReady = false
    }
}

function canWriteDbEvent(dedupKey: string): boolean {
    if (!env.GATEWAY_DB_EVENT_LOGS) return false
    const now = Date.now()

    while (dbWriteTimestamps.length > 0 && now - dbWriteTimestamps[0] > 60_000) {
        dbWriteTimestamps.shift()
    }
    if (dbWriteTimestamps.length >= 12) {
        return false
    }

    const prev = dbKeyLastAt.get(dedupKey) || 0
    if (now - prev < 15_000) {
        return false
    }

    dbKeyLastAt.set(dedupKey, now)
    dbWriteTimestamps.push(now)
    if (dbKeyLastAt.size > 200) {
        const cutoff = now - 60_000
        for (const [k, t] of dbKeyLastAt) {
            if (t < cutoff) dbKeyLastAt.delete(k)
        }
    }
    return true
}

/**
 * Значимое событие жизненного цикла (старт/стоп шлюза, падение/автоподъём бота, лимит памяти).
 * Пишется в консоль, в буфер RAM и (с защитой от спама) одной компактной записью в gateway_events.
 */
export function gwEvent(params: {
    level: LogLevel
    scope: string
    event: string
    message: string
    meta?: Record<string, unknown>
    alert?: boolean
}) {
    const {level, scope, event, message, meta, alert} = params
    gwLog(level, scope, message, {...meta, event})

    const dedupKey = `${scope}:${event}`
    if (canWriteDbEvent(dedupKey)) {
        void (async () => {
            try {
                await ensureEventsIndexes()
                const db = await connectDatabase()
                await db.collection('gateway_events').insertOne({
                    at: new Date(),
                    instanceId: INSTANCE_ID,
                    instance: INSTANCE_NAME,
                    level,
                    scope,
                    event,
                    message: maskSecrets(message).slice(0, 1500),
                    ...(meta ? {meta} : {}),
                })
            } catch {
                // Ошибка записи лога никогда не должна ронять шлюз
            }
        })()
    }

    if (alert) {
        void sendTelegramAlert(dedupKey, `[${scope}] ${message}`)
    }
}

export async function getRecentDbEvents(limit = 30) {
    try {
        const db = await connectDatabase()
        return await db
            .collection('gateway_events')
            .find({}, {projection: {_id: 0}})
            .sort({at: -1})
            .limit(Math.max(1, Math.min(limit, 100)))
            .toArray()
    } catch {
        return []
    }
}

export async function sendTelegramAlert(dedupKey: string, text: string, cooldownMs = 60_000) {
    if (!env.GATEWAY_ALERT_TG_TOKEN || !env.GATEWAY_ALERT_TG_CHAT) {
        return
    }
    const now = Date.now()
    const prev = alertKeyLastAt.get(dedupKey) || 0
    if (now - prev < cooldownMs) {
        return
    }
    alertKeyLastAt.set(dedupKey, now)

    try {
        const base = env.GATEWAY_ALERT_TG_API_BASE.replace(/\/+$/, '')
        await fetch(`${base}/bot${env.GATEWAY_ALERT_TG_TOKEN}/sendMessage`, {
            method: 'POST',
            headers: {'Content-Type': 'application/json'},
            body: JSON.stringify({
                chat_id: env.GATEWAY_ALERT_TG_CHAT,
                text: `🛰 MoloFlow Gateway [${INSTANCE_NAME}]\n${maskSecrets(text)}`,
                disable_web_page_preview: true,
            }),
            signal: AbortSignal.timeout(8_000),
        })
    } catch (err: any) {
        console.warn(`[Gateway] Не удалось отправить Telegram-алерт: ${err?.message || err}`)
    }
}
