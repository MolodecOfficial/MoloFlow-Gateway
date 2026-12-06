// src/plugins/leader.ts
// Управление лидерством (standalone по умолчанию или опциональный кластерный лиз через MongoDB).
import os from 'node:os'
import crypto from 'node:crypto'
import type {Collection} from 'mongodb'
import {env} from '../config/env.js'
import {connectDatabase} from '../database/mongo.js'
import {getInstanceLabel, gwLog} from './logger.js'

export const INSTANCE_ID = `${os.hostname()}_${process.pid}_${crypto.randomUUID().slice(0, 6)}`

const LEASE_ID = 'bots'
const LEASE_TTL_MS = env.GATEWAY_LEASE_TTL_SEC * 1000
const LEASE_TICK_MS = Math.max(15_000, Math.floor(LEASE_TTL_MS / 3))

export interface LeaseDoc {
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

export interface ClusterCallbacks {
    onBecomeLeader: (reason: string) => Promise<void>
    onStepDown: (reason: string) => Promise<void>
    onLeaderRenewed: () => void
    isShuttingDown: () => boolean
}

let botLeader = false
let leaseTickRunning = false
let leaseLocalExpiresAt = 0

export function isBotLeader(): boolean {
    return botLeader
}

export function setBotLeader(value: boolean) {
    botLeader = value
    if (!value) leaseLocalExpiresAt = 0
}

async function leaseCol(): Promise<Collection<LeaseDoc>> {
    const db = await connectDatabase()
    return db.collection<LeaseDoc>('gateway_leader')
}

export async function getClusterLeaseDoc(): Promise<LeaseDoc | null> {
    if (!env.GATEWAY_CLUSTER_MODE) return null
    try {
        return await (await leaseCol()).findOne({_id: LEASE_ID})
    } catch {
        return null
    }
}

export async function releaseLease() {
    if (!env.GATEWAY_CLUSTER_MODE) return
    try {
        await (await leaseCol()).updateOne(
            {_id: LEASE_ID, holder: INSTANCE_ID},
            {$set: {holder: null, expiresAt: new Date(0), handoverTo: null}}
        )
    } catch {
        // ignore
    }
}

export async function clusterLeaseTick(callbacks: ClusterCallbacks) {
    if (leaseTickRunning || callbacks.isShuttingDown()) return
    leaseTickRunning = true
    const now = Date.now()

    try {
        if (!env.GATEWAY_BOTS_ENABLED) {
            await callbacks.onStepDown('GATEWAY_BOTS_ENABLED=false')
            return
        }

        const col = await leaseCol()
        const expiresAt = new Date(now + LEASE_TTL_MS)
        const holderInfo = {
            holder: INSTANCE_ID,
            holderName: getInstanceLabel(),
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
                await callbacks.onStepDown('лиз перехвачен другим сервером')
                return
            }
            leaseLocalExpiresAt = expiresAt.getTime()

            if (
                renewed.handoverTo &&
                renewed.handoverTo !== INSTANCE_ID &&
                (renewed.handoverPriority ?? 0) > env.GATEWAY_PRIORITY
            ) {
                await callbacks.onStepDown(`передача серверу с приоритетом ${renewed.handoverPriority}`)
                await releaseLease()
                return
            }

            callbacks.onLeaderRenewed()
            return
        }

        try {
            const acquired = await col.findOneAndUpdate(
                {
                    _id: LEASE_ID,
                    $or: [{holder: null}, {holder: INSTANCE_ID}, {expiresAt: {$lt: new Date(now)}}],
                },
                {$set: {...holderInfo, acquiredAt: new Date(now), handoverTo: null}},
                {upsert: true, returnDocument: 'after'}
            )
            if (acquired?.holder === INSTANCE_ID) {
                leaseLocalExpiresAt = expiresAt.getTime()
                await callbacks.onBecomeLeader('свободный лиз или основной сервер недоступен')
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
            await callbacks.onStepDown('потеря связи с БД дольше TTL лиза')
        }
    } finally {
        leaseTickRunning = false
    }
}

export async function startClusterLeaseLoop(callbacks: ClusterCallbacks) {
    await clusterLeaseTick(callbacks)
    setInterval(() => void clusterLeaseTick(callbacks), LEASE_TICK_MS).unref()
}
