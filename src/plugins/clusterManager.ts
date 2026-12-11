import crypto from 'node:crypto'
import os from 'node:os'
import {env} from '../config/env.js'
import {connectDatabase} from '../database/mongo.js'

export type GatewayRole = 'leader' | 'standby'

interface LeaseDoc {
    _id: string
    instanceId: string
    hostname: string
    priority: number
    acquiredAt: Date
    renewedAt: Date
    expiresAt: Date
}

const LEASE_DOC_ID = 'moloflow_gateway_primary_lease'
const INSTANCE_ID = `gw-${os.hostname().slice(0, 12)}-${process.pid}-${crypto.randomBytes(3).toString('hex')}`

let currentRole: GatewayRole = env.GATEWAY_CLUSTER_MODE === 'single' ? 'leader' : 'standby'
let leaseTimer: ReturnType<typeof setInterval> | null = null
let consecutiveRenewFailures = 0
let lastLeaseError: string | null = null
let onBecomeLeaderCb: (() => Promise<void>) | null = null
let onLoseLeaderCb: (() => Promise<void>) | null = null
let transitionInFlight = false

export function getGatewayInstanceId(): string {
    return INSTANCE_ID
}

export function getGatewayRole(): GatewayRole {
    return currentRole
}

export function isGatewayLeader(): boolean {
    return currentRole === 'leader'
}

export function getClusterState() {
    return {
        mode: env.GATEWAY_CLUSTER_MODE,
        instanceId: INSTANCE_ID,
        role: currentRole,
        priority: env.GATEWAY_PRIORITY,
        leaseTtlSec: env.GATEWAY_LEASE_TTL_SEC,
        consecutiveRenewFailures,
        lastLeaseError,
    }
}

async function tryAcquireOrRenewLease(): Promise<boolean> {
    if (env.GATEWAY_CLUSTER_MODE === 'single') {
        currentRole = 'leader'
        return true
    }

    const db = await connectDatabase()
    const col = db.collection<LeaseDoc>('gateway_cluster_leases')
    const now = new Date()
    const expiresAt = new Date(now.getTime() + env.GATEWAY_LEASE_TTL_SEC * 1000)

    // 1. Продлеваем, если мы уже владелец, ИЛИ перехватываем протухший/менее приоритетный lease
    const updated = await col.findOneAndUpdate(
        {
            _id: LEASE_DOC_ID,
            $or: [
                {instanceId: INSTANCE_ID},
                {expiresAt: {$lte: now}},
                {priority: {$lt: env.GATEWAY_PRIORITY}},
            ],
        },
        {
            $set: {
                instanceId: INSTANCE_ID,
                hostname: os.hostname(),
                priority: env.GATEWAY_PRIORITY,
                renewedAt: now,
                expiresAt,
            },
            $setOnInsert: {
                acquiredAt: now,
            },
        },
        {upsert: false, returnDocument: 'after'}
    )

    if (updated?.instanceId === INSTANCE_ID) {
        return true
    }

    // 2. Если документа lease ещё нет — создаём атомарно
    const existing = await col.findOne({_id: LEASE_DOC_ID})
    if (!existing) {
        try {
            await col.insertOne({
                _id: LEASE_DOC_ID,
                instanceId: INSTANCE_ID,
                hostname: os.hostname(),
                priority: env.GATEWAY_PRIORITY,
                acquiredAt: now,
                renewedAt: now,
                expiresAt,
            })
            return true
        } catch (err: any) {
            if (err?.code === 11000) return false
            throw err
        }
    }

    return existing.instanceId === INSTANCE_ID
}

async function tickElection(): Promise<void> {
    if (transitionInFlight) return
    transitionInFlight = true
    try {
        const won = await tryAcquireOrRenewLease()
        consecutiveRenewFailures = 0
        lastLeaseError = null

        if (won && currentRole !== 'leader') {
            currentRole = 'leader'
            console.log(`[Cluster] Transition standby -> leader (${INSTANCE_ID})`)
            if (onBecomeLeaderCb) await onBecomeLeaderCb()
        } else if (!won && currentRole === 'leader') {
            currentRole = 'standby'
            console.warn(`[Cluster] Lost leadership -> standby (${INSTANCE_ID})`)
            if (onLoseLeaderCb) await onLoseLeaderCb()
        }
    } catch (err: any) {
        consecutiveRenewFailures++
        lastLeaseError = err?.message || String(err)
        console.error(`[Cluster] Lease tick error (#${consecutiveRenewFailures}):`, lastLeaseError)
        // Не сбрасываем лидерство при одном кратковременном сетевом чихе MongoDB:
        // сбрасываем только если серия отказов реально покрывает TTL.
        const maxFailuresBeforeStepDown = 3
        if (currentRole === 'leader' && consecutiveRenewFailures >= maxFailuresBeforeStepDown) {
            currentRole = 'standby'
            console.warn(`[Cluster] Stepping down after ${consecutiveRenewFailures} lease failures`)
            if (onLoseLeaderCb) {
                try {
                    await onLoseLeaderCb()
                } catch {
                }
            }
        }
    } finally {
        transitionInFlight = false
    }
}

export async function startClusterElection(hooks: {
    onBecomeLeader: () => Promise<void>
    onLoseLeader: () => Promise<void>
}): Promise<void> {
    onBecomeLeaderCb = hooks.onBecomeLeader
    onLoseLeaderCb = hooks.onLoseLeader

    if (env.GATEWAY_CLUSTER_MODE === 'single') {
        currentRole = 'leader'
        console.log(`[Cluster] Single-node mode enabled -> leader (${INSTANCE_ID})`)
        await hooks.onBecomeLeader()
        return
    }

    await tickElection()
    // Продлеваем lease каждые TTL/3 (минимум 5с), чтобы короткий фриз event loop не срывал лидерство
    const intervalMs = Math.max(5_000, Math.floor((env.GATEWAY_LEASE_TTL_SEC * 1000) / 3))
    leaseTimer = setInterval(() => {
        void tickElection()
    }, intervalMs)
    leaseTimer.unref?.()
}

export async function stopClusterElection(): Promise<void> {
    if (leaseTimer) {
        clearInterval(leaseTimer)
        leaseTimer = null
    }

    if (env.GATEWAY_CLUSTER_MODE === 'cluster' && currentRole === 'leader') {
        try {
            const db = await connectDatabase()
            await db.collection<LeaseDoc>('gateway_cluster_leases').deleteOne({
                _id: LEASE_DOC_ID,
                instanceId: INSTANCE_ID,
            })
            console.log(`[Cluster] Released MongoDB lease (${INSTANCE_ID})`)
        } catch (err: any) {
            console.warn('[Cluster] Failed to release lease on shutdown:', err?.message || err)
        }
    }

    currentRole = 'standby'
}