import { createHash, timingSafeEqual, randomBytes, randomUUID } from 'node:crypto'
import { getControlDb } from '../database/mongo.js'
import { env } from '../config/env.js'

export interface ConnectAuth {
    enabled: boolean
    keyHash: string
}

export interface ConnectSnapshotDoc {
    tenant: string
    route: string
    data: any
    auth: ConnectAuth
    status?: string
    moduleBundle?: any
    publicUrl: string
    etag: string
    totalHits: number
    createdAt: Date
    updatedAt: Date
    lastUsedAt?: Date
}

export function hashMoloKey(plainKey: string): string {
    return createHash('sha256').update(plainKey.trim(), 'utf8').digest('hex')
}

export function computeEtag(data: any): string {
    const str = typeof data === 'string' ? data : JSON.stringify(data ?? null)
    const hash = createHash('sha256').update(str).digest('hex').slice(0, 27)
    return `W/"${hash}"`
}

export function safeCompareHash(inputHash: string, targetHash: string): boolean {
    if (!inputHash || !targetHash) return false
    const a = Buffer.from(inputHash.toLowerCase(), 'hex')
    const b = Buffer.from(targetHash.toLowerCase(), 'hex')
    if (a.length !== b.length || a.length === 0) return false
    return timingSafeEqual(a, b)
}

export function normalizeRoute(rawRoute: string): string {
    return String(rawRoute || '')
        .trim()
        .replace(/^\/+|\/+$/g, '')
        .replace(/\/+/g, '/')
}

/** Сохранение или перезапись снепшота (POST из MoloFlow) */
export async function saveSnapshot(params: {
    tenant: string
    route: string
    data: any
    auth: ConnectAuth
    status?: string
    moduleBundle?: any
}): Promise<ConnectSnapshotDoc> {
    const db = getControlDb()
    const route = normalizeRoute(params.route)
    const etag = computeEtag(params.data)
    const publicUrl = `${env.BASE_URL.replace(/\/+$/, '')}/v1/${params.tenant}/${route}`

    const updateDoc = {
        tenant: params.tenant,
        route,
        data: params.data,
        auth: {
            enabled: params.auth?.enabled !== false,
            keyHash: String(params.auth?.keyHash || '').toLowerCase(),
        },
        status: params.status || 'published',
        moduleBundle: params.moduleBundle || null,
        publicUrl,
        etag,
        updatedAt: new Date(),
    }

    await db.collection<ConnectSnapshotDoc>('connect_snapshots').updateOne(
        { tenant: params.tenant, route },
        {
            $set: updateDoc,
            $setOnInsert: {
                createdAt: new Date(),
                totalHits: 0,
            },
        },
        { upsert: true }
    )

    return { ...updateDoc, createdAt: new Date(), totalHits: 0 }
}

/** Обновление только авторизации или статуса (PUT из MoloFlow) */
export async function updateSnapshot(
    tenant: string,
    rawRoute: string,
    patch: { auth?: ConnectAuth; status?: string; [key: string]: any }
): Promise<boolean> {
    const db = getControlDb()
    const route = normalizeRoute(rawRoute)
    const $set: Record<string, any> = { updatedAt: new Date() }

    if (patch.auth) {
        $set['auth.enabled'] = patch.auth.enabled !== false
        $set['auth.keyHash'] = String(patch.auth.keyHash || '').toLowerCase()
    }
    if (patch.status) {
        $set.status = patch.status
    }

    const res = await db.collection('connect_snapshots').updateOne(
        { tenant, route },
        { $set }
    )

    return res.matchedCount > 0
}

/** Удаление публикации (DELETE из MoloFlow) */
export async function deleteSnapshot(tenant: string, rawRoute: string): Promise<boolean> {
    const db = getControlDb()
    const route = normalizeRoute(rawRoute)
    const res = await db.collection('connect_snapshots').deleteOne({ tenant, route })
    return res.deletedCount > 0
}

/** Поиск опубликованного снепшота */
export async function findSnapshot(tenant: string, rawRoute: string): Promise<ConnectSnapshotDoc | null> {
    const db = getControlDb()
    const route = normalizeRoute(rawRoute)
    return await db.collection<ConnectSnapshotDoc>('connect_snapshots').findOne({ tenant, route })
}

/** Фиксация вызова эндпоинта */
export function touchSnapshotHit(tenant: string, route: string): void {
    const db = getControlDb()
    db.collection('connect_snapshots').updateOne(
        { tenant, route },
        {
            $set: { lastUsedAt: new Date() },
            $inc: { totalHits: 1 }
        }
    ).catch(() => {})
}

/** Генератор ключа Connect в формате MoloFlow */
export function generateMoloKey() {
    const secret = randomBytes(32).toString('base64url')
    return {
        key: secret,
        keyHash: hashMoloKey(secret),
    }
}