import crypto from 'node:crypto'
import type {FastifyRequest} from 'fastify'
import {connectDatabase, getEndpoints} from '../database/mongo.js'

export function hashKey(key: string): string {
    return crypto.createHash('sha256')
        .update(key, 'utf8')
        .digest('hex')
}

export function safeCompare(a: string, b: string): boolean {
    const first = Buffer.from(a, 'hex')
    const second = Buffer.from(b, 'hex')

    if (first.length !== second.length || first.length === 0) {
        return false
    }

    return crypto.timingSafeEqual(first, second)
}

export interface EndpointLookup {
    endpointId?: string
    enterpriseId?: string
    slug?: string
}

export async function authorizeEndpoint(
    request: FastifyRequest,
    lookup: EndpointLookup
) {
    // Извлекаем ключ из заголовков X-Molo-Key, X-Api-Key, Bearer или query-параметра
    const authHeader = (request.headers['authorization'] as string) || ''
    const bearer = authHeader.replace(/^Bearer\s+/i, '').trim()

    const rawKey =
        request.headers['x-molo-key'] ||
        request.headers['x-api-key'] ||
        bearer ||
        (request.query as any)?.key ||
        (request.query as any)?.moloKey

    if (typeof rawKey !== 'string' || !rawKey.trim()) {
        return null
    }

    const key = rawKey.trim()
    const endpoints = await getEndpoints()

    // 1. Поиск в коллекции шлюза gateway_endpoints
    let query: Record<string, any> = {enabled: true}
    if (lookup.enterpriseId && lookup.slug) {
        query.enterpriseId = lookup.enterpriseId
        query.slug = lookup.slug
    } else if (lookup.endpointId) {
        query.endpointId = lookup.endpointId
    }

    let endpoint: any = await endpoints.findOne(query)

    // 2. Фолбэк на базу предприятия molo_ent_<id>, если данные не публиковались через POST /publish
    if (!endpoint && lookup.enterpriseId && lookup.slug) {
        try {
            const db = await connectDatabase()
            // Клиент MongoDB из mongo.ts
            const tenantDb = (db as any).client?.db ? (db as any).client.db(`molo_ent_${lookup.enterpriseId}`) : null
            if (tenantDb) {
                const tenantEp = await tenantDb.collection('molo_endpoints').findOne({
                    slug: lookup.slug,
                    enabled: true,
                })
                if (tenantEp) {
                    endpoint = {
                        endpointId: String(tenantEp._id),
                        enterpriseId: lookup.enterpriseId,
                        name: tenantEp.description || tenantEp.slug,
                        slug: tenantEp.slug,
                        data: tenantEp.data ?? {status: 'LIVE', slug: tenantEp.slug},
                        keyHash: tenantEp.connectKeyHash || tenantEp.keyHash,
                        enabled: tenantEp.enabled !== false,
                        updatedAt: tenantEp.updatedAt || new Date(),
                    }
                }
            }
        } catch {
            // Игнорируем ошибку обращения к tenant БД
        }
    }

    if (!endpoint || !endpoint.keyHash) {
        return null
    }

    const suppliedHash = hashKey(key)

    if (!safeCompare(suppliedHash, endpoint.keyHash)) {
        return null
    }

    return endpoint
}