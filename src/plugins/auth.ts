// src/plugins/auth.ts
import crypto from 'node:crypto'
import type {FastifyRequest} from 'fastify'
import {env} from '../config/env.js'
import {getEndpoints, getTenantDb} from '../database/mongo.js'

export function verifyPublishKey(token: unknown): boolean {
    if (typeof token !== 'string') return false
    const a = Buffer.from(token)
    const b = Buffer.from(env.GATEWAY_PUBLISH_KEY)
    if (a.length !== b.length || a.length === 0) return false
    return crypto.timingSafeEqual(a, b)
}

export function hashKey(key: string): string {
    return crypto.createHash('sha256')
        .update(key, 'utf8')
        .digest('hex')
}

export function safeCompare(a: string, b: string): boolean {
    try {
        const first = Buffer.from(a, 'hex')
        const second = Buffer.from(b, 'hex')

        if (first.length !== second.length || first.length === 0) {
            return false
        }

        return crypto.timingSafeEqual(first, second)
    } catch {
        return false
    }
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

    let endpoint: any = null

    // 1. Сначала проверяем живую коллекцию molo_endpoints в базе предприятия molo_ent_<id>,
    // чтобы всегда видеть актуальный moduleId, file, keyHash и настройки.
    if (lookup.enterpriseId && lookup.slug) {
        try {
            const tenantDb = await getTenantDb(lookup.enterpriseId)
            const tenantEp = await tenantDb.collection('molo_endpoints').findOne({
                slug: lookup.slug,
                enabled: {$ne: false}
            })

            if (tenantEp) {
                endpoint = {
                    endpointId: String(tenantEp._id),
                    enterpriseId: lookup.enterpriseId,
                    name: tenantEp.description || tenantEp.slug,
                    slug: tenantEp.slug,
                    moduleId: tenantEp.moduleId ? String(tenantEp.moduleId) : undefined,
                    file: tenantEp.file || '',
                    methods: Array.isArray(tenantEp.methods) ? tenantEp.methods : ['GET'],
                    data: tenantEp.data ?? undefined,
                    keyHash: String(tenantEp.connectKeyHash || tenantEp.keyHash || '').toLowerCase(),
                    enabled: tenantEp.enabled !== false,
                    updatedAt: tenantEp.updatedAt || new Date()
                }
            }
        } catch {
            // Если база предприятия недоступна, переходим к коллекции gateway_endpoints
        }
    }

    // 2. Дополняем или ищем в глобальной коллекции gateway_endpoints
    const query: Record<string, any> = {enabled: true}
    if (lookup.enterpriseId && lookup.slug) {
        query.enterpriseId = lookup.enterpriseId
        query.slug = lookup.slug
    } else if (lookup.endpointId) {
        query.endpointId = lookup.endpointId
    }

    const publishedEp: any = await endpoints.findOne(query)

    if (!endpoint && publishedEp) {
        endpoint = publishedEp
    } else if (endpoint && publishedEp) {
        if (endpoint.data === undefined && publishedEp.data !== undefined) {
            endpoint.data = publishedEp.data
        }
        if (!endpoint.keyHash && publishedEp.keyHash) {
            endpoint.keyHash = String(publishedEp.keyHash).toLowerCase()
        }
        if (!endpoint.moduleId && publishedEp.moduleId) {
            endpoint.moduleId = String(publishedEp.moduleId)
        }
        if (publishedEp.moduleBundle) {
            endpoint.moduleBundle = publishedEp.moduleBundle
        }
        if (!endpoint.format && publishedEp.format) {
            endpoint.format = publishedEp.format
        }
        if (endpoint.isBot === undefined && publishedEp.isBot !== undefined) {
            endpoint.isBot = publishedEp.isBot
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