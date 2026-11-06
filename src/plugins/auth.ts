import type { FastifyPluginAsync, FastifyRequest, FastifyReply } from 'fastify'
import fp from 'fastify-plugin'
import { createHmac } from 'node:crypto'
import type { Db } from 'mongodb'
import { env } from '../config/env.js'
import { getControlDb, getTenantDb } from '../database/mongo.js'

export interface TenantContext {
    enterpriseId: string
    keyId: string
    permissions: string[]
    db: Db
}

declare module 'fastify' {
    interface FastifyRequest {
        tenant: TenantContext
    }
}

function hashApiKey(apiKey: string): string {
    return createHmac('sha256', env.GATEWAY_KEY_PEPPER)
        .update(apiKey)
        .digest('hex')
}

const authPluginCallback: FastifyPluginAsync = async (app) => {
    app.decorateRequest('tenant')

    app.addHook('preHandler', async (request: FastifyRequest, reply: FastifyReply) => {
        // Пропускаем публичные эндпоинты
        if (request.url === '/health' || request.url.startsWith('/connections')) {
            return
        }

        if (request.method === 'OPTIONS') {
            return
        }

        // 2. Пропускаем публичные эндпоинты
        if (request.url === '/health' || request.url.startsWith('/connections')) {
            return
        }

        const rawKey = request.headers['x-api-key'] || request.headers['authorization']
        if (!rawKey || typeof rawKey !== 'string') {
            return reply.code(401).send({
                success: false,
                error: 'UNAUTHORIZED',
                message: 'Требуется заголовок X-API-Key или Authorization: Bearer <key>',
            })
        }

        const apiKey = rawKey.replace(/^Bearer\s+/i, '').trim()
        if (!apiKey.startsWith('mf_live_')) {
            return reply.code(401).send({
                success: false,
                error: 'INVALID_API_KEY_FORMAT',
                message: 'Некорректный формат API-ключа',
            })
        }

        const parts = apiKey.split('_')
        // Формат: mf_live_<keyId>_<secret>
        if (parts.length < 4) {
            return reply.code(401).send({
                success: false,
                error: 'INVALID_API_KEY',
                message: 'Недействительный ключ доступа',
            })
        }

        const keyId = parts[2]
        const keyHash = hashApiKey(apiKey)

        const controlDb = getControlDb()
        const credential = await controlDb.collection('api_credentials').findOne({
            keyId,
            keyHash,
            status: 'active',
        })

        if (!credential) {
            return reply.code(401).send({
                success: false,
                error: 'API_KEY_NOT_FOUND',
                message: 'Ключ не найден или деактивирован',
            })
        }

        // Обновляем статистику асинхронно
        controlDb.collection('api_credentials').updateOne(
            { _id: credential._id },
            { $set: { lastUsedAt: new Date() } }
        ).catch(() => {})

        const tenantDb = getTenantDb(credential.enterpriseId)

        request.tenant = {
            enterpriseId: credential.enterpriseId,
            keyId: credential.keyId,
            permissions: credential.permissions || [],
            db: tenantDb,
        }
    })
}

export const authPlugin = fp(authPluginCallback)