// src/routes/publish.ts
import type {FastifyInstance} from 'fastify'
import {timingSafeEqual} from 'node:crypto'
import {getEndpoints} from '../database/mongo.js'
import {hashKey} from '../plugins/auth.js'
import {env} from '../config/env.js'

function verifyPublishKey(token: unknown): boolean {
    if (typeof token !== 'string') return false
    const a = Buffer.from(token)
    const b = Buffer.from(env.GATEWAY_PUBLISH_KEY)
    if (a.length !== b.length || a.length === 0) return false
    return timingSafeEqual(a, b)
}

export async function publishRoutes(app: FastifyInstance) {
    app.post('/api/v1/publish', async (request, reply) => {
        const token = request.headers['x-gateway-publish-key']

        if (!verifyPublishKey(token)) {
            return reply.code(401).send({
                success: false,
                error: 'Unauthorized'
            })
        }

        const body = request.body as {
            endpointId?: string
            enterpriseId: string
            name?: string
            slug: string
            moduleId?: string
            file?: string
            methods?: string[]
            data: unknown
            keyHash?: string
            moloKey?: string
        }

        if (
            !body ||
            !body.enterpriseId ||
            !body.slug ||
            body.data === undefined
        ) {
            return reply.code(400).send({
                success: false,
                error: 'Invalid payload: enterpriseId, slug and data are required'
            })
        }

        const endpoints = await getEndpoints()
        const endpointId = body.endpointId || `${body.enterpriseId}_${body.slug}`

        const update: Record<string, unknown> = {
            endpointId,
            enterpriseId: body.enterpriseId,
            name: body.name || body.slug,
            slug: body.slug,
            moduleId: body.moduleId || '',
            file: body.file || '',
            methods: Array.isArray(body.methods) ? body.methods : ['GET'],
            data: body.data,
            enabled: true,
            updatedAt: new Date()
        }

        if (body.keyHash) {
            update.keyHash = body.keyHash.toLowerCase()
        } else if (body.moloKey) {
            update.keyHash = hashKey(body.moloKey)
        }

        await endpoints.updateOne(
            {enterpriseId: body.enterpriseId, slug: body.slug},
            {
                $set: update,
                $setOnInsert: {
                    createdAt: new Date()
                }
            },
            {upsert: true}
        )

        return {
            success: true,
            endpointId,
            slug: body.slug,
            updated: true
        }
    })
}